"""Fail-closed retention for real rows, including derived artifacts and reads.

Retention clauses are independent of evidence expiration. Evidence may be
unexpired while retention is unknown; that still denies real access.
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

from optionsbeta.storage.evidence import RightsEvidence
from optionsbeta.storage.parquet_writer import _safe_join
from optionsbeta.storage.rights import Provenance, RightsDenied

_ALLOWED_KINDS = frozenset({"quotes", "bars", "quotes_and_bars"})
_ALLOWED_KEYS = frozenset({"kinds", "max_days", "until_revoked"})
_ALLOWED_FLAGS = frozenset({"until_revoked"})


@dataclass(frozen=True, slots=True)
class RetentionWindow:
    kinds: str
    until_revoked: bool
    max_days: int | None

    def allows_session(self, session_date: str, *, as_of: date) -> bool:
        try:
            session = date.fromisoformat(session_date)
        except ValueError as exc:
            raise RightsDenied("session_date is not a valid date") from exc
        if session > as_of:
            raise RightsDenied("session_date is in the future")
        if self.until_revoked and self.max_days is None:
            return True
        if self.max_days is None:
            raise RightsDenied("unknown retention window denies real access")
        age = (as_of - session).days
        return age <= self.max_days


def parse_retention_window(retention: str, *, expires_until_revoked: bool) -> RetentionWindow:
    """Parse typed retention. Evidence until_revoked does not invent a window."""
    _ = expires_until_revoked
    text = retention.strip()
    if not text:
        raise RightsDenied("unknown retention window denies real access")
    parsed: dict[str, str] = {}
    flags: set[str] = set()
    for part in text.split(";"):
        item = part.strip()
        if not item:
            continue
        if "=" in item:
            key, raw = item.split("=", 1)
            key = key.strip().lower()
            raw = raw.strip()
            if not key or not raw:
                raise RightsDenied("retention clause is empty")
            if key in parsed:
                raise RightsDenied("retention clause has duplicate keys")
            if key not in _ALLOWED_KEYS:
                raise RightsDenied("unknown retention clause key denies real access")
            parsed[key] = raw
        else:
            flag = item.lower()
            if flag not in _ALLOWED_FLAGS:
                raise RightsDenied("unknown retention flag denies real access")
            flags.add(flag)
    kinds = parsed.get("kinds")
    if kinds not in _ALLOWED_KINDS:
        raise RightsDenied("unknown retention window denies real access")
    until_revoked = "until_revoked" in flags or parsed.get("until_revoked") == "true"
    max_days: int | None = None
    if "max_days" in parsed:
        try:
            max_days = int(parsed["max_days"])
        except ValueError as exc:
            raise RightsDenied("retention max_days is invalid") from exc
        if max_days < 0:
            raise RightsDenied("retention max_days is invalid")
    if until_revoked and max_days is not None:
        raise RightsDenied("contradictory retention clauses deny real access")
    if max_days is None and not until_revoked:
        raise RightsDenied("unknown retention window denies real access")
    return RetentionWindow(kinds=kinds, until_revoked=until_revoked, max_days=max_days)


def enforce_retention(
    evidence: RightsEvidence,
    *,
    session_date: str | None,
    now_utc: datetime | None = None,
) -> RetentionWindow:
    window = parse_retention_window(
        evidence.retention, expires_until_revoked=evidence.until_revoked
    )
    if session_date is None or session_date.strip() == "":
        raise RightsDenied("unknown retention identity denies real access")
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    as_of = now.astimezone(timezone.utc).date()
    if not window.allows_session(session_date, as_of=as_of):
        raise RightsDenied("retention window expired for real session")
    return window


def deletion_count_log(*, removed: int, reason: str) -> str:
    """Deletion diagnostics record counts only. No raw market values."""
    return f"retention_delete removed={int(removed)} reason={reason}"


_TOMBSTONE_NAME = "retention-tombstone.json"


def parse_purge_evidence(fence: object, *, now_utc: datetime | None = None):
    """Typed evidence for required purge. Expired/revoked evidence still cannot be read."""
    from optionsbeta.storage.evidence import parse_rights_evidence

    return parse_rights_evidence(
        getattr(fence, "_evidence_path"),
        now_utc=now_utc or getattr(fence, "_now_utc", None),
        expected_scope=getattr(fence, "_expected_scope"),
        allow_expired_or_revoked=True,
    )


def tombstone_path(root: Path) -> Path:
    return Path(root) / "commits" / _TOMBSTONE_NAME


def _atomic_write_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(payload, sort_keys=True).encode("utf-8") + b"\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".retention.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        tmp_path.replace(path)
        dir_fd = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        if tmp_path.exists() and tmp_path != path:
            tmp_path.unlink(missing_ok=True)


def _validated_keys(root: Path, keys: tuple[str, ...]) -> tuple[Path, ...]:
    resolved: list[Path] = []
    for key in keys:
        resolved.append(_safe_join(root, key))
    return tuple(resolved)


def _row_expired(evidence: object, window: RetentionWindow, session_date: str, *, as_of: date) -> bool:
    if getattr(evidence, "revoked", False):
        return True
    if not session_date:
        raise RightsDenied("unknown retention identity denies real access")
    return not window.allows_session(session_date, as_of=as_of)


def _expired_side_paths(
    root: Path,
    *,
    evidence: object,
    window: RetentionWindow,
    as_of: date,
) -> list[str]:
    side_paths: list[str] = []
    journal_dir = root / "journal"
    staging_dir = root / "staging"
    for folder in (journal_dir, staging_dir):
        if not folder.is_dir():
            continue
        for leftover in folder.rglob("*"):
            if not leftover.is_file():
                continue
            rel = leftover.relative_to(root).as_posix()
            _safe_join(root, rel)
            if leftover.name.endswith(".real"):
                side_paths.append(rel)
                continue
            if folder == staging_dir:
                if leftover.suffix in {".jsonl", ".json", ".parquet"} or leftover.name.endswith(".real"):
                    text = leftover.read_text(encoding="utf-8", errors="ignore") if leftover.suffix != ".parquet" else ""
                    if leftover.suffix == ".parquet" or '"provenance": "real"' in text or '"provenance":"real"' in text:
                        side_paths.append(rel)
                continue
            if leftover.suffix != ".jsonl":
                continue
            expired = False
            saw_real = False
            for line in leftover.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                item = json.loads(line)
                if not isinstance(item, dict):
                    raise RightsDenied("retention journal is malformed")
                if str(item.get("provenance")) != Provenance.REAL.value:
                    continue
                saw_real = True
                if _row_expired(evidence, window, str(item.get("session_date") or ""), as_of=as_of):
                    expired = True
                    break
            if saw_real and expired:
                side_paths.append(rel)
    return side_paths


def recover_retention_tombstone(publisher: object) -> int:
    """Finish a crash between tombstone/manifest commit and physical deletion."""
    from optionsbeta.storage.manifest import CommitManifest
    from optionsbeta.storage.writer_authority import hold_writer

    root = Path(publisher.root)  # type: ignore[attr-defined]
    marker = tombstone_path(root)
    if not marker.is_file():
        return 0
    payload = json.loads(marker.read_text(encoding="utf-8"))
    keys = tuple(str(item) for item in payload.get("object_keys", ()))
    side_keys = tuple(str(item) for item in payload.get("side_paths", ()))
    doomed_paths = _validated_keys(root, keys)
    side_paths = _validated_keys(root, side_keys)
    removed = 0
    with hold_writer(root):
        publisher._require_open()  # type: ignore[attr-defined]
        manifest = publisher.manifests.load()  # type: ignore[attr-defined]
        if manifest is not None:
            kept = tuple(entry for entry in manifest.entries if entry.object_key not in set(keys))
            if len(kept) != len(manifest.entries):
                publisher.manifests.replace(  # type: ignore[attr-defined]
                    CommitManifest(
                        manifest_id=manifest.manifest_id,
                        schema_version=manifest.schema_version,
                        entries=kept,
                    )
                )
        for path in doomed_paths:
            if path.is_file():
                path.unlink()
                removed += 1
            checksum = path.with_suffix(path.suffix + ".sha256")
            _safe_join(root, checksum.relative_to(root).as_posix())
            checksum.unlink(missing_ok=True)
        for side in side_paths:
            if side.is_file():
                side.unlink()
                removed += 1
        marker.unlink(missing_ok=True)
        publisher._identity_dirty = True  # type: ignore[attr-defined]
    return removed


def cleanup_expired_real(publisher: object, *, now_utc: datetime | None = None) -> int:
    """Commit a tombstone and manifest before physically deleting expired REAL rows.

    Counts only are logged. Synthetic rows are left untouched. Raw REAL values
    are not returned to callers. Derived journals are selected independently of
    doomed parquet objects.
    """
    from optionsbeta.storage.manifest import CommitManifest
    from optionsbeta.storage.rights import RightsDenied as _Denied
    from optionsbeta.storage.writer_authority import hold_writer

    fence = publisher._fence  # type: ignore[attr-defined]
    if not getattr(fence, "_allow_real", False):
        raise _Denied("retention cleanup requires in-process REAL unlock")
    recover_retention_tombstone(publisher)
    evidence = parse_purge_evidence(fence, now_utc=now_utc)
    window = parse_retention_window(
        evidence.retention, expires_until_revoked=evidence.until_revoked
    )
    now = now_utc or fence._now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    as_of = now.astimezone(timezone.utc).date()
    publisher._require_open()  # type: ignore[attr-defined]
    root = Path(publisher.root)  # type: ignore[attr-defined]
    removed = 0
    with hold_writer(root):
        publisher._require_open()  # type: ignore[attr-defined]
        manifest = publisher.manifests.load()
        kept = []
        doomed: list[str] = []
        if manifest is not None:
            for entry in manifest.entries:
                path = _safe_join(root, entry.object_key)
                provenance = None
                if path.is_file():
                    import pyarrow.parquet as pq

                    rows = pq.ParquetFile(path).read(columns=["provenance"]).to_pylist()
                    if rows:
                        provenance = str(rows[0].get("provenance"))
                expired = provenance == Provenance.REAL.value and _row_expired(
                    evidence, window, entry.session_date, as_of=as_of
                )
                if expired:
                    doomed.append(entry.object_key)
                    removed += 1
                    continue
                kept.append(entry)
        side_paths = _expired_side_paths(root, evidence=evidence, window=window, as_of=as_of)
        if not doomed and not side_paths:
            return 0
        removed += len(side_paths)
        marker = tombstone_path(root)
        _atomic_write_json(
            marker,
            {"object_keys": doomed, "side_paths": side_paths, "reason": "retention_expiry"},
        )
        if manifest is not None and doomed:
            publisher.manifests.replace(  # type: ignore[attr-defined]
                CommitManifest(
                    manifest_id=manifest.manifest_id,
                    schema_version=manifest.schema_version,
                    entries=tuple(kept),
                )
            )
        for key in doomed:
            path = _safe_join(root, key)
            path.unlink(missing_ok=True)
            path.with_suffix(path.suffix + ".sha256").unlink(missing_ok=True)
        for extra in side_paths:
            _safe_join(root, extra).unlink(missing_ok=True)
        marker.unlink(missing_ok=True)
        publisher._identity_dirty = True  # type: ignore[attr-defined]
    _ = deletion_count_log(removed=removed, reason="retention_expiry")
    return removed
