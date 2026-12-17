"""Fail-closed retention for real rows, including derived artifacts and reads.

Retention clauses are independent of evidence expiration. Evidence may be
unexpired while retention is unknown; that still denies real access.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

from optionsbeta.storage.evidence import RightsEvidence
from optionsbeta.storage.rights import Provenance, RightsDenied

_ALLOWED_KINDS = frozenset({"quotes", "bars", "quotes_and_bars"})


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
            parsed[key] = raw
        else:
            flags.add(item.lower())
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


def cleanup_expired_real(publisher: object, *, now_utc: datetime | None = None) -> int:
    """Delete expired REAL committed partitions and rewrite the manifest.

    Counts only are logged. Synthetic rows are left untouched.
    """
    from optionsbeta.storage.evidence import parse_rights_evidence
    from optionsbeta.storage.manifest import CommitManifest
    from optionsbeta.storage.rights import RightsDenied as _Denied

    fence = publisher._fence  # type: ignore[attr-defined]
    if not getattr(fence, "_allow_real", False):
        raise _Denied("retention cleanup requires in-process REAL unlock")
    evidence = parse_rights_evidence(
        fence._evidence_path,
        now_utc=now_utc or fence._now_utc,
        expected_scope=fence._expected_scope,
    )
    window = parse_retention_window(
        evidence.retention, expires_until_revoked=evidence.until_revoked
    )
    now = now_utc or fence._now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    as_of = now.astimezone(timezone.utc).date()
    publisher._require_open()  # type: ignore[attr-defined]
    from optionsbeta.storage.writer_authority import hold_writer

    removed = 0
    with hold_writer(publisher.root):  # type: ignore[attr-defined]
        manifest = publisher.manifests.load()
        if manifest is None:
            return 0
        kept = []
        for entry in manifest.entries:
            path = Path(publisher.root) / entry.object_key
            provenance = None
            if path.is_file():
                import pyarrow.parquet as pq

                rows = pq.ParquetFile(path).read().to_pylist()
                if rows:
                    provenance = str(rows[0].get("provenance"))
            expired = (
                provenance == Provenance.REAL.value
                and not window.allows_session(entry.session_date, as_of=as_of)
            )
            if expired:
                path.unlink(missing_ok=True)
                path.with_suffix(path.suffix + ".sha256").unlink(missing_ok=True)
                parent = path.parent
                if parent.is_dir():
                    for leftover in parent.glob("*"):
                        if leftover.name.startswith(".") or leftover.suffix.endswith(".tmp"):
                            leftover.unlink(missing_ok=True)
                removed += 1
                continue
            kept.append(entry)
        publisher.manifests.replace(  # type: ignore[attr-defined]
            CommitManifest(
                manifest_id=manifest.manifest_id,
                schema_version=manifest.schema_version,
                entries=tuple(kept),
            )
        )
        publisher._identity_dirty = True  # type: ignore[attr-defined]
    _ = deletion_count_log(removed=removed, reason="retention_expiry")
    return removed
