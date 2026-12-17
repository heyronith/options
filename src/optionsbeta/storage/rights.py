"""Default-deny rights fence for every storage sink (Phase 3A–3D).

Real/unknown provenance is always rejected until a future 3E unlock. Trusted
synthetic acceptance requires content-bound seals registered in a durable
catalog that survives process restart — not freely minted reusable tokens.
Market sinks recompute the seal from the actual payload and reject reuse with
altered content.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from enum import StrEnum
from pathlib import Path
from datetime import datetime
from typing import Mapping


class Provenance(StrEnum):
    TRUSTED_SYNTHETIC = "trusted_synthetic"
    REAL = "real"
    UNKNOWN = "unknown"


class Sink(StrEnum):
    SQLITE = "sqlite"
    PARQUET = "parquet"
    MANIFEST = "manifest"
    LOG = "log"
    TEMP = "temp"
    DUCKDB_SPILL = "duckdb_spill"
    STAGING = "staging"
    DERIVED = "derived"
    READ = "read"


# Sinks that carry market-shaped observation payloads must bind seal ↔ payload.
_PAYLOAD_BOUND_SINKS = frozenset(
    {
        Sink.PARQUET,
        Sink.MANIFEST,
        Sink.READ,
        Sink.DERIVED,
        Sink.DUCKDB_SPILL,
        Sink.STAGING,
        Sink.TEMP,
        Sink.LOG,
    }
)


class RightsDenied(PermissionError):
    """Persistence or read refused by the default-deny rights fence."""


def content_seal(payload: Mapping[str, object]) -> str:
    """Immutable content-bound seal over canonical JSON (sorted keys).

    Always materializes via ``dict(...)`` so MappingProxyType and other mappings
    seal identically to plain dicts (json.dumps does not treat proxies as objects).
    """
    material = json.dumps(dict(payload), sort_keys=True, separators=(",", ":"), default=str)
    digest = hashlib.sha256(material.encode("utf-8")).hexdigest()
    return f"seal:sha256:{digest}"


class SyntheticCatalog:
    """Durable allowlist of content seals for trusted-synthetic records."""

    def __init__(self, path: Path, *, max_seals: int = 100_000) -> None:
        self._path = Path(path)
        self._max_seals = max_seals
        self._seals: set[str] = set()
        self._seal_view: frozenset[str] = frozenset()
        self._dirty = False
        self._persist_lock = threading.RLock()
        self._load()

    @property
    def path(self) -> Path:
        return self._path

    @property
    def seal_count(self) -> int:
        return len(self._seals)

    def _load(self) -> None:
        if not self._path.exists():
            return
        raw = json.loads(self._path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict) or raw.get("schema_version") != 1:
            raise RightsDenied("synthetic catalog schema invalid")
        seals = raw.get("seals")
        if not isinstance(seals, list) or not all(isinstance(item, str) for item in seals):
            raise RightsDenied("synthetic catalog seals invalid")
        for seal in seals:
            if not seal.startswith("seal:sha256:") or len(seal) != 12 + 64:
                raise RightsDenied("synthetic catalog contains invalid seal")
        if len(seals) > self._max_seals:
            raise RightsDenied("synthetic catalog exceeds seal bound")
        self._seals = set(seals)
        self._seal_view = frozenset(self._seals)

    def contains(self, seal: str) -> bool:
        # Owner-loop reads use the immutable snapshot and never wait on catalog fsync.
        return seal in self._seal_view

    def register(self, seal: str, *, persist: bool = True) -> None:
        """Register a seal. Persist only when requested (worker / producer path)."""
        if not seal.startswith("seal:sha256:") or len(seal) != 12 + 64:
            raise ValueError("invalid content seal")
        with self._persist_lock:
            if seal in self._seals:
                return
            if len(self._seals) >= self._max_seals:
                raise RightsDenied("synthetic catalog seal bound exceeded")
            self._seals.add(seal)
            self._seal_view = frozenset(self._seals)
            self._dirty = True
            if persist:
                self._persist_locked()

    def flush(self) -> None:
        with self._persist_lock:
            if not self._dirty and self._path.exists():
                return
            self._persist_locked()

    def projected_persist_bytes(self) -> int:
        payload = {
            "schema_version": 1,
            "seals": sorted(self._seal_view),
        }
        return len(json.dumps(payload, sort_keys=True, indent=2).encode("utf-8")) + 4096

    def _persist_locked(self) -> None:
        self._persist()
        self._dirty = False

    def _persist(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "schema_version": 1,
            "seals": sorted(self._seals),
        }
        data = json.dumps(payload, sort_keys=True, indent=2).encode("utf-8")
        fd, tmp_name = tempfile.mkstemp(
            prefix=".catalog.",
            suffix=".tmp",
            dir=str(self._path.parent),
        )
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, self._path)
            dir_fd = os.open(str(self._path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        finally:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)


_REAL_SINKS = frozenset(
    {
        Sink.PARQUET,
        Sink.MANIFEST,
        Sink.READ,
        Sink.DERIVED,
        Sink.DUCKDB_SPILL,
        Sink.STAGING,
        Sink.TEMP,
        Sink.LOG,
        Sink.SQLITE,
    }
)


class RightsFence:
    """Reject real/unknown unless complete G1 evidence and in-process unlock hold.

    Committed YAML keeps ``allow_real_market_persistence`` false. Tests may
    construct an in-process fence with complete fixture evidence. Incomplete
    evidence never unlocks REAL. Trusted-synthetic paths remain independent of G1.

    Trusted-synthetic acceptance is origin-bound at ``PendingCapture`` construction
    (``CaptureOrigin`` tokens + ``source_authority``) and content-seal verified here.
    No in-process denylist of prior REAL payloads — that is not durable provenance.
    """

    def __init__(
        self,
        *,
        catalog: SyntheticCatalog,
        allow_real_market_persistence: bool = False,
        rights_evidence_path: str | Path | None = None,
        now_utc: datetime | None = None,
        expected_scope: str | None = None,
    ) -> None:
        self._catalog = catalog
        self._allow_real = allow_real_market_persistence
        self._evidence_path = rights_evidence_path
        self._now_utc = now_utc
        self._expected_scope = expected_scope

    @property
    def catalog(self) -> SyntheticCatalog:
        return self._catalog

    def _require_real(
        self,
        sink: Sink,
        *,
        session_date: str | None,
    ) -> None:
        from optionsbeta.storage.evidence import parse_rights_evidence
        from optionsbeta.storage.retention import enforce_retention

        if not self._allow_real:
            raise RightsDenied(
                f"real provenance denied for sink={sink.value}; persistence remains locked"
            )
        if sink not in _REAL_SINKS:
            raise RightsDenied(f"real provenance denied for unknown sink={sink.value}")
        evidence = parse_rights_evidence(
            self._evidence_path,
            now_utc=self._now_utc,
            expected_scope=self._expected_scope,
        )
        if "local_parquet" not in evidence.sinks:
            raise RightsDenied("G1 sinks do not authorize local_parquet")
        if "r2" in evidence.sinks:
            # Evidence may list unused sinks; 3F-real still never writes R2 objects.
            pass
        if sink in {Sink.DERIVED, Sink.DUCKDB_SPILL} and not evidence.derived_use_allowed:
            raise RightsDenied("G1 derived_use does not authorize derived real access")
        enforce_retention(evidence, session_date=session_date, now_utc=self._now_utc)

    def allow_persist(
        self,
        provenance: Provenance,
        sink: Sink,
        *,
        trust_token: str | None = None,
        payload: Mapping[str, object] | None = None,
        session_date: str | None = None,
    ) -> None:
        if provenance is Provenance.TRUSTED_SYNTHETIC:
            if trust_token is None or not self._catalog.contains(trust_token):
                raise RightsDenied(
                    f"trusted_synthetic seal missing from durable catalog for sink={sink.value}"
                )
            if sink in _PAYLOAD_BOUND_SINKS:
                if payload is None:
                    raise RightsDenied(
                        f"payload required to verify seal for sink={sink.value}"
                    )
                if content_seal(payload) != trust_token:
                    raise RightsDenied(
                        f"seal does not match payload for sink={sink.value}"
                    )
            return
        if provenance is Provenance.REAL:
            self._require_real(sink, session_date=session_date)
            return
        raise RightsDenied(f"unknown provenance denied for sink={sink.value}")

    def allow_read(
        self,
        provenance: Provenance,
        *,
        trust_token: str | None = None,
        payload: Mapping[str, object] | None = None,
        session_date: str | None = None,
    ) -> None:
        self.allow_persist(
            provenance,
            Sink.READ,
            trust_token=trust_token,
            payload=payload,
            session_date=session_date,
        )
