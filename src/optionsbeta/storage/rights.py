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
from enum import StrEnum
from pathlib import Path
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
        self._dirty = False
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

    def contains(self, seal: str) -> bool:
        return seal in self._seals

    def register(self, seal: str, *, persist: bool = True) -> None:
        """Register a seal. Persist only when requested (worker / producer path)."""
        if not seal.startswith("seal:sha256:") or len(seal) != 12 + 64:
            raise ValueError("invalid content seal")
        if seal in self._seals:
            return
        if len(self._seals) >= self._max_seals:
            raise RightsDenied("synthetic catalog seal bound exceeded")
        self._seals.add(seal)
        self._dirty = True
        if persist:
            self.flush()

    def flush(self) -> None:
        if not self._dirty and self._path.exists():
            return
        self._persist()
        self._dirty = False

    def projected_persist_bytes(self) -> int:
        payload = {
            "schema_version": 1,
            "seals": sorted(self._seals),
        }
        return len(json.dumps(payload, sort_keys=True, indent=2).encode("utf-8")) + 4096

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


def _content_fingerprint_excluding_provenance(payload: Mapping[str, object]) -> str:
    """Stable digest of observation content with provenance label stripped.

    Used to reject REAL/UNKNOWN content that is later relabeled trusted_synthetic
    within the same fence process (A2).
    """
    material = {key: value for key, value in dict(payload).items() if key != "provenance"}
    encoded = json.dumps(material, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


class RightsFence:
    """Reject real/unknown at every public sink and reader boundary.

    ``allow_real_market_persistence`` and evidence paths are accepted for config
    compatibility but **cannot unlock real writes in 3A–3D** (deferred to 3E).
    """

    def __init__(
        self,
        *,
        catalog: SyntheticCatalog,
        allow_real_market_persistence: bool = False,
        rights_evidence_path: str | Path | None = None,
    ) -> None:
        self._catalog = catalog
        self._allow_real_ignored = allow_real_market_persistence
        self._evidence_ignored = rights_evidence_path
        self._denied_non_synthetic_fingerprints: set[str] = set()

    @property
    def catalog(self) -> SyntheticCatalog:
        return self._catalog

    def allow_persist(
        self,
        provenance: Provenance,
        sink: Sink,
        *,
        trust_token: str | None = None,
        payload: Mapping[str, object] | None = None,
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
                fingerprint = _content_fingerprint_excluding_provenance(payload)
                if fingerprint in self._denied_non_synthetic_fingerprints:
                    raise RightsDenied(
                        "relabeled real/unknown observation content rejected "
                        f"for sink={sink.value}"
                    )
            return
        if provenance is Provenance.REAL:
            if payload is not None:
                self._denied_non_synthetic_fingerprints.add(
                    _content_fingerprint_excluding_provenance(payload)
                )
            raise RightsDenied(
                f"real provenance denied for sink={sink.value}; 3E unlock not implemented"
            )
        if payload is not None:
            self._denied_non_synthetic_fingerprints.add(
                _content_fingerprint_excluding_provenance(payload)
            )
        raise RightsDenied(f"unknown provenance denied for sink={sink.value}")

    def allow_read(
        self,
        provenance: Provenance,
        *,
        trust_token: str | None = None,
        payload: Mapping[str, object] | None = None,
    ) -> None:
        self.allow_persist(
            provenance, Sink.READ, trust_token=trust_token, payload=payload
        )
