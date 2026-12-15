"""Default-deny rights fence for every storage sink (Phase 3A onward)."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path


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


class RightsDenied(PermissionError):
    """Persistence refused by the default-deny rights fence."""


class RightsFence:
    """Refuse real/unknown provenance unless recorded G1 evidence unlocks it.

    Trusted synthetic rows are accepted only when produced through
    :meth:`mark_trusted_synthetic` / the trusted fixture factory — not by
    callers freely setting a label on untrusted input.
    """

    def __init__(
        self,
        *,
        allow_real_market_persistence: bool = False,
        rights_evidence_path: str | Path | None = None,
    ) -> None:
        self._allow_real = allow_real_market_persistence
        self._evidence_path = Path(rights_evidence_path) if rights_evidence_path else None
        self._trusted_tokens: set[str] = set()

    def mark_trusted_synthetic(self, token: str) -> str:
        if not token or not token.startswith("trusted-synthetic:"):
            raise ValueError("trusted synthetic token must use trusted-synthetic: prefix")
        self._trusted_tokens.add(token)
        return token

    def is_trusted_token(self, token: str | None) -> bool:
        return bool(token) and token in self._trusted_tokens

    def _g1_unlocked(self) -> bool:
        if not self._allow_real:
            return False
        if self._evidence_path is None:
            return False
        try:
            text = self._evidence_path.read_text(encoding="utf-8")
        except OSError:
            return False
        # Minimal evidence marker; full legal review is recorded in PROGRESS / G1 notes.
        return "G1_RIGHTS_EVIDENCE_RECORDED" in text and "scope:" in text

    def allow_persist(
        self,
        provenance: Provenance,
        sink: Sink,
        *,
        trust_token: str | None = None,
    ) -> None:
        if provenance is Provenance.TRUSTED_SYNTHETIC:
            if not self.is_trusted_token(trust_token):
                raise RightsDenied(
                    f"trusted_synthetic without fence token denied for sink={sink.value}"
                )
            return
        if provenance is Provenance.REAL:
            if self._g1_unlocked():
                return
            raise RightsDenied(
                f"real provenance denied for sink={sink.value}; G1 evidence required"
            )
        raise RightsDenied(f"unknown provenance denied for sink={sink.value}")
