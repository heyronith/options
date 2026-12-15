"""Owner-loop immutable captures — sealed only on the analytics worker."""

from __future__ import annotations

import json
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Mapping

from optionsbeta.storage.rights import Provenance, RightsDenied


@dataclass(frozen=True, slots=True)
class CaptureOrigin:
    """Module-issued construction authority — not a caller-chosen string label."""

    name: str


ORIGIN_RUNTIME_BRIDGE = CaptureOrigin("runtime_bridge")
ORIGIN_TRUSTED_PRODUCER = CaptureOrigin("trusted_producer")
ORIGIN_TRUSTED_FIXTURE = CaptureOrigin("trusted_fixture")

_AUTHORIZED_ORIGINS = frozenset(
    {ORIGIN_RUNTIME_BRIDGE, ORIGIN_TRUSTED_PRODUCER, ORIGIN_TRUSTED_FIXTURE}
)


@dataclass(frozen=True, slots=True)
class PendingCapture:
    """Bounded hot-path capture. No catalog IO, no Parquet, no sealing.

    Construct only via ``authorized(..., origin=<CaptureOrigin token>)``.
    Material is frozen; real/unknown provenance labels are rejected.
    """

    dataset: str
    sequence: int
    symbol: str
    session_date: str
    run_id: str
    schema_version: int
    producer_version: str
    material: Mapping[str, Any]
    origin: CaptureOrigin

    def __post_init__(self) -> None:
        if not isinstance(self.origin, CaptureOrigin) or self.origin not in _AUTHORIZED_ORIGINS:
            raise RightsDenied(f"unauthorized capture origin: {self.origin!r}")
        payload = dict(self.material)
        provenance = payload.get("provenance")
        if provenance != Provenance.TRUSTED_SYNTHETIC.value:
            raise RightsDenied(
                "PendingCapture only accepts trusted_synthetic provenance "
                f"(got {provenance!r})"
            )
        if payload.get("source_authority") != self.origin.name:
            raise RightsDenied(
                "source_authority must be bound at construction to the CaptureOrigin token"
            )
        if payload.get("dataset") != self.dataset:
            raise ValueError("capture dataset mismatch vs material")
        if int(payload.get("sequence", -1)) != self.sequence:
            raise ValueError("capture sequence mismatch vs material")
        if str(payload.get("symbol")) != self.symbol:
            raise ValueError("capture symbol mismatch vs material")
        object.__setattr__(self, "material", MappingProxyType(payload))

    @classmethod
    def authorized(
        cls,
        *,
        dataset: str,
        sequence: int,
        symbol: str,
        session_date: str,
        run_id: str,
        schema_version: int,
        producer_version: str,
        material: Mapping[str, Any],
        origin: CaptureOrigin,
    ) -> PendingCapture:
        return cls(
            dataset=dataset,
            sequence=sequence,
            symbol=symbol,
            session_date=session_date,
            run_id=run_id,
            schema_version=schema_version,
            producer_version=producer_version,
            material=material,
            origin=origin,
        )

    @classmethod
    def trusted(cls, **kwargs: Any) -> PendingCapture:
        """Backward-compatible name — ``origin`` must be a ``CaptureOrigin`` token."""
        return cls.authorized(**kwargs)

    def estimate_bytes(self) -> int:
        return len(
            json.dumps(dict(self.material), sort_keys=True, separators=(",", ":"), default=str).encode(
                "utf-8"
            )
        )
