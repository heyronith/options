"""Owner-loop immutable captures — sealed only on the analytics worker."""

from __future__ import annotations

import json
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Mapping

from optionsbeta.storage.rights import Provenance, RightsDenied

# Authorized construction origins only (application boundary — not OS security).
CAPTURE_ORIGINS = frozenset({"runtime_bridge", "trusted_producer", "trusted_fixture"})


@dataclass(frozen=True, slots=True)
class PendingCapture:
    """Bounded hot-path capture. No catalog IO, no Parquet, no sealing.

    Construct via ``trusted(..., origin=...)`` with an authorized origin.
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
    origin: str

    def __post_init__(self) -> None:
        if self.origin not in CAPTURE_ORIGINS:
            raise RightsDenied(f"unauthorized capture origin: {self.origin!r}")
        payload = dict(self.material)
        provenance = payload.get("provenance")
        if provenance != Provenance.TRUSTED_SYNTHETIC.value:
            raise RightsDenied(
                "PendingCapture only accepts trusted_synthetic provenance "
                f"(got {provenance!r})"
            )
        if payload.get("dataset") != self.dataset:
            raise ValueError("capture dataset mismatch vs material")
        if int(payload.get("sequence", -1)) != self.sequence:
            raise ValueError("capture sequence mismatch vs material")
        if str(payload.get("symbol")) != self.symbol:
            raise ValueError("capture symbol mismatch vs material")
        object.__setattr__(self, "material", MappingProxyType(payload))

    @classmethod
    def trusted(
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
        origin: str,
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

    def estimate_bytes(self) -> int:
        return len(
            json.dumps(dict(self.material), sort_keys=True, separators=(",", ":"), default=str).encode(
                "utf-8"
            )
        )
