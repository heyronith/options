"""Owner-loop immutable captures — sealed only on the analytics worker."""

from __future__ import annotations

import json
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Mapping

from optionsbeta.core.schemas import DataQuality
from optionsbeta.storage.rights import Provenance, RightsDenied


class CaptureOrigin:
    """Identity-only construction authority (``is`` checks — not value equality)."""

    __slots__ = ("name",)

    def __init__(self, name: str) -> None:
        self.name = name

    def __eq__(self, other: object) -> bool:
        return other is self

    def __hash__(self) -> int:
        return id(self)

    def __repr__(self) -> str:
        return f"CaptureOrigin({self.name!r}@{id(self):x})"


ORIGIN_RUNTIME_BRIDGE = CaptureOrigin("runtime_bridge")
ORIGIN_TRUSTED_PRODUCER = CaptureOrigin("trusted_producer")
ORIGIN_TRUSTED_FIXTURE = CaptureOrigin("trusted_fixture")
ORIGIN_AUTHORIZED_REAL_FIXTURE = CaptureOrigin("authorized_real_fixture")

_AUTHORIZED_ORIGINS = frozenset(
    {
        ORIGIN_RUNTIME_BRIDGE,
        ORIGIN_TRUSTED_PRODUCER,
        ORIGIN_TRUSTED_FIXTURE,
        ORIGIN_AUTHORIZED_REAL_FIXTURE,
    }
)


@dataclass(frozen=True, slots=True)
class PendingCapture:
    """Bounded hot-path capture. No catalog IO, no Parquet, no sealing.

    Construct only via named factories that bind trusted observation quality.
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
        if self.origin not in _AUTHORIZED_ORIGINS:
            raise RightsDenied(f"unauthorized capture origin: {self.origin!r}")
        payload = dict(self.material)
        provenance = payload.get("provenance")
        if self.origin is ORIGIN_AUTHORIZED_REAL_FIXTURE:
            if provenance != Provenance.REAL.value:
                raise RightsDenied(
                    "authorized REAL fixture capture requires real provenance "
                    f"(got {provenance!r})"
                )
        elif self.origin is ORIGIN_RUNTIME_BRIDGE and provenance == Provenance.REAL.value:
            pass
        elif provenance != Provenance.TRUSTED_SYNTHETIC.value:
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
    def from_runtime_bridge(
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
        synthetic_session: bool,
        observation_quality: DataQuality,
        authorized_real: bool = False,
    ) -> PendingCapture:
        """Runtime path. Synthetic sessions stay SYNTHETIC. Authorized REAL uses COMPLETE_FIELDS."""
        payload = dict(material)
        if authorized_real:
            if synthetic_session:
                raise RightsDenied("authorized REAL runtime capture cannot relabel a synthetic session")
            if observation_quality is not DataQuality.COMPLETE_FIELDS:
                raise RightsDenied(
                    f"authorized REAL runtime capture requires COMPLETE_FIELDS observation quality "
                    f"(got {observation_quality!r})"
                )
            payload["provenance"] = Provenance.REAL.value
        else:
            if not synthetic_session:
                raise RightsDenied("runtime_bridge capture requires synthetic session")
            if observation_quality is not DataQuality.SYNTHETIC:
                raise RightsDenied(
                    f"runtime_bridge capture requires SYNTHETIC observation quality "
                    f"(got {observation_quality!r})"
                )
        payload["source_authority"] = ORIGIN_RUNTIME_BRIDGE.name
        return cls(
            dataset=dataset,
            sequence=sequence,
            symbol=symbol,
            session_date=session_date,
            run_id=run_id,
            schema_version=schema_version,
            producer_version=producer_version,
            material=payload,
            origin=ORIGIN_RUNTIME_BRIDGE,
        )

    @classmethod
    def from_trusted_fixture(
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
    ) -> PendingCapture:
        payload = dict(material)
        payload["source_authority"] = ORIGIN_TRUSTED_FIXTURE.name
        if payload.get("provenance") != Provenance.TRUSTED_SYNTHETIC.value:
            raise RightsDenied("trusted_fixture capture requires trusted_synthetic provenance")
        return cls(
            dataset=dataset,
            sequence=sequence,
            symbol=symbol,
            session_date=session_date,
            run_id=run_id,
            schema_version=schema_version,
            producer_version=producer_version,
            material=payload,
            origin=ORIGIN_TRUSTED_FIXTURE,
        )

    @classmethod
    def from_trusted_producer(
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
    ) -> PendingCapture:
        payload = dict(material)
        payload["source_authority"] = ORIGIN_TRUSTED_PRODUCER.name
        if payload.get("provenance") != Provenance.TRUSTED_SYNTHETIC.value:
            raise RightsDenied("trusted_producer capture requires trusted_synthetic provenance")
        return cls(
            dataset=dataset,
            sequence=sequence,
            symbol=symbol,
            session_date=session_date,
            run_id=run_id,
            schema_version=schema_version,
            producer_version=producer_version,
            material=payload,
            origin=ORIGIN_TRUSTED_PRODUCER,
        )

    @classmethod
    def from_authorized_real_fixture(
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
    ) -> PendingCapture:
        payload = dict(material)
        payload["source_authority"] = ORIGIN_AUTHORIZED_REAL_FIXTURE.name
        if payload.get("provenance") != Provenance.REAL.value:
            raise RightsDenied("authorized REAL fixture capture requires real provenance")
        return cls(
            dataset=dataset,
            sequence=sequence,
            symbol=symbol,
            session_date=session_date,
            run_id=run_id,
            schema_version=schema_version,
            producer_version=producer_version,
            material=payload,
            origin=ORIGIN_AUTHORIZED_REAL_FIXTURE,
        )

    @classmethod
    def authorized(cls, **kwargs: Any) -> PendingCapture:
        raise RightsDenied(
            "arbitrary PendingCapture.authorized closed; use from_runtime_bridge / "
            "from_trusted_fixture / from_trusted_producer"
        )

    @classmethod
    def trusted(cls, **kwargs: Any) -> PendingCapture:
        raise RightsDenied(
            "arbitrary PendingCapture.trusted closed; use from_runtime_bridge / "
            "from_trusted_fixture / from_trusted_producer"
        )

    def estimate_bytes(self) -> int:
        return len(
            json.dumps(dict(self.material), sort_keys=True, separators=(",", ":"), default=str).encode(
                "utf-8"
            )
        )
