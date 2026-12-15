"""Trusted-synthetic fixture helpers — seal via TrustedSyntheticProducer only."""

from __future__ import annotations

from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.records import ObservationKind, StoredUnderlyingQuote
from optionsbeta.storage.rights import RightsFence


def make_trusted_underlying(
    fence: RightsFence,
    *,
    sequence: int,
    available_ns: int,
    run_id: str = "synth-run",
    clock_domain_id: str = "synth-domain",
    symbol: str = "SIM",
    observation_kind: ObservationKind = ObservationKind.SOURCE_CHANGE,
    mono_delta_ns: int | None = 0,
    bid: str = "1.00",
    ask: str = "1.05",
) -> StoredUnderlyingQuote:
    return TrustedSyntheticProducer(fence).underlying(
        sequence=sequence,
        available_ns=available_ns,
        run_id=run_id,
        clock_domain_id=clock_domain_id,
        symbol=symbol,
        observation_kind=observation_kind,
        mono_delta_ns=mono_delta_ns,
        bid=bid,
        ask=ask,
    )
