"""Trusted-synthetic fixture factory — the only approved synthetic provenance path."""

from __future__ import annotations

from optionsbeta.storage.parquet_writer import PRODUCER_VERSION
from optionsbeta.storage.records import ObservationKind, StoredUnderlyingQuote
from optionsbeta.storage.rights import Provenance, RightsFence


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
) -> StoredUnderlyingQuote:
    token = fence.mark_trusted_synthetic(f"trusted-synthetic:{run_id}:{sequence}")
    receipt = available_ns - 10
    source = available_ns - 50
    return StoredUnderlyingQuote(
        producer_version=PRODUCER_VERSION,
        run_id=run_id,
        clock_domain_id=clock_domain_id,
        sequence=sequence,
        session_date="2026-12-15",
        symbol=symbol,
        instrument_id=f"{symbol}-1",
        source_ns=source,
        request_ns=receipt - 5,
        receipt_ns=receipt,
        available_ns=available_ns,
        cutoff_ns=available_ns,
        provider_as_of_ns=None,
        bid="1.00",
        ask="1.05",
        bid_size=1,
        ask_size=1,
        observation_kind=observation_kind,
        provenance=Provenance.TRUSTED_SYNTHETIC,
        trust_token=token,
        mono_delta_ns=mono_delta_ns,
    )
