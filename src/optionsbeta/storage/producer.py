"""Trusted-synthetic producer: content-bound seals registered in durable catalog."""

from __future__ import annotations

from typing import Mapping

from optionsbeta.storage.records import (
    ObservationKind,
    StoredCandle,
    StoredOptionQuote,
    StoredUnderlyingQuote,
)
from optionsbeta.storage.rights import Provenance, RightsFence, content_seal

PRODUCER_VERSION = "phase3-synthetic-1"


def _base_payload(**fields: object) -> dict[str, object]:
    # Exclude trust_token itself from the sealed material.
    return {key: value for key, value in fields.items() if key != "trust_token"}


class TrustedSyntheticProducer:
    def __init__(self, fence: RightsFence) -> None:
        self._fence = fence

    def seal_and_register(self, payload: Mapping[str, object]) -> str:
        seal = content_seal(payload)
        self._fence.catalog.register(seal)
        return seal

    def underlying(
        self,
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
        source_ns: int | None = None,
        request_ns: int | None = None,
        receipt_ns: int | None = None,
        cutoff_ns: int | None = None,
        stream_generation: int | None = 1,
        state_generation: int | None = 1,
        polling_revision: int | None = 0,
        gap_id: str | None = None,
    ) -> StoredUnderlyingQuote:
        receipt = receipt_ns if receipt_ns is not None else available_ns - 10
        request = request_ns if request_ns is not None else receipt - 5
        source = source_ns if source_ns is not None else available_ns - 50
        cutoff = cutoff_ns if cutoff_ns is not None else available_ns
        material = _base_payload(
            schema_version=1,
            producer_version=PRODUCER_VERSION,
            dataset="underlying_quotes",
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date="2026-12-15",
            symbol=symbol,
            instrument_id=f"{symbol}-1",
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=cutoff,
            provider_as_of_ns=None,
            stream_generation=stream_generation,
            state_generation=state_generation,
            polling_revision=polling_revision,
            bid=bid,
            ask=ask,
            bid_size=1,
            ask_size=1,
            observation_kind=observation_kind.value,
            provenance=Provenance.TRUSTED_SYNTHETIC.value,
            mono_delta_ns=mono_delta_ns,
            gap_id=gap_id,
        )
        seal = self.seal_and_register(material)
        return StoredUnderlyingQuote(
            producer_version=PRODUCER_VERSION,
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date="2026-12-15",
            symbol=symbol,
            instrument_id=f"{symbol}-1",
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=cutoff,
            provider_as_of_ns=None,
            stream_generation=stream_generation,
            state_generation=state_generation,
            polling_revision=polling_revision,
            bid=bid,
            ask=ask,
            bid_size=1,
            ask_size=1,
            observation_kind=observation_kind,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=seal,
            mono_delta_ns=mono_delta_ns,
            gap_id=gap_id,
        )

    def option(
        self,
        *,
        sequence: int,
        available_ns: int,
        run_id: str = "synth-run",
        clock_domain_id: str = "synth-domain",
        symbol: str = "SIM-OPT",
        underlying: str = "SIM",
        observation_kind: ObservationKind = ObservationKind.SOURCE_CHANGE,
        mono_delta_ns: int | None = 0,
        gap_id: str | None = None,
    ) -> StoredOptionQuote:
        receipt = available_ns - 10
        request = receipt - 5
        source = available_ns - 50
        material = _base_payload(
            schema_version=1,
            producer_version=PRODUCER_VERSION,
            dataset="option_quotes",
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date="2026-12-15",
            symbol=symbol,
            instrument_id=f"{symbol}-1",
            underlying=underlying,
            right="CALL",
            strike="100",
            expiration_ns=max(source + 86_400_000_000_000, 1_800_000_000_000_000_000),
            contract_multiplier=100,
            exercise_style="AMERICAN",
            settlement_type="PHYSICAL",
            terms_effective_ns=1,
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=available_ns,
            provider_as_of_ns=None,
            stream_generation=1,
            state_generation=1,
            polling_revision=0,
            bid="1.00",
            ask="1.10",
            bid_size=5,
            ask_size=5,
            observation_kind=observation_kind.value,
            provenance=Provenance.TRUSTED_SYNTHETIC.value,
            mono_delta_ns=mono_delta_ns,
            gap_id=gap_id,
        )
        seal = self.seal_and_register(material)
        return StoredOptionQuote(
            producer_version=PRODUCER_VERSION,
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date="2026-12-15",
            symbol=symbol,
            instrument_id=f"{symbol}-1",
            underlying=underlying,
            right="CALL",
            strike="100",
            expiration_ns=max(source + 86_400_000_000_000, 1_800_000_000_000_000_000),
            contract_multiplier=100,
            exercise_style="AMERICAN",
            settlement_type="PHYSICAL",
            terms_effective_ns=1,
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=available_ns,
            provider_as_of_ns=None,
            stream_generation=1,
            state_generation=1,
            polling_revision=0,
            bid="1.00",
            ask="1.10",
            bid_size=5,
            ask_size=5,
            observation_kind=observation_kind,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=seal,
            mono_delta_ns=mono_delta_ns,
            gap_id=gap_id,
        )

    def candle(
        self,
        *,
        sequence: int,
        available_ns: int,
        start_ns: int,
        end_ns: int,
        run_id: str = "synth-run",
        clock_domain_id: str = "synth-domain",
        symbol: str = "SIM",
        revision: int = 0,
        gap_id: str | None = None,
    ) -> StoredCandle:
        receipt = available_ns - 10
        material = _base_payload(
            schema_version=1,
            producer_version=PRODUCER_VERSION,
            dataset="candles",
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date="2026-12-15",
            symbol=symbol,
            instrument_id=f"{symbol}-1",
            start_ns=start_ns,
            end_ns=end_ns,
            open="1.00",
            high="1.10",
            low="0.90",
            close="1.05",
            volume="10",
            revision=revision,
            availability_ns=available_ns,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=available_ns,
            provider_as_of_ns=None,
            observation_kind=ObservationKind.CANDLE.value,
            provenance=Provenance.TRUSTED_SYNTHETIC.value,
            gap_id=gap_id,
        )
        seal = self.seal_and_register(material)
        return StoredCandle(
            producer_version=PRODUCER_VERSION,
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date="2026-12-15",
            symbol=symbol,
            instrument_id=f"{symbol}-1",
            start_ns=start_ns,
            end_ns=end_ns,
            open="1.00",
            high="1.10",
            low="0.90",
            close="1.05",
            volume="10",
            revision=revision,
            availability_ns=available_ns,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=available_ns,
            provider_as_of_ns=None,
            observation_kind=ObservationKind.CANDLE,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=seal,
            gap_id=gap_id,
        )
