"""Bridge MarketRuntime observational snapshots into the analytics tap.

Owner-loop only: converts immutable Snapshot views into sealed synthetic records
and nonblocking-enqueues them. Never registers on EventBus fanout.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from optionsbeta.core.schemas import OptionQuote, UnderlyingQuote
from optionsbeta.market_data.runtime import DualCoverage, Snapshot
from optionsbeta.storage.analytics_tap import AnalyticsTap, TapResult
from optionsbeta.storage.producer import PRODUCER_VERSION, TrustedSyntheticProducer, _base_payload
from optionsbeta.storage.records import ObservationKind, StoredOptionQuote
from optionsbeta.storage.rights import Provenance, RightsFence


@dataclass(slots=True)
class BridgeStats:
    enqueued: int = 0
    dropped: int = 0
    denied: int = 0
    samples: int = 0


class RuntimeAnalyticsBridge:
    def __init__(self, *, fence: RightsFence, tap: AnalyticsTap, run_id: str = "runtime-synth") -> None:
        self._producer = TrustedSyntheticProducer(fence)
        self._tap = tap
        self._run_id = run_id
        self._seq = 0
        self.stats = BridgeStats()

    def publish_measure(self, coverage: DualCoverage) -> BridgeStats:
        """Publish observational snapshots from ``MarketRuntime.measure()``."""
        self.stats.samples += 1
        if not coverage.clock_ok:
            return self.stats
        for snap in coverage.observational:
            self._enqueue_snapshot(snap, cutoff_ns=coverage.cutoff_ns)
        return self.stats

    def _enqueue_snapshot(self, snap: Snapshot, *, cutoff_ns: int) -> None:
        stock = snap.stock
        option = snap.option
        if not isinstance(stock.quote, UnderlyingQuote) or not isinstance(option.quote, OptionQuote):
            self.stats.denied += 1
            return
        if not snap.synthetic:
            self.stats.denied += 1
            return

        kind = ObservationKind.SOURCE_CHANGE
        self._seq += 1
        underlying = self._producer.underlying(
            sequence=self._seq,
            available_ns=int(stock.available_ns or stock.received_ns),
            run_id=self._run_id,
            symbol=stock.quote.symbol,
            observation_kind=kind,
            source_ns=stock.quote.timestamp_ns,
            request_ns=stock.requested_ns,
            receipt_ns=stock.received_ns,
            cutoff_ns=cutoff_ns,
            bid=_dec(stock.quote.bid),
            ask=_dec(stock.quote.ask),
            stream_generation=snap.stream_generation,
            state_generation=snap.generation,
            polling_revision=snap.revision,
        )
        self._account(self._tap.try_enqueue(underlying))

        self._seq += 1
        receipt = int(option.received_ns)
        available = int(option.available_ns or option.received_ns)
        request = int(option.requested_ns) if option.requested_ns else receipt - 5
        source = option.quote.timestamp_ns
        right = "CALL" if option.quote.symbol.upper().endswith("C") or "C-" in option.quote.symbol.upper() else "PUT"
        # Prefer contract right when available.
        if snap.contract.right is not None:
            right = snap.contract.right.value
        material = _base_payload(
            schema_version=1,
            producer_version=PRODUCER_VERSION,
            dataset="option_quotes",
            run_id=self._run_id,
            clock_domain_id="synth-domain",
            sequence=self._seq,
            session_date="2026-12-15",
            symbol=option.quote.symbol,
            instrument_id=option.quote.instrument_id,
            underlying=stock.quote.symbol,
            right=right,
            strike=_dec(snap.contract.strike) or "100",
            expiration_ns=snap.contract.expiration_timestamp_ns,
            contract_multiplier=snap.contract.contract_multiplier or 100,
            exercise_style=(
                snap.contract.exercise_style.value if snap.contract.exercise_style else "AMERICAN"
            ),
            settlement_type=(
                snap.contract.settlement_type.value if snap.contract.settlement_type else "PHYSICAL"
            ),
            terms_effective_ns=1,
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available,
            cutoff_ns=cutoff_ns,
            provider_as_of_ns=None,
            stream_generation=snap.stream_generation,
            state_generation=snap.generation,
            polling_revision=snap.revision,
            bid=_dec(option.quote.bid),
            ask=_dec(option.quote.ask),
            bid_size=option.quote.bid_size,
            ask_size=option.quote.ask_size,
            observation_kind=kind.value,
            provenance=Provenance.TRUSTED_SYNTHETIC.value,
            mono_delta_ns=0,
            gap_id=None,
        )
        seal = self._producer.seal_and_register(material)
        option_record = StoredOptionQuote(
            producer_version=PRODUCER_VERSION,
            run_id=self._run_id,
            clock_domain_id="synth-domain",
            sequence=self._seq,
            session_date="2026-12-15",
            symbol=option.quote.symbol,
            instrument_id=option.quote.instrument_id,
            underlying=stock.quote.symbol,
            right=right,  # type: ignore[arg-type]
            strike=material["strike"],  # type: ignore[arg-type]
            expiration_ns=int(material["expiration_ns"]),  # type: ignore[arg-type]
            contract_multiplier=int(material["contract_multiplier"]),  # type: ignore[arg-type]
            exercise_style=str(material["exercise_style"]),
            settlement_type=str(material["settlement_type"]),
            terms_effective_ns=1,
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available,
            cutoff_ns=cutoff_ns,
            stream_generation=snap.stream_generation,
            state_generation=snap.generation,
            polling_revision=snap.revision,
            bid=option.quote.bid,
            ask=option.quote.ask,
            bid_size=option.quote.bid_size,
            ask_size=option.quote.ask_size,
            observation_kind=kind,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=seal,
            mono_delta_ns=0,
        )
        self._account(self._tap.try_enqueue(option_record))

    def _account(self, result: TapResult) -> None:
        if result is TapResult.ACCEPTED:
            self.stats.enqueued += 1
        elif result is TapResult.DROPPED_GAP:
            self.stats.dropped += 1
        else:
            self.stats.denied += 1


def _dec(value: Decimal | str | None) -> str | None:
    if value is None:
        return None
    return format(Decimal(str(value)), "f")
