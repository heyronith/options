"""Bridge MarketRuntime observational snapshots into the analytics tap.

Owner-loop only: immutable ``PendingCapture`` enqueue — no catalog fsync,
sealing, or Parquet. Worker seals and publishes via ``publish_worker``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal

from optionsbeta.core.schemas import OptionQuote, UnderlyingQuote
from optionsbeta.market_data.runtime import DualCoverage, MarketRuntime, Snapshot
from optionsbeta.market_data.state import CandleObservation
from optionsbeta.storage.analytics_tap import AnalyticsTap, TapResult
from optionsbeta.storage.pending import PendingCapture
from optionsbeta.storage.producer import PRODUCER_VERSION
from optionsbeta.storage.records import ObservationKind
from optionsbeta.storage.rights import Provenance, RightsFence


@dataclass(slots=True)
class BridgeStats:
    enqueued: int = 0
    dropped: int = 0
    denied: int = 0
    samples: int = 0
    candles_enqueued: int = 0
    clock_faults: int = 0
    gaps: int = 0


class RuntimeAnalyticsBridge:
    def __init__(
        self,
        *,
        fence: RightsFence,
        tap: AnalyticsTap,
        run_id: str = "runtime-synth",
        clock_domain_id: str = "synth-domain",
    ) -> None:
        self._fence = fence
        self._tap = tap
        self._run_id = run_id
        self._clock_domain_id = clock_domain_id
        self._seq = 0
        self._last_source: dict[str, int] = {}
        self._seen_candle: dict[tuple[str, int, int], int] = {}
        self._last_stream_generation: int | None = None
        self._active_gap_id: str | None = None
        self.stats = BridgeStats()

    def publish_measure(
        self,
        coverage: DualCoverage,
        *,
        runtime: MarketRuntime | None = None,
    ) -> BridgeStats:
        """Publish observational snapshots from ``MarketRuntime.measure()``."""
        self.stats.samples += 1
        if not coverage.clock_ok:
            self.stats.clock_faults += 1
            self._active_gap_id = f"clock-fault-{coverage.cutoff_ns}"
            self.stats.gaps += 1
            return self.stats
        for snap in coverage.observational:
            self._note_stream_generation(snap.stream_generation, cutoff_ns=coverage.cutoff_ns)
            self._enqueue_snapshot(snap, cutoff_ns=coverage.cutoff_ns)
            if runtime is not None and snap.synthetic:
                self._enqueue_candles(runtime, snap, cutoff_ns=coverage.cutoff_ns)
        return self.stats

    def _note_stream_generation(self, stream_generation: int, *, cutoff_ns: int) -> None:
        prior = self._last_stream_generation
        self._last_stream_generation = stream_generation
        if prior is not None and prior != stream_generation:
            self._active_gap_id = f"reconnect-{prior}-to-{stream_generation}@{cutoff_ns}"
            self.stats.gaps += 1

    def _enqueue_snapshot(self, snap: Snapshot, *, cutoff_ns: int) -> None:
        stock = snap.stock
        option = snap.option
        if not isinstance(stock.quote, UnderlyingQuote) or not isinstance(option.quote, OptionQuote):
            self.stats.denied += 1
            return
        if not snap.synthetic:
            self.stats.denied += 1
            return

        session_date = _session_date(stock.available_ns or stock.received_ns)
        stock_kind = self._observation_kind(stock.quote.symbol, stock.quote.timestamp_ns)
        self._seq += 1
        mono = _mono_delta(stock)
        gap_id = self._active_gap_id
        stock_material = {
            "schema_version": 1,
            "producer_version": PRODUCER_VERSION,
            "dataset": "underlying_quotes",
            "run_id": self._run_id,
            "clock_domain_id": self._clock_domain_id,
            "sequence": self._seq,
            "session_date": session_date,
            "symbol": stock.quote.symbol,
            "instrument_id": stock.provider_id or stock.quote.symbol,
            "source_ns": stock.quote.timestamp_ns,
            "request_ns": stock.requested_ns,
            "receipt_ns": stock.received_ns,
            "available_ns": int(stock.available_ns or stock.received_ns),
            "cutoff_ns": cutoff_ns,
            "provider_as_of_ns": stock.provider_valid_as_of_ns,
            "stream_generation": snap.stream_generation,
            "state_generation": snap.generation,
            "polling_revision": snap.revision,
            "bid": _dec(stock.quote.bid),
            "ask": _dec(stock.quote.ask),
            "bid_size": stock.quote.bid_size,
            "ask_size": stock.quote.ask_size,
            "observation_kind": stock_kind.value,
            "provenance": Provenance.TRUSTED_SYNTHETIC.value,
            "mono_delta_ns": mono,
            "gap_id": gap_id,
        }
        self._account(
            self._tap.try_enqueue(
                PendingCapture.trusted(
                    dataset="underlying_quotes",
                    sequence=self._seq,
                    symbol=stock.quote.symbol,
                    session_date=session_date,
                    run_id=self._run_id,
                    schema_version=1,
                    producer_version=PRODUCER_VERSION,
                    material=stock_material,
                    origin="runtime_bridge",
                )
            )
        )

        if snap.contract.strike is None or snap.contract.right is None:
            self.stats.denied += 1
            return
        opt_kind = self._observation_kind(option.quote.symbol, option.quote.timestamp_ns)
        self._seq += 1
        terms_effective = (
            snap.contract.equity_terms.effective_ns if snap.contract.equity_terms else None
        )
        opt_material = {
            "schema_version": 1,
            "producer_version": PRODUCER_VERSION,
            "dataset": "option_quotes",
            "run_id": self._run_id,
            "clock_domain_id": self._clock_domain_id,
            "sequence": self._seq,
            "session_date": session_date,
            "symbol": option.quote.symbol,
            "instrument_id": option.quote.instrument_id,
            "underlying": snap.contract.underlying,
            "right": snap.contract.right.value,
            "strike": _dec(snap.contract.strike),
            "expiration_ns": snap.contract.expiration_timestamp_ns,
            "contract_multiplier": snap.contract.contract_multiplier,
            "exercise_style": (
                snap.contract.exercise_style.value if snap.contract.exercise_style else None
            ),
            "settlement_type": (
                snap.contract.settlement_type.value if snap.contract.settlement_type else None
            ),
            "terms_effective_ns": terms_effective,
            "source_ns": option.quote.timestamp_ns,
            "request_ns": option.requested_ns,
            "receipt_ns": option.received_ns,
            "available_ns": int(option.available_ns or option.received_ns),
            "cutoff_ns": cutoff_ns,
            "provider_as_of_ns": option.provider_valid_as_of_ns,
            "stream_generation": snap.stream_generation,
            "state_generation": snap.generation,
            "polling_revision": snap.revision,
            "bid": _dec(option.quote.bid),
            "ask": _dec(option.quote.ask),
            "bid_size": option.quote.bid_size,
            "ask_size": option.quote.ask_size,
            "observation_kind": opt_kind.value,
            "provenance": Provenance.TRUSTED_SYNTHETIC.value,
            "mono_delta_ns": _mono_delta(option),
            "gap_id": gap_id,
        }
        self._account(
            self._tap.try_enqueue(
                PendingCapture.trusted(
                    dataset="option_quotes",
                    sequence=self._seq,
                    symbol=option.quote.symbol,
                    session_date=session_date,
                    run_id=self._run_id,
                    schema_version=1,
                    producer_version=PRODUCER_VERSION,
                    material=opt_material,
                    origin="runtime_bridge",
                )
            )
        )
        # Gap annotation applies once per reconnect/fault window.
        self._active_gap_id = None

    def _enqueue_candles(
        self,
        runtime: MarketRuntime,
        snap: Snapshot,
        *,
        cutoff_ns: int,
    ) -> None:
        symbol = snap.stock.quote.symbol if isinstance(snap.stock.quote, UnderlyingQuote) else None
        if symbol is None:
            return
        for item in runtime.candles(symbol):
            self._enqueue_candle(
                item,
                cutoff_ns=cutoff_ns,
                session_date=_session_date(item.available_ns),
            )

    def _enqueue_candle(
        self,
        item: CandleObservation,
        *,
        cutoff_ns: int,
        session_date: str,
    ) -> None:
        candle = item.candle
        if not candle.is_complete:
            self.stats.denied += 1
            return
        if item.available_ns < candle.end_ns:
            self.stats.denied += 1
            return
        revision = int(item.generation)
        key = (str(candle.instrument_id), int(candle.start_ns), int(candle.end_ns))
        prior_rev = self._seen_candle.get(key)
        if prior_rev is not None and prior_rev == revision:
            # Already captured this complete candle revision — do not resend history.
            return
        kind = (
            ObservationKind.REOBSERVATION
            if prior_rev is not None
            else ObservationKind.CANDLE
        )
        self._seen_candle[key] = revision
        self._seq += 1
        material = {
            "schema_version": 1,
            "producer_version": PRODUCER_VERSION,
            "dataset": "candles",
            "run_id": self._run_id,
            "clock_domain_id": self._clock_domain_id,
            "sequence": self._seq,
            "session_date": session_date,
            "symbol": candle.instrument_id,
            "instrument_id": candle.instrument_id,
            "start_ns": candle.start_ns,
            "end_ns": candle.end_ns,
            "open": _dec(candle.open),
            "high": _dec(candle.high),
            "low": _dec(candle.low),
            "close": _dec(candle.close),
            "volume": _dec(candle.volume),
            "revision": revision,
            "availability_ns": item.available_ns,
            "receipt_ns": item.received_ns,
            "available_ns": item.available_ns,
            "cutoff_ns": cutoff_ns,
            "provider_as_of_ns": None,
            "observation_kind": kind.value,
            "provenance": Provenance.TRUSTED_SYNTHETIC.value,
            "gap_id": self._active_gap_id,
        }
        result = self._tap.try_enqueue(
            PendingCapture.trusted(
                dataset="candles",
                sequence=self._seq,
                symbol=str(candle.instrument_id),
                session_date=session_date,
                run_id=self._run_id,
                schema_version=1,
                producer_version=PRODUCER_VERSION,
                material=material,
                origin="runtime_bridge",
            )
        )
        self._account(result)
        if result is TapResult.ACCEPTED:
            self.stats.candles_enqueued += 1

    def _observation_kind(self, symbol: str, source_ns: int) -> ObservationKind:
        prior = self._last_source.get(symbol)
        self._last_source[symbol] = source_ns
        if prior is not None and prior == source_ns:
            return ObservationKind.REOBSERVATION
        return ObservationKind.SOURCE_CHANGE

    def _account(self, result: TapResult) -> None:
        if result is TapResult.ACCEPTED:
            self.stats.enqueued += 1
        elif result is TapResult.DROPPED_GAP:
            self.stats.dropped += 1
        else:
            self.stats.denied += 1


def _session_date(available_ns: int) -> str:
    return datetime.fromtimestamp(available_ns / 1e9, tz=timezone.utc).strftime("%Y-%m-%d")


def _mono_delta(obs) -> int | None:
    if obs.requested_mono_ns is None or obs.received_mono_ns is None:
        return None
    return int(obs.received_mono_ns - obs.requested_mono_ns)


def _dec(value: Decimal | str | None) -> str | None:
    if value is None:
        return None
    return format(Decimal(str(value)), "f")
