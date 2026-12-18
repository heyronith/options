"""Bridge MarketRuntime observational snapshots into the analytics tap.

Owner-loop only: immutable ``PendingCapture`` enqueue — no catalog fsync,
sealing, or Parquet. Worker seals and publishes via ``publish_worker``.

Live admission is recorded independently of persistence outcome. Dependency
enqueue drops mark the frame with explicit storage-loss refs (never a silent
valid NO_PAIR). Decision frames use reserved tap item/byte capacity.
"""

from __future__ import annotations

import hashlib
import json
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal

from optionsbeta.core.schemas import DataQuality, OptionQuote, UnderlyingQuote
from optionsbeta.market_data.runtime import DualCoverage, MarketRuntime, Snapshot
from optionsbeta.market_data.state import CandleObservation
from optionsbeta.storage.analytics_tap import AnalyticsTap, TapResult
from optionsbeta.storage.pending import PendingCapture
from optionsbeta.storage.producer import PRODUCER_VERSION
from optionsbeta.storage.records import FrameKind, ObservationKind
from optionsbeta.storage.rights import Provenance, RightsFence

_LOST_FRAME_BOUND = 256


@dataclass(slots=True)
class BridgeStats:
    enqueued: int = 0
    dropped: int = 0
    denied: int = 0
    samples: int = 0
    candles_enqueued: int = 0
    frames_attempted: int = 0
    frames_enqueued: int = 0
    frames_dropped: int = 0
    frames_dropped_total: int = 0
    clock_faults: int = 0
    gaps: int = 0
    lost_frame_sequences: deque[int] = field(
        default_factory=lambda: deque(maxlen=_LOST_FRAME_BOUND)
    )
    lost_frame_intervals: list[tuple[int, int]] = field(default_factory=list)
    run_closed: bool = False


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
        self._frame_seq = 0
        self._last_source: dict[str, int] = {}
        # Only updated after successful enqueue: (instrument, start, end) -> (rev, digest, seq)
        self._seen_candle: dict[tuple[str, int, int], tuple[int, str, int]] = {}
        self._last_stream_generation: int | None = None
        self._active_gap_id: str | None = None
        self._reconnect_pending = False
        self._pending_lost_frames: deque[int] = deque(maxlen=_LOST_FRAME_BOUND)
        self.stats = BridgeStats()

    def publish_measure(
        self,
        coverage: DualCoverage,
        *,
        runtime: MarketRuntime | None = None,
    ) -> BridgeStats:
        """Publish observational snapshots and one decision frame from ``measure()``."""
        self.stats.samples += 1
        if runtime is None:
            self.stats.denied += 1
            return self.stats
        if not runtime.state.synthetic and not getattr(self._fence, "_allow_real", False):
            self.stats.denied += 1
            return self.stats
        if self.stats.run_closed:
            self.stats.denied += 1
            return self.stats

        reconnect = False
        stream_generation: int | None = None
        state_generation: int | None = None

        if not coverage.clock_ok:
            self.stats.clock_faults += 1
            frame_gap_id = f"clock-fault-{coverage.cutoff_ns}"
            self._active_gap_id = frame_gap_id
            self.stats.gaps += 1
            self._enqueue_decision_frame(
                coverage,
                runtime=runtime,
                frame_kind=FrameKind.CLOCK_FAULT,
                live_pairs=[],
                candle_refs=[],
                stream_generation=None,
                state_generation=None,
                frame_gap_id=frame_gap_id,
            )
            self._active_gap_id = None
            return self.stats

        for snap in coverage.observational:
            stream_generation = snap.stream_generation
            state_generation = snap.generation
            if self._note_stream_generation(snap.stream_generation, cutoff_ns=coverage.cutoff_ns):
                reconnect = True

        frame_gap_id = self._active_gap_id
        live_pairs: list[dict[str, object]] = []
        candle_refs: list[dict[str, object]] = []
        for snap in coverage.observational:
            if not snap.synthetic and not getattr(self._fence, "_allow_real", False):
                self.stats.denied += 1
                continue
            pair = self._enqueue_snapshot(snap, cutoff_ns=coverage.cutoff_ns, runtime=runtime)
            if pair is not None:
                live_pairs.append(pair)
            candle_refs.extend(
                self._enqueue_candles(runtime, snap, cutoff_ns=coverage.cutoff_ns)
            )

        # Frame kind from LIVE admission — never from persistence success alone.
        if reconnect or self._reconnect_pending:
            frame_kind = FrameKind.RECONNECT
            self._reconnect_pending = False
        elif frame_gap_id is not None and not live_pairs:
            frame_kind = FrameKind.GAP
        elif not live_pairs:
            frame_kind = FrameKind.NO_PAIR
        else:
            frame_kind = FrameKind.PAIRED

        self._enqueue_decision_frame(
            coverage,
            runtime=runtime,
            frame_kind=frame_kind,
            live_pairs=live_pairs,
            candle_refs=candle_refs,
            stream_generation=stream_generation,
            state_generation=state_generation,
            frame_gap_id=frame_gap_id if frame_kind is not FrameKind.PAIRED else None,
        )
        return self.stats

    def close_run(
        self,
        *,
        runtime: MarketRuntime,
        cutoff_ns: int | None = None,
        mono_ns: int | None = None,
    ) -> BridgeStats:
        """Persist a durable run watermark so trailing losses are detectable offline.

        Timestamps are a real paired clock sample from ``runtime.clock`` unless the
        caller supplies both ``cutoff_ns`` and ``mono_ns``. Never invents cutoff=1.
        """
        if not runtime.state.synthetic and not getattr(self._fence, "_allow_real", False):
            self.stats.denied += 1
            return self.stats
        if self.stats.run_closed:
            return self.stats
        if cutoff_ns is None:
            cutoff_ns = int(runtime.clock.utc_now_ns())
        if mono_ns is None:
            mono_ns = int(runtime.clock.monotonic_ns())
        self._frame_seq += 1
        frame_seq = self._frame_seq
        session_date = _session_date(cutoff_ns)
        lost_before = _coalesce_intervals(list(self._pending_lost_frames))
        material = {
            "schema_version": 1,
            "producer_version": PRODUCER_VERSION,
            "dataset": "decision_frames",
            "run_id": self._run_id,
            "clock_domain_id": self._clock_domain_id,
            "sequence": frame_seq,
            "session_date": session_date,
            "symbol": "__frame__",
            "instrument_id": f"frame-close-{frame_seq}",
            "frame_kind": FrameKind.NO_PAIR.value,
            "cutoff_ns": cutoff_ns,
            "mono_ns": mono_ns,
            "clock_ok": True,
            "receipt_ns": cutoff_ns,
            "available_ns": cutoff_ns,
            "stream_generation": None,
            "state_generation": None,
            "gap_id": None,
            "expected_json": "[]",
            "admitted_json": "[]",
            "missing_json": "[]",
            "candle_refs_json": "[]",
            "lost_before_json": _json_dumps(lost_before),
            "storage_loss_json": "[]",
            "attempted_so_far": self.stats.frames_attempted,
            "run_closed": True,
            "observation_kind": ObservationKind.DECISION_FRAME.value,
            "provenance": (
                Provenance.REAL.value
                if not runtime.state.synthetic
                else Provenance.TRUSTED_SYNTHETIC.value
            ),
        }
        authorized_real = not runtime.state.synthetic
        result = self._tap.try_enqueue(
            PendingCapture.from_runtime_bridge(
                dataset="decision_frames",
                sequence=frame_seq,
                symbol="__frame__",
                session_date=session_date,
                run_id=self._run_id,
                schema_version=1,
                producer_version=PRODUCER_VERSION,
                material=material,
                synthetic_session=not authorized_real,
                observation_quality=(
                    DataQuality.COMPLETE_FIELDS if authorized_real else DataQuality.SYNTHETIC
                ),
                authorized_real=authorized_real,
            )
        )
        self._account(result)
        if result is TapResult.ACCEPTED:
            self.stats.frames_enqueued += 1
            self._pending_lost_frames.clear()
            self.stats.run_closed = True
        else:
            self.stats.frames_dropped += 1
            self.stats.frames_dropped_total += 1
            self._record_lost_frame(frame_seq)
        return self.stats

    def _note_stream_generation(self, stream_generation: int, *, cutoff_ns: int) -> bool:
        prior = self._last_stream_generation
        self._last_stream_generation = stream_generation
        if prior is not None and prior != stream_generation:
            self._active_gap_id = f"reconnect-{prior}-to-{stream_generation}@{cutoff_ns}"
            self.stats.gaps += 1
            self._reconnect_pending = True
            return True
        return False

    def _enqueue_snapshot(
        self,
        snap: Snapshot,
        *,
        cutoff_ns: int,
        runtime: MarketRuntime,
    ) -> dict[str, object] | None:
        stock = snap.stock
        option = snap.option
        if not isinstance(stock.quote, UnderlyingQuote) or not isinstance(option.quote, OptionQuote):
            self.stats.denied += 1
            return None
        authorized_real = (not snap.synthetic) or (not runtime.state.synthetic)
        if authorized_real and not getattr(self._fence, "_allow_real", False):
            self.stats.denied += 1
            return None
        stock_quality = getattr(stock.quote, "data_quality", DataQuality.PARTIAL)
        option_quality = getattr(option.quote, "data_quality", DataQuality.PARTIAL)
        if authorized_real:
            if (
                stock_quality is not DataQuality.COMPLETE_FIELDS
                or option_quality is not DataQuality.COMPLETE_FIELDS
            ):
                self.stats.denied += 1
                return None
        elif stock_quality is not DataQuality.SYNTHETIC or option_quality is not DataQuality.SYNTHETIC:
            self.stats.denied += 1
            return None
        provenance = Provenance.REAL.value if authorized_real else Provenance.TRUSTED_SYNTHETIC.value
        if snap.contract.strike is None or snap.contract.right is None:
            self.stats.denied += 1
            return None

        session_date = _session_date(stock.available_ns or stock.received_ns)
        stock_kind = self._observation_kind(stock.quote.symbol, stock.quote.timestamp_ns)
        opt_kind = self._observation_kind(option.quote.symbol, option.quote.timestamp_ns)
        gap_id = self._active_gap_id

        self._seq += 1
        stock_seq = self._seq
        stock_material = {
            "schema_version": 1,
            "producer_version": PRODUCER_VERSION,
            "dataset": "underlying_quotes",
            "run_id": self._run_id,
            "clock_domain_id": self._clock_domain_id,
            "sequence": stock_seq,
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
            "provenance": provenance,
            "mono_delta_ns": _mono_delta(stock),
            "gap_id": gap_id,
        }
        stock_result = self._tap.try_enqueue(
            PendingCapture.from_runtime_bridge(
                dataset="underlying_quotes",
                sequence=stock_seq,
                symbol=stock.quote.symbol,
                session_date=session_date,
                run_id=self._run_id,
                schema_version=1,
                producer_version=PRODUCER_VERSION,
                material=stock_material,
                synthetic_session=not authorized_real,
                observation_quality=stock_quality,
                authorized_real=authorized_real,
            )
        )
        self._account(stock_result)

        self._seq += 1
        opt_seq = self._seq
        terms_effective = (
            snap.contract.equity_terms.effective_ns if snap.contract.equity_terms else None
        )
        opt_material = {
            "schema_version": 1,
            "producer_version": PRODUCER_VERSION,
            "dataset": "option_quotes",
            "run_id": self._run_id,
            "clock_domain_id": self._clock_domain_id,
            "sequence": opt_seq,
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
            "provenance": provenance,
            "mono_delta_ns": _mono_delta(option),
            "gap_id": gap_id,
        }
        # BBO lives on quote; IV/Greeks/aux live on Observation.auxiliary after state normalize.
        aux = getattr(option, "auxiliary", None)
        if aux is not None:
            observed = {
                "implied_volatility": _dec(aux.implied_volatility),
                "delta": _dec(aux.delta),
                "gamma": _dec(aux.gamma),
                "theta": _dec(aux.theta),
                "vega": _dec(aux.vega),
                "rho": _dec(aux.rho),
            }
            aux_volume = aux.volume
            aux_open_interest = aux.open_interest
            aux_last = aux.last
            aux_last_trade_ns = aux.last_trade_timestamp_ns
        else:
            observed = {
                "implied_volatility": _dec(option.quote.implied_volatility),
                "delta": _dec(option.quote.delta),
                "gamma": _dec(option.quote.gamma),
                "theta": _dec(option.quote.theta),
                "vega": _dec(option.quote.vega),
                "rho": _dec(option.quote.rho),
            }
            aux_volume = option.quote.volume
            aux_open_interest = option.quote.open_interest
            aux_last = option.quote.last
            aux_last_trade_ns = option.quote.last_trade_timestamp_ns
        opt_schema = 1
        if authorized_real or any(value is not None for value in observed.values()):
            opt_schema = 2
            opt_material["schema_version"] = 2
            opt_material.update(observed)
            opt_material.update(
                {
                    "volume": None if aux_volume is None else str(aux_volume),
                    "open_interest": aux_open_interest,
                    "last": _dec(aux_last),
                    "last_trade_ns": aux_last_trade_ns,
                }
            )
        opt_result = self._tap.try_enqueue(
            PendingCapture.from_runtime_bridge(
                dataset="option_quotes",
                sequence=opt_seq,
                symbol=option.quote.symbol,
                session_date=session_date,
                run_id=self._run_id,
                schema_version=opt_schema,
                producer_version=PRODUCER_VERSION,
                material=opt_material,
                synthetic_session=not authorized_real,
                observation_quality=option_quality,
                authorized_real=authorized_real,
            )
        )
        self._account(opt_result)
        self._active_gap_id = None

        stock_status = "accepted" if stock_result is TapResult.ACCEPTED else "dropped"
        opt_status = "accepted" if opt_result is TapResult.ACCEPTED else "dropped"
        # Live admission is always returned — persistence outcome is explicit.
        return {
            "option_symbol": option.quote.symbol,
            "underlying_symbol": stock.quote.symbol,
            "underlying_ref": {
                "dataset": "underlying_quotes",
                "run_id": self._run_id,
                "symbol": stock.quote.symbol,
                "sequence": stock_seq,
            },
            "option_ref": {
                "dataset": "option_quotes",
                "run_id": self._run_id,
                "symbol": option.quote.symbol,
                "sequence": opt_seq,
            },
            "stock_enqueue_status": stock_status,
            "option_enqueue_status": opt_status,
            "enqueue_status": (
                "accepted" if stock_status == "accepted" and opt_status == "accepted" else "dropped"
            ),
            "stock": {
                "source_ns": stock.quote.timestamp_ns,
                "request_ns": stock.requested_ns,
                "receipt_ns": stock.received_ns,
                "available_ns": int(stock.available_ns or stock.received_ns),
                "bid": _dec(stock.quote.bid),
                "ask": _dec(stock.quote.ask),
                "bid_size": stock.quote.bid_size,
                "ask_size": stock.quote.ask_size,
                "observation_kind": stock_kind.value,
            },
            "option": {
                "source_ns": option.quote.timestamp_ns,
                "request_ns": option.requested_ns,
                "receipt_ns": option.received_ns,
                "available_ns": int(option.available_ns or option.received_ns),
                "bid": _dec(option.quote.bid),
                "ask": _dec(option.quote.ask),
                "bid_size": option.quote.bid_size,
                "ask_size": option.quote.ask_size,
                "observation_kind": opt_kind.value,
                "implied_volatility": _dec(option.quote.implied_volatility),
                "delta": _dec(option.quote.delta),
                "gamma": _dec(option.quote.gamma),
                "theta": _dec(option.quote.theta),
                "vega": _dec(option.quote.vega),
                "rho": _dec(option.quote.rho),
            },
            "stream_generation": snap.stream_generation,
            "state_generation": snap.generation,
            "polling_revision": snap.revision,
        }

    def _enqueue_candles(
        self,
        runtime: MarketRuntime,
        snap: Snapshot,
        *,
        cutoff_ns: int,
    ) -> list[dict[str, object]]:
        authorized_real = (not runtime.state.synthetic) or (not snap.synthetic)
        if authorized_real and not getattr(self._fence, "_allow_real", False):
            self.stats.denied += 1
            return []
        if not authorized_real and (not runtime.state.synthetic or not snap.synthetic):
            self.stats.denied += 1
            return []
        symbol = snap.stock.quote.symbol if isinstance(snap.stock.quote, UnderlyingQuote) else None
        if symbol is None:
            return []
        refs: list[dict[str, object]] = []
        for item in runtime.candles(symbol):
            ref = self._enqueue_candle(
                item,
                cutoff_ns=cutoff_ns,
                session_date=_session_date(item.available_ns),
                runtime=runtime,
            )
            if ref is not None:
                refs.append(ref)
        return refs

    def _enqueue_candle(
        self,
        item: CandleObservation,
        *,
        cutoff_ns: int,
        session_date: str,
        runtime: MarketRuntime,
    ) -> dict[str, object] | None:
        candle = item.candle
        if not candle.is_complete:
            self.stats.denied += 1
            return None
        if item.available_ns < candle.end_ns:
            self.stats.denied += 1
            return None
        quality = getattr(candle, "data_quality", DataQuality.PARTIAL)
        authorized_real = not runtime.state.synthetic
        if authorized_real:
            if not getattr(self._fence, "_allow_real", False) or quality is not DataQuality.COMPLETE_FIELDS:
                self.stats.denied += 1
                return None
        elif quality is not DataQuality.SYNTHETIC:
            self.stats.denied += 1
            return None
        provenance = Provenance.REAL.value if authorized_real else Provenance.TRUSTED_SYNTHETIC.value
        content_digest = _candle_content_digest(candle)
        key = (str(candle.instrument_id), int(candle.start_ns), int(candle.end_ns))
        prior = self._seen_candle.get(key)
        if prior is not None and prior[1] == content_digest:
            return {
                "instrument_id": str(candle.instrument_id),
                "start_ns": int(candle.start_ns),
                "end_ns": int(candle.end_ns),
                "revision": prior[0],
                "content_digest": content_digest,
                "sequence": prior[2],
                "unchanged": True,
                "clock_domain_id": self._clock_domain_id,
                "enqueue_status": "referenced",
            }
        revision = 0 if prior is None else prior[0] + 1
        kind = (
            ObservationKind.REOBSERVATION
            if prior is not None
            else ObservationKind.CANDLE
        )
        self._seq += 1
        sequence = self._seq
        material = {
            "schema_version": 1,
            "producer_version": PRODUCER_VERSION,
            "dataset": "candles",
            "run_id": self._run_id,
            "clock_domain_id": self._clock_domain_id,
            "sequence": sequence,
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
            "provenance": provenance,
            "gap_id": self._active_gap_id,
        }
        result = self._tap.try_enqueue(
            PendingCapture.from_runtime_bridge(
                dataset="candles",
                sequence=sequence,
                symbol=str(candle.instrument_id),
                session_date=session_date,
                run_id=self._run_id,
                schema_version=1,
                producer_version=PRODUCER_VERSION,
                material=material,
                synthetic_session=not authorized_real,
                observation_quality=quality,
                authorized_real=authorized_real,
            )
        )
        self._account(result)
        if result is TapResult.ACCEPTED:
            self._seen_candle[key] = (revision, content_digest, sequence)
            self.stats.candles_enqueued += 1
            return {
                "instrument_id": str(candle.instrument_id),
                "start_ns": int(candle.start_ns),
                "end_ns": int(candle.end_ns),
                "revision": revision,
                "content_digest": content_digest,
                "sequence": sequence,
                "unchanged": False,
                "clock_domain_id": self._clock_domain_id,
                "enqueue_status": "accepted",
            }
        return {
            "instrument_id": str(candle.instrument_id),
            "start_ns": int(candle.start_ns),
            "end_ns": int(candle.end_ns),
            "revision": revision,
            "content_digest": content_digest,
            "sequence": sequence,
            "unchanged": False,
            "clock_domain_id": self._clock_domain_id,
            "enqueue_status": "dropped",
        }

    def _enqueue_decision_frame(
        self,
        coverage: DualCoverage,
        *,
        runtime: MarketRuntime,
        frame_kind: FrameKind,
        live_pairs: list[dict[str, object]],
        candle_refs: list[dict[str, object]],
        stream_generation: int | None,
        state_generation: int | None,
        frame_gap_id: str | None,
    ) -> None:
        authorized_real = not runtime.state.synthetic
        if authorized_real and not getattr(self._fence, "_allow_real", False):
            self.stats.denied += 1
            return
        if not authorized_real and not runtime.state.synthetic:
            self.stats.denied += 1
            return
        expected = _expected_candidates(runtime)
        provenance = Provenance.REAL.value if authorized_real else Provenance.TRUSTED_SYNTHETIC.value
        frame_quality = DataQuality.COMPLETE_FIELDS if authorized_real else DataQuality.SYNTHETIC
        live_symbols = {str(item["option_symbol"]) for item in live_pairs}
        missing = [
            {**item, "reason": "not_admitted_at_cutoff"}
            for item in expected
            if item["symbol"] not in live_symbols
        ]
        storage_losses = []
        for pair in live_pairs:
            if pair.get("enqueue_status") == "dropped":
                storage_losses.append(
                    {
                        "reason": "dependency_enqueue_dropped",
                        "option_symbol": pair["option_symbol"],
                        "underlying_ref": pair["underlying_ref"],
                        "option_ref": pair["option_ref"],
                        "stock_enqueue_status": pair.get("stock_enqueue_status"),
                        "option_enqueue_status": pair.get("option_enqueue_status"),
                    }
                )
        for ref in candle_refs:
            if ref.get("enqueue_status") == "dropped":
                storage_losses.append(
                    {
                        "reason": "candle_enqueue_dropped",
                        "instrument_id": ref.get("instrument_id"),
                        "sequence": ref.get("sequence"),
                    }
                )

        self._frame_seq += 1
        self.stats.frames_attempted += 1
        frame_seq = self._frame_seq
        session_date = _session_date(coverage.cutoff_ns)
        lost_before = _coalesce_intervals(list(self._pending_lost_frames))
        material = {
            "schema_version": 1,
            "producer_version": PRODUCER_VERSION,
            "dataset": "decision_frames",
            "run_id": self._run_id,
            "clock_domain_id": self._clock_domain_id,
            "sequence": frame_seq,
            "session_date": session_date,
            "symbol": "__frame__",
            "instrument_id": f"frame-{frame_seq}",
            "frame_kind": frame_kind.value,
            "cutoff_ns": coverage.cutoff_ns,
            "mono_ns": coverage.mono_ns,
            "clock_ok": coverage.clock_ok,
            "receipt_ns": coverage.cutoff_ns,
            "available_ns": coverage.cutoff_ns,
            "stream_generation": stream_generation,
            "state_generation": state_generation,
            "gap_id": frame_gap_id,
            "expected_json": _json_dumps(expected),
            # Live pairs retained even when deps dropped (enqueue_status on each).
            "admitted_json": _json_dumps(live_pairs),
            "missing_json": _json_dumps(missing),
            "candle_refs_json": _json_dumps(candle_refs),
            "lost_before_json": _json_dumps(lost_before),
            "storage_loss_json": _json_dumps(storage_losses),
            "attempted_so_far": self.stats.frames_attempted,
            "run_closed": False,
            "observation_kind": ObservationKind.DECISION_FRAME.value,
            "provenance": provenance,
        }
        result = self._tap.try_enqueue(
            PendingCapture.from_runtime_bridge(
                dataset="decision_frames",
                sequence=frame_seq,
                symbol="__frame__",
                session_date=session_date,
                run_id=self._run_id,
                schema_version=1,
                producer_version=PRODUCER_VERSION,
                material=material,
                synthetic_session=not authorized_real,
                observation_quality=frame_quality,
                authorized_real=authorized_real,
            )
        )
        self._account(result)
        if result is TapResult.ACCEPTED:
            self.stats.frames_enqueued += 1
            self._pending_lost_frames.clear()
        else:
            self.stats.frames_dropped += 1
            self.stats.frames_dropped_total += 1
            self._record_lost_frame(frame_seq)

    def _record_lost_frame(self, frame_seq: int) -> None:
        self.stats.lost_frame_sequences.append(frame_seq)
        self._pending_lost_frames.append(frame_seq)
        self.stats.lost_frame_intervals = _coalesce_intervals(
            list(self.stats.lost_frame_sequences)
        )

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


def _expected_candidates(runtime: MarketRuntime) -> list[dict[str, object]]:
    out: list[dict[str, object]] = []
    for key, contract in runtime.poller.contracts.items():
        out.append(
            {
                "symbol": key,
                "option_symbol": contract.option_symbol,
                "instrument_id": contract.instrument_id,
                "underlying": contract.underlying,
            }
        )
    return out


def _coalesce_intervals(seqs: list[int]) -> list[tuple[int, int]]:
    if not seqs:
        return []
    ordered = sorted(set(seqs))
    start = ordered[0]
    prev = ordered[0]
    out: list[tuple[int, int]] = []
    for seq in ordered[1:]:
        if seq == prev + 1:
            prev = seq
            continue
        out.append((start, prev))
        start = prev = seq
    out.append((start, prev))
    return out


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


def _candle_content_digest(candle) -> str:
    payload = {
        "open": _dec(candle.open),
        "high": _dec(candle.high),
        "low": _dec(candle.low),
        "close": _dec(candle.close),
        "volume": _dec(candle.volume),
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _json_dumps(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
