"""Single-thread real-source owner. FixtureRuntimeOwner stays fixture-only."""

from __future__ import annotations

import json
import os
import resource
import threading
import time
from collections import OrderedDict, deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from queue import Empty, Full, Queue

from optionsbeta.config import AppConfig, load_config
from optionsbeta.core.clock import Clock, ReplayClock, SystemClock
from optionsbeta.dashboard.commands import (
    COMMAND_TIMEOUT_S,
    CommandFault,
    CommandQueue,
    CommandRejected,
    CommandResult,
    payload_digest,
)
from optionsbeta.execution.fixture_pipeline import (
    PipelineResult,
    clock_is_ok,
    load_fixture_models,
    make_workers,
    recompute_books,
)
from optionsbeta.execution.owner import frame_content_digest, production_storage_budgets
from optionsbeta.execution.paper_loop import LoopTick, PaperLoop
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.execution.real_pipeline import (
    RealFrame,
    RealPipelineCompute,
    compute_real_forecast_pricing,
    real_forecasting,
    real_pricing,
    require_real_frame,
    score_real_pipeline,
)
from optionsbeta.execution.real_replay import RealReplayTrace, compare_real_replay, replay_requires_complete_chain
from optionsbeta.monitoring.latency_monitor import LatencyMonitor
from optionsbeta.risk.types import ClockSample, HealthSample
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.operational_seal import operational_journal_material, register_operational_seal
from optionsbeta.storage.rights import Provenance
from optionsbeta.storage.sqlite_store import SqliteOperationalStore
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import _research_contract
from optionsbeta.strategy.exit import forecast_exit_reasons
from optionsbeta.strategy.types import DecisionKind, ResearchDecision

CLOCK_INTERVAL_S = 0.05
HEARTBEAT_INTERVAL_NS = 250_000_000
FRESH_NS = 2_000_000_000
COMMAND_QUEUE_MAX = 32
EMERGENCY_QUEUE_MAX = 8
FRAME_QUEUE_MAX = 8
OWNER_CALL_MAX = 32
APPLIED_QUOTE_MAX = 256


@dataclass(slots=True)
class _QueuedCommand:
    payload: dict[str, object]
    future: Future[CommandResult]
    emergency: bool


@dataclass(slots=True)
class _ComputeItem:
    frame: RealFrame
    future: Future[PipelineResult]
    generation: int
    frame_ref: str
    digest: str


class RealRuntimeOwner:
    """Timestamped real-source event owner. HTTP/WS never mutate engine state directly."""

    def __init__(
        self,
        sqlite_path: Path,
        *,
        fees: VerifiedFeeSchedule,
        config: AppConfig | None = None,
        paper_submission_enabled: bool = False,
        shadow: bool = True,
        clock: Clock | None = None,
        load_models: bool | None = None,
        models_root: Path | None = None,
        clock_domain_id: str = "real-operator",
        storage_budgets: StorageBudgets | None = None,
        pricing=None,
        forecasting=None,
    ) -> None:
        self.sqlite_path = Path(sqlite_path)
        self.fees = fees
        self.config = config if config is not None else load_config("config/system.yaml")
        self.paper_submission_enabled = paper_submission_enabled
        self.shadow = shadow
        self.clock_domain_id = clock_domain_id
        self.fixture_mode = False
        self._clock = clock if clock is not None else SystemClock()
        self._replay = isinstance(self._clock, ReplayClock)
        self._load_models = (
            os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1" if load_models is None else load_models
        )
        self._models_root = models_root if models_root is not None else Path(self.config.forecasting.models_root)
        if not self._models_root.is_absolute():
            self._models_root = Path(__file__).resolve().parents[3] / self._models_root
        self.storage_budgets = (
            storage_budgets if storage_budgets is not None else production_storage_budgets(self.config)
        )
        self._commands: Queue[_QueuedCommand | None] = Queue(maxsize=COMMAND_QUEUE_MAX)
        self._emergency: Queue[_QueuedCommand | None] = Queue(maxsize=EMERGENCY_QUEUE_MAX)
        self._frames: Queue[tuple[RealFrame, Future[PipelineResult]]] = Queue(maxsize=FRAME_QUEUE_MAX)
        self._owner_calls: Queue[tuple[object, Future[object]]] = Queue(maxsize=OWNER_CALL_MAX)
        self.frame_gaps = 0
        self.quote_gaps = 0
        self.entry_invalid = False
        self.recovery_required = False
        self.command_unresolved = False
        self._command_lock = threading.Lock()
        self.capture_seq = 0
        self._event_seq = 0
        self.owner_epoch = 0
        self.heartbeat_mono_ns: int | None = None
        self.heartbeat_hold = False
        self.writer_alive = False
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._closed = threading.Event()
        self._last_clock_utc: int | None = None
        self._thread: threading.Thread | None = None
        self._store: SqliteOperationalStore | None = None
        self.runtime: PaperRuntime | None = None
        self.loop: PaperLoop | None = None
        self.commands = CommandQueue(max_pending=COMMAND_QUEUE_MAX)
        self.latency = LatencyMonitor()
        self.snapshot_version = 0
        self.last_snapshot: dict[str, object] | None = None
        self.last_pipeline: PipelineResult | None = None
        self.last_frame: RealFrame | None = None
        self.forecast_count = 0
        self.pricing_count = 0
        self.forecast_published_utc_ns: int | None = None
        self.pricing_published_utc_ns: int | None = None
        self.context_bars = 0
        self.hub_dropped = 0
        self.pipeline_runs = 0
        self.inference_delay_s = 0.0
        self.command_fault: str | None = None
        self.journal_fault: str | None = None
        self.admission_fault: str | None = None
        self._publish_hook = None
        self._lock = threading.Lock()
        self._inflight_commands: dict[str, tuple[str, Future[CommandResult]]] = {}
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="real-infer")
        self._clock_ticks = 0
        self._inference_inflight = False
        self._admit_generation = 0
        self.publication_generation: int | None = None
        self.publication_digest: str | None = None
        self.recorded_traces: list[RealReplayTrace] = []
        self._admitted_effects: OrderedDict[str, dict[str, object]] = OrderedDict()
        self._forecasting = forecasting
        self._pricing = pricing
        self._fence = None
        self._registry = None
        self._worker = None
        self._pricing_worker = None
        self._published = None
        self.source_disconnected = False
        self.model_failed = False

    def start(self, *, timeout_s: float = 10.0) -> None:
        if self._thread is not None:
            return
        self.owner_epoch = time.time_ns()
        self._thread = threading.Thread(target=self._run, name="real-owner", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout_s):
            raise RuntimeError("real owner failed to start")

    def close(self) -> None:
        self._stop.set()
        self.writer_alive = False
        for queue in (self._commands, self._emergency):
            try:
                queue.put_nowait(None)
            except Exception:
                pass
        while True:
            try:
                _frame, future = self._frames.get_nowait()
            except Empty:
                break
            if not future.done():
                future.set_exception(RuntimeError("owner closed"))
        while True:
            try:
                item = self._commands.get_nowait()
            except Empty:
                break
            if item is not None and not item.future.done():
                item.future.set_exception(RuntimeError("owner closed"))
        while True:
            try:
                item = self._emergency.get_nowait()
            except Empty:
                break
            if item is not None and not item.future.done():
                item.future.set_exception(RuntimeError("owner closed"))
        while True:
            try:
                _fn, future = self._owner_calls.get_nowait()
            except Empty:
                break
            if not future.done():
                future.set_exception(RuntimeError("owner closed"))
        if self._thread is not None:
            self._closed.wait(timeout=5)
            self._thread.join(timeout=5)
            if self._thread.is_alive() or not self._closed.is_set():
                raise RuntimeError("owner writer did not terminate")
            self._thread = None
        self._executor.shutdown(wait=True, cancel_futures=True)

    def sample_clock(self) -> ClockSample:
        return ClockSample(
            utc_ns=self._clock.utc_now_ns(),
            mono_ns=self._clock.monotonic_ns(),
            clock_domain_id=self.clock_domain_id,
        )

    def health_for_sample(self, clock: ClockSample, *, entry: bool = False) -> HealthSample:
        loop = self.loop
        reasons: list[str] = []
        ready = True
        if self.source_disconnected:
            ready = False
            reasons.append("market source is disconnected")
        if self.model_failed:
            ready = False
            reasons.append("model failure halted new entries")
        if loop is None or loop.last_book is None or self.last_frame is None:
            ready = False
            reasons.append("admitted real-source frame is unavailable")
        else:
            option, underlying = recompute_books(
                loop.last_book,
                self.last_frame.underlying_book,
                now_ns=clock.utc_ns,
            )
            if not clock_is_ok(
                self.last_frame.request,
                option,
                underlying,
                now_ns=clock.utc_ns,
                clock_domain_id=clock.clock_domain_id,
            ):
                ready = False
                reasons.append("clock health is not valid")
            if not option.observational_fresh or not option.observational_skew_ok:
                ready = False
                reasons.append("option book is stale or invalid")
            if not underlying.observational_fresh:
                ready = False
                reasons.append("underlying book is stale or invalid")
            if loop.last_health is not None and clock.utc_ns - loop.last_health.utc_ns > FRESH_NS:
                ready = False
                reasons.append("paired health sample is stale")
        if entry and (self.entry_invalid or self.recovery_required or self.command_unresolved):
            ready = False
            reasons.append("quote or compute overflow invalidated entry")
        if entry:
            if self.publication_generation is None or self.publication_generation != self._admit_generation:
                ready = False
                reasons.append("model publication is not bound to the current admitted generation")
            if self.last_pipeline is None:
                ready = False
                reasons.append("model health is unknown")
            else:
                if not self.last_pipeline.kronos or not self.last_pipeline.chronos:
                    ready = False
                    reasons.append("model publications are incomplete")
                if self.forecast_published_utc_ns is None or self.pricing_published_utc_ns is None:
                    ready = False
                    reasons.append("model publication time is unknown")
                else:
                    if clock.utc_ns - self.forecast_published_utc_ns > FRESH_NS:
                        ready = False
                        reasons.append("forecast publication is stale")
                    if clock.utc_ns - self.pricing_published_utc_ns > FRESH_NS:
                        ready = False
                        reasons.append("pricing publication is stale")
        return HealthSample(
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            ready=ready,
            reasons=tuple(reasons),
        )

    def current_health(self) -> HealthSample:
        return self.health_for_sample(self.sample_clock())

    def submit_frame(self, frame: RealFrame) -> Future[PipelineResult]:
        require_real_frame(frame)
        future: Future[PipelineResult] = Future()
        try:
            self._frames.put_nowait((frame, future))
        except Full:
            self.frame_gaps += 1
            self.halt_new_entries("frame queue overflow")
            future.set_exception(RuntimeError("frame queue overflow"))
        return future

    def enqueue_frame(self, frame: RealFrame, *, timeout_s: float = 30.0) -> PipelineResult:
        return self.submit_frame(frame).result(timeout=timeout_s)

    def halt_new_entries(self, reason: str) -> None:
        self.entry_invalid = True
        self.command_unresolved = True
        self.recovery_required = True
        try:
            self._journal(
                event_key=f"phase8-real-halt-{self.owner_epoch}-{self._next_event_seq()}",
                kind="phase8_real_halt",
                payload={"reason": reason, "generation": self._admit_generation},
            )
        except Exception:
            pass

    def writer_terminated(self) -> bool:
        return self._closed.is_set() and (self._thread is None or not self._thread.is_alive())

    def submit_command(self, payload: dict[str, object], *, timeout_s: float = COMMAND_TIMEOUT_S) -> CommandResult:
        kind = str(payload.get("kind") or "")
        command_id = str(payload.get("command_id") or "")
        if not command_id:
            raise CommandRejected("command_id is required")
        digest = payload_digest(payload)
        queued: _QueuedCommand | None = None
        with self._command_lock:
            existing = self._inflight_commands.get(command_id)
            if existing is not None:
                prior_digest, future = existing
                if prior_digest != digest:
                    raise CommandRejected("command_id reused with a conflicting payload")
            else:
                queued = _QueuedCommand(payload=dict(payload), future=Future(), emergency=kind == "emergency_stop")
                future = queued.future
                self._inflight_commands[command_id] = (digest, future)
        if queued is not None:
            try:
                if queued.emergency:
                    if self._emergency.full():
                        raise CommandRejected("emergency command queue is full")
                    self._emergency.put_nowait(queued)
                else:
                    if self._commands.full():
                        raise CommandRejected("command queue is full")
                    self._commands.put_nowait(queued)
            except (Full, CommandRejected):
                with self._command_lock:
                    current = self._inflight_commands.get(command_id)
                    if current is not None and current[1] is queued.future:
                        self._inflight_commands.pop(command_id, None)
                raise
        try:
            return future.result(timeout=timeout_s)
        except TimeoutError as exc:
            raise CommandRejected(
                "command timed out; retry the same command_id with the identical payload"
            ) from exc
        finally:
            if future.done():
                with self._command_lock:
                    current = self._inflight_commands.get(command_id)
                    if current is not None and current[1] is future:
                        self._inflight_commands.pop(command_id, None)

    def copy_snapshot(self) -> dict[str, object] | None:
        with self._lock:
            if self.last_snapshot is None:
                return None
            return json.loads(json.dumps(self.last_snapshot))

    def set_publish_hook(self, hook) -> None:
        self._publish_hook = hook

    def resource_stats(self) -> dict[str, object]:
        usage = resource.getrusage(resource.RUSAGE_SELF)
        sqlite_bytes = self.sqlite_path.stat().st_size if self.sqlite_path.exists() else 0
        loop = self.loop
        return {
            "rss_max": usage.ru_maxrss,
            "sqlite_bytes": sqlite_bytes,
            "journal_appends": 0 if loop is None else loop.runtime.journal.append_count,
            "command_queue": self._commands.qsize(),
            "emergency_queue": self._emergency.qsize(),
            "frame_queue": self._frames.qsize(),
            "frame_gaps": self.frame_gaps,
            "quote_gaps": self.quote_gaps,
            "entry_invalid": self.entry_invalid,
            "recovery_required": self.recovery_required,
            "command_unresolved": self.command_unresolved,
            "admit_generation": self._admit_generation,
            "publication_generation": self.publication_generation,
            "writer_alive": self.writer_alive and self._thread is not None and self._thread.is_alive(),
            "owner_epoch": self.owner_epoch,
            "heartbeat_mono_ns": self.heartbeat_mono_ns,
            "hub_dropped": self.hub_dropped,
            "pipeline_runs": self.pipeline_runs,
            "forecast_publications": self.forecast_count,
            "pricing_publications": self.pricing_count,
            "context_bars": self.context_bars,
            "free_space_reserve_bytes": self.storage_budgets.free_space_reserve_bytes,
            "clock_ticks": self._clock_ticks,
            "inference_inflight": self._inference_inflight,
            "source_disconnected": self.source_disconnected,
        }

    def _run(self) -> None:
        self.writer_alive = True
        try:
            self._run_loop()
        finally:
            self.writer_alive = False
            if self.loop is not None:
                self.loop.runtime.close()
            if self._store is not None:
                self._store.close()
                self._store = None
            self._closed.set()

    def _run_loop(self) -> None:
        self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        store = SqliteOperationalStore(
            self.sqlite_path,
            fence=make_fence(self.sqlite_path.with_suffix(".catalog.json")),
            budgets=self.storage_budgets,
        )
        store.open()
        self._store = store
        runtime = PaperRuntime(
            store,
            fees=self.fees,
            paper_submission_enabled=self.paper_submission_enabled,
            live_trading_enabled=False,
            committed_runtime=True,
        )
        runtime.recover()
        loop = PaperLoop(runtime, fees=self.fees, config=self.config, shadow=self.shadow)
        self.runtime = runtime
        self.loop = loop
        loop.latency = self.latency
        clock = self.sample_clock()
        loop.last_clock = clock
        loop.last_health = HealthSample(
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            ready=False,
            reasons=("awaiting admitted real-source frame",),
        )
        self.commands.restore(store)
        self._restore_recovery()
        forecasting = self._forecasting if self._forecasting is not None else real_forecasting(self.config.forecasting)
        pricing = self._pricing if self._pricing is not None else real_pricing(self.config.pricing)
        kronos = chronos = None
        if self._load_models:
            kronos, chronos = load_fixture_models(forecasting, models_root=self._models_root)
        fence, registry, worker, pricing_worker, published = make_workers(
            forecasting=forecasting,
            pricing=pricing,
            clock=self._clock,
            kronos=kronos,
            chronos=chronos,
        )
        self._forecasting = forecasting
        self._pricing = pricing
        self._fence = fence
        self._registry = registry
        self._worker = worker
        self._pricing_worker = pricing_worker
        self._published = published
        self._publish_snapshot(heartbeat=True)
        self._ready.set()
        last_clock_mono = time.monotonic()
        last_heartbeat_mono = time.monotonic_ns()
        while not self._stop.is_set():
            try:
                self._drain_emergency()
                now = time.monotonic()
                if now - last_clock_mono >= CLOCK_INTERVAL_S:
                    self._tick_clock()
                    last_clock_mono = now
                self._drain_owner_calls()
                self._drain_commands(limit=4)
                self._drain_frames(limit=1)
                now_mono = time.monotonic_ns()
                if not self.heartbeat_hold and now_mono - last_heartbeat_mono >= HEARTBEAT_INTERVAL_NS:
                    self._publish_snapshot(heartbeat=True)
                    last_heartbeat_mono = now_mono
            except Exception:
                self.halt_new_entries("owner loop fault")
                self._continue_risk_after_fault()
            time.sleep(0.01 if self._replay else CLOCK_INTERVAL_S)

    def _restore_recovery(self) -> None:
        store = self._store
        if store is None:
            return
        events = store.list_events()
        if events:
            self.recovery_required = True
            self.entry_invalid = True
            self.command_unresolved = True
        max_generation = 0
        max_seq = 0
        for event in events:
            body = json.loads(str(event["payload_json"]))
            if not isinstance(body, dict):
                continue
            if "generation" in body:
                max_generation = max(max_generation, int(body.get("generation") or 0))
            if "event_seq" in body:
                max_seq = max(max_seq, int(body.get("event_seq") or 0))
        self._admit_generation = max_generation
        self._event_seq = max_seq

    def _drain_owner_calls(self) -> None:
        while True:
            try:
                fn, future = self._owner_calls.get_nowait()
            except Empty:
                return
            try:
                future.set_result(fn())
            except Exception as exc:
                future.set_exception(exc)

    def _drain_emergency(self) -> None:
        while True:
            try:
                item = self._emergency.get_nowait()
            except Empty:
                return
            if item is None:
                self._stop.set()
                continue
            self._apply_command(item)

    def _drain_commands(self, *, limit: int) -> None:
        processed = 0
        while processed < limit:
            try:
                item = self._commands.get_nowait()
            except Empty:
                return
            if item is None:
                self._stop.set()
                return
            self._apply_command(item)
            processed += 1

    def _apply_command(self, item: _QueuedCommand) -> None:
        try:
            result = self.commands.apply_on_owner(self, item.payload)
            item.future.set_result(result)
        except CommandFault as exc:
            command_id = str(item.payload.get("command_id") or "")
            if self.load_command_prebind(command_id) is not None or self.load_command_effect(command_id) is not None:
                self.halt_new_entries("command fault after durable mutation evidence")
                self._continue_risk_after_fault()
            item.future.set_exception(exc)
        except Exception as exc:
            command_id = str(item.payload.get("command_id") or "")
            if self.load_command_prebind(command_id) is not None or self.load_command_effect(command_id) is not None:
                self.halt_new_entries("command exception after durable mutation evidence")
                self._continue_risk_after_fault()
            item.future.set_exception(exc)
        try:
            self._publish_snapshot(heartbeat=False)
        except Exception:
            pass

    def _pump_while_waiting(self) -> None:
        self._drain_emergency()
        self._tick_clock()
        self._drain_commands(limit=2)

    def _drain_frames(self, *, limit: int) -> None:
        processed = 0
        while processed < limit:
            try:
                frame, future = self._frames.get_nowait()
            except Empty:
                return
            try:
                result = self._process_frame(frame)
                if not future.done():
                    future.set_result(result)
            except Exception as exc:
                self.halt_new_entries("admission or submit fault")
                self._continue_risk_after_fault()
                if not future.done():
                    future.set_exception(exc)
            processed += 1

    def frame_digest(self, frame: RealFrame) -> str:
        payload = {
            "request": frame.request.model_dump(mode="json"),
            "contract": frame.contract.model_dump(mode="json"),
            "option_book": frame.option_book.model_dump(mode="json"),
            "underlying_book": frame.underlying_book.model_dump(mode="json"),
            "observed_iv": None if frame.observed_iv is None else format(frame.observed_iv, "f"),
            "synthetic": False,
            "source_kind": frame.source_kind,
            "fee_version": self.fees.version,
            "policy_id": "research_paper_v1",
        }
        return frame_content_digest(payload)

    def _process_frame(self, frame: RealFrame) -> PipelineResult:
        loop = self._require_loop()
        started = time.monotonic_ns()
        require_real_frame(frame)
        if self._replay:
            replay = self._clock
            assert isinstance(replay, ReplayClock)
            if frame.request.cutoff_ns > replay.utc_now_ns():
                replay.advance_to(frame.request.cutoff_ns)
        clock = self.sample_clock()
        now_ns = max(clock.utc_ns, frame.request.cutoff_ns)
        now_mono_ns = clock.mono_ns
        generation = self._admit_generation + 1
        admitted = RealFrame(
            request=frame.request.model_copy(update={"mono_ns": now_mono_ns, "health_epoch": generation}),
            contract=frame.contract,
            option_book=frame.option_book,
            underlying_book=frame.underlying_book,
            observed_iv=frame.observed_iv,
            source_kind=frame.source_kind,
            synthetic=False,
        )
        digest = self.frame_digest(admitted)
        self._admit_generation = generation
        self.publication_generation = None
        self.publication_digest = None
        self.last_frame = admitted
        option, underlying = recompute_books(admitted.option_book, admitted.underlying_book, now_ns=now_ns)
        loop.last_book = option
        self._persist_clock_intent(clock, source="frame")
        market_health = self.health_for_sample(clock)
        self._apply_owner_clock(
            LoopTick(
                clock=clock,
                health=market_health,
                book=option,
                synthetic=False,
                underlying_book=underlying,
            ),
            source="quote",
        )
        self.context_bars = len(admitted.request.candles)
        self._inference_inflight = True
        compute_future = self._executor.submit(self._compute_off_owner, admitted, now_ns, now_mono_ns)
        while not compute_future.done() and not self._stop.is_set():
            self._pump_while_waiting()
            time.sleep(0.005)
        computed = compute_future.result()
        self._inference_inflight = False
        self._drain_emergency()
        self._tick_clock()
        self._drain_commands(limit=2)
        current = self.sample_clock()
        score_now = max(current.utc_ns, admitted.request.cutoff_ns)
        score_mono = current.mono_ns
        result = score_real_pipeline(
            computed,
            forecasting=self._forecasting,
            pricing=self._pricing,
            registry=self._registry,
            published=self._published,
            fence=self._fence,
            clock=self._clock,
            fees=self.fees,
            cash=loop.runtime.ledger.cash,
            settled_cash=loop.runtime.ledger.settled_cash,
            daily_loss=loop.runtime.ledger.daily_loss,
            open_positions=loop.runtime.positions.open_quantity(),
            now_ns=score_now,
            now_mono_ns=score_mono,
        )
        if computed.abstain_reasons and result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE:
            result = PipelineResult(
                forecasts=result.forecasts,
                pricing_batch=result.pricing_batch,
                decision=ResearchDecision(
                    kind="ABSTAIN",
                    reasons=computed.abstain_reasons,
                    clock_domain_id=result.decision.clock_domain_id,
                ),
                contract=result.contract,
                kronos=result.kronos,
                chronos=result.chronos,
                stages_ns=result.stages_ns,
                forecast_published_utc_ns=result.forecast_published_utc_ns,
                pricing_published_utc_ns=result.pricing_published_utc_ns,
            )
        if self.entry_invalid or self.recovery_required or self.command_unresolved or self.source_disconnected:
            result = PipelineResult(
                forecasts=result.forecasts,
                pricing_batch=result.pricing_batch,
                decision=ResearchDecision(
                    kind="ABSTAIN",
                    reasons=("effective entry veto; computed candidate is not admissible",),
                    clock_domain_id=result.decision.clock_domain_id,
                    policy_id=result.decision.policy_id,
                    fill_model=result.decision.fill_model,
                ),
                contract=result.contract,
                kronos=result.kronos,
                chronos=result.chronos,
                stages_ns=result.stages_ns,
                forecast_published_utc_ns=result.forecast_published_utc_ns,
                pricing_published_utc_ns=result.pricing_published_utc_ns,
            )
            self.publication_generation = None
            self.publication_digest = None
        else:
            self.forecast_count = len(result.forecasts)
            self.pricing_count = 0 if result.pricing_batch is None else 1
            self.forecast_published_utc_ns = result.forecast_published_utc_ns
            self.pricing_published_utc_ns = result.pricing_published_utc_ns
            self.publication_generation = generation
            self.publication_digest = digest
        self.last_pipeline = result
        self._bind_forecast_reversal(result, clock=current)
        admit_clock = self.sample_clock()
        entry_health = self.health_for_sample(admit_clock, entry=True)
        loop._observe(
            admit_clock,
            self.health_for_sample(admit_clock),
            option,
            synthetic=False,
            contract=result.contract,
            gates=None,
            underlying_book=underlying,
        )
        loop.last_contract = result.contract
        loop.last_decision = result.decision
        loop.evaluate(
            tick=LoopTick(clock=admit_clock, health=entry_health, book=option, contract=result.contract, synthetic=False),
            decision=result.decision,
        )
        outcome = self._auto_submit(
            LoopTick(
                clock=admit_clock,
                health=entry_health,
                book=option,
                contract=result.contract,
                synthetic=False,
                underlying_book=underlying,
                order_id=f"entry-{admit_clock.utc_ns}-{generation}",
            ),
            result.decision,
        )
        effect = {
            "decision_kind": result.decision.kind.value,
            "reasons": list(result.decision.reasons),
            "submitted": outcome["submitted"],
            "order_id": outcome["order_id"],
            "approved": outcome["approved"],
            "order_state": outcome["order_state"],
            "digest": digest,
            "generation": generation,
        }
        self._journal(
            event_key=f"phase8-real-admit-{self.owner_epoch}-{generation}",
            kind="phase8_real_admit",
            payload={"digest": digest, "generation": generation},
        )
        if self.admission_fault == "after_admit":
            self.admission_fault = None
            raise RuntimeError("fault after durable admission before acknowledgement")
        self._journal(
            event_key=f"phase8-real-effect-{self.owner_epoch}-{generation}",
            kind="phase8_real_effect",
            payload=effect,
        )
        self._admitted_effects[digest] = effect
        ledger = loop.runtime.ledger
        self.recorded_traces.append(
            RealReplayTrace(
                frame_digest=digest,
                decision_kind=result.decision.kind.value,
                decision_reasons=tuple(result.decision.reasons),
                submitted=bool(outcome["submitted"]),
                order_id=None if outcome["order_id"] is None else str(outcome["order_id"]),
                approved=bool(outcome["approved"]),
                order_state=None if outcome["order_state"] is None else str(outcome["order_state"]),
                cash=format(ledger.cash, "f"),
                settled_cash=format(ledger.settled_cash, "f"),
                reserved=format(ledger.reserved, "f"),
                fee_version=self.fees.version,
            )
        )
        self._tick_clock()
        self.pipeline_runs += 1
        self.latency.record("pipeline_total", start_ns=started, end_ns=time.monotonic_ns())
        self._publish_snapshot(heartbeat=False)
        return result

    def _compute_off_owner(self, frame: RealFrame, now_ns: int, now_mono_ns: int) -> RealPipelineCompute:
        if self.inference_delay_s > 0:
            deadline = time.monotonic() + self.inference_delay_s
            while time.monotonic() < deadline and not self._stop.is_set():
                time.sleep(0.01)
        return compute_real_forecast_pricing(
            frame,
            forecasting=self._forecasting,
            pricing=self._pricing,
            worker=self._worker,
            registry=self._registry,
            pricing_worker=self._pricing_worker,
            fence=self._fence,
            clock=self._clock,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            clock_domain_id=self.clock_domain_id,
        )

    def _auto_submit(self, tick: LoopTick, decision: ResearchDecision) -> dict[str, object]:
        loop = self._require_loop()
        skipped = {
            "submitted": False,
            "order_id": tick.order_id,
            "approved": False,
            "reasons": [],
            "order_state": None,
        }
        if self._stop.is_set():
            skipped["reasons"] = ["owner is stopping"]
            return skipped
        if decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE:
            skipped["reasons"] = list(decision.reasons) or ["decision is not a paper candidate"]
            return skipped
        if self.entry_invalid or self.recovery_required or self.command_unresolved:
            skipped["reasons"] = ["entry is halted pending recovery"]
            return skipped
        if self.publication_generation != self._admit_generation:
            skipped["reasons"] = ["publication is not bound to the current admitted generation"]
            return skipped
        if not loop.runtime.started:
            skipped["reasons"] = ["trading is not started"]
            return skipped
        if not tick.health.ready:
            skipped["reasons"] = list(tick.health.reasons) or ["entry health is not ready"]
            return skipped
        submitted = loop.submit_candidate(tick, decision, order_id=tick.order_id or f"entry-{tick.clock.utc_ns}")
        decision_or_risk = submitted[0]
        order = submitted[1]
        return {
            "submitted": True,
            "order_id": tick.order_id,
            "approved": bool(getattr(decision_or_risk, "approved", False)),
            "reasons": list(getattr(decision_or_risk, "reasons", ()) or ()),
            "order_state": None if order is None else order.machine.state.value,
        }

    def _bind_forecast_reversal(self, result: PipelineResult, *, clock: ClockSample) -> None:
        loop = self._require_loop()
        runtime = loop.runtime
        if runtime.positions.open_quantity() <= 0:
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        if (
            result.pricing_batch is None
            or not result.forecasts
            or result.forecast_published_utc_ns is None
            or result.forecast_published_utc_ns > clock.utc_ns
        ):
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        still_clears = result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE
        runtime.forecast_exit_evidence = "evaluated_later_complete_batch"
        if forecast_exit_reasons(still_clears=still_clears):
            for instrument_id, position in list(runtime.positions.positions.items()):
                if position.quantity <= 0:
                    continue
                runtime.manage_exits(
                    instrument_id=instrument_id,
                    book=loop.last_book,
                    clock=clock,
                    emergency=False,
                    risk_breached=False,
                )

    def _persist_clock_intent(self, clock: ClockSample, *, source: str) -> int:
        seq = self._next_event_seq()
        self._journal(
            event_key=f"phase8-real-clock-{self.owner_epoch}-{seq}",
            kind="phase8_real_clock",
            payload={
                "utc_ns": clock.utc_ns,
                "mono_ns": clock.mono_ns,
                "clock_domain_id": clock.clock_domain_id,
                "source": source,
                "event_seq": seq,
            },
        )
        return seq

    def _apply_owner_clock(self, tick: LoopTick, *, source: str) -> None:
        loop = self._require_loop()
        try:
            event_seq = self._persist_clock_intent(tick.clock, source=source)
        except Exception:
            self.halt_new_entries("clock intent persist failed")
            veto = HealthSample(
                utc_ns=tick.clock.utc_ns,
                mono_ns=tick.clock.mono_ns,
                clock_domain_id=tick.clock.clock_domain_id,
                ready=False,
                reasons=("clock intent is not durable",),
            )
            loop.on_clock(
                LoopTick(
                    clock=tick.clock,
                    health=veto,
                    book=tick.book,
                    synthetic=False,
                    underlying_book=tick.underlying_book,
                )
            )
            return
        loop.on_clock(tick, event_seq=event_seq)
        try:
            self._journal(
                event_key=f"phase8-real-clock-ack-{self.owner_epoch}-{event_seq}",
                kind="phase8_real_clock_ack",
                payload={"event_seq": event_seq, "source": source},
            )
        except Exception:
            self.halt_new_entries("clock acknowledgement persist failed")
            self._continue_risk_after_fault()

    def _tick_clock(self) -> None:
        loop = self.loop
        if loop is None:
            return
        clock = self.sample_clock()
        if self._last_clock_utc == clock.utc_ns and self._replay:
            return
        self._last_clock_utc = clock.utc_ns
        self._clock_ticks += 1
        if self.last_frame is not None and loop.last_book is not None:
            option, underlying = recompute_books(loop.last_book, self.last_frame.underlying_book, now_ns=clock.utc_ns)
            loop.last_book = option
            health = self.health_for_sample(clock, entry=True)
            underlying_book = underlying
        else:
            health = HealthSample(
                utc_ns=clock.utc_ns,
                mono_ns=clock.mono_ns,
                clock_domain_id=clock.clock_domain_id,
                ready=False,
                reasons=("admitted real-source frame is unavailable",),
            )
            underlying_book = None
        self._apply_owner_clock(
            LoopTick(
                clock=clock,
                health=health,
                book=loop.last_book,
                synthetic=False,
                underlying_book=underlying_book,
            ),
            source="tick",
        )

    def _continue_risk_after_fault(self) -> None:
        loop = self.loop
        if loop is None:
            self.recovery_required = True
            return
        clock = self.sample_clock()
        health = HealthSample(
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            ready=False,
            reasons=("fault continuation vetoes BUY fills",),
        )
        self._apply_owner_clock(
            LoopTick(
                clock=clock,
                health=health,
                book=loop.last_book,
                synthetic=False,
                underlying_book=None if self.last_frame is None else self.last_frame.underlying_book,
            ),
            source="fault",
        )

    def replay_recorded(self) -> tuple[RealReplayTrace, ...]:
        if not self.recorded_traces:
            raise ValueError("real replay requires recorded admission traces")
        for digest, effect in self._admitted_effects.items():
            replay_requires_complete_chain(
                frame=self.last_frame if self.last_frame is not None else gated_placeholder(),
                result=self.last_pipeline if self.last_pipeline is not None else _empty_result(),
                effect=effect,
            )
            _ = digest
        return tuple(self.recorded_traces)

    def compare_replay(self, other: "RealRuntimeOwner") -> None:
        if len(self.recorded_traces) != len(other.recorded_traces):
            raise ValueError("replay trace length mismatch")
        for source, dest in zip(self.recorded_traces, other.recorded_traces, strict=True):
            compare_real_replay(source, dest)

    def _publish_snapshot(self, *, heartbeat: bool) -> None:
        from optionsbeta.dashboard.snapshot import build_snapshot

        loop = self.loop
        if loop is None:
            return
        started = time.monotonic_ns()
        self.snapshot_version += 1
        clock = self.sample_clock()
        if loop.last_clock is not None:
            loop.health.observe(
                clock=clock,
                health=self.health_for_sample(clock),
                book=loop.last_book,
                synthetic=False,
                contract=loop.last_contract,
                gates=None,
                underlying_book=None if self.last_frame is None else self.last_frame.underlying_book,
                stats=loop.health_coverage,
            )
        payload = build_snapshot(
            loop,
            config=self.config,
            dashboard_connected=True,
            websocket_connected=True,
            owner=self,
            snapshot_version=self.snapshot_version,
            heartbeat=heartbeat,
            current_health=self.health_for_sample(clock),
        )
        payload["snapshot_version"] = self.snapshot_version
        payload["heartbeat"] = heartbeat
        payload["heartbeat_utc_ns"] = clock.utc_ns
        heartbeat_mono = time.monotonic_ns()
        payload["heartbeat_mono_ns"] = heartbeat_mono
        payload["owner_epoch"] = self.owner_epoch
        payload["snapshot_age_ns"] = 0
        self.heartbeat_mono_ns = heartbeat_mono
        payload["resources"] = self.resource_stats()
        payload["latency"] = self.latency.snapshot()
        payload["source_kind"] = None if self.last_frame is None else self.last_frame.source_kind
        with self._lock:
            self.last_snapshot = payload
        self.latency.record("snapshot", start_ns=started, end_ns=time.monotonic_ns())
        if self._stop.is_set():
            return
        if self._publish_hook is not None:
            try:
                self._publish_hook(payload)
            except Exception:
                self.hub_dropped += 1

    def _require_loop(self) -> PaperLoop:
        if self.loop is None:
            raise RuntimeError("real owner is not started")
        return self.loop

    def _journal(self, *, event_key: str, kind: str, payload: dict[str, object]) -> None:
        store = self._store
        if store is None:
            return
        if self.journal_fault == kind:
            self.journal_fault = None
            raise OSError(f"injected journal write failure for {kind}")
        payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
        if len(payload_json) > 4096:
            raise ValueError("operational payload too large")
        token = register_operational_seal(
            store._fence,
            operational_journal_material(
                kind=kind,
                payload_json=payload_json,
                provenance=Provenance.TRUSTED_SYNTHETIC,
            ),
        )
        store.durable_append(
            event_key=event_key,
            kind=kind,
            payload_json=payload_json,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )

    def _next_event_seq(self) -> int:
        self._event_seq += 1
        return self._event_seq

    def load_command_intent(self, command_id: str) -> dict[str, object] | None:
        return self._load_json(f"phase8-cmd-intent-{command_id}")

    def persist_command_intent(self, command_id: str, digest: str, payload: dict[str, object]) -> None:
        store = self._store
        if store is not None and store.get_event(f"phase8-cmd-intent-{command_id}") is not None:
            return
        self._journal(
            event_key=f"phase8-cmd-intent-{command_id}",
            kind="phase8_command_intent",
            payload={"command_id": command_id, "digest": digest, "kind": payload.get("kind"), "payload": payload},
        )

    def persist_command_plan(self, command_id: str, digest: str, clock: ClockSample, kind: str) -> None:
        existing = self.load_command_plan(command_id)
        if existing is not None:
            if str(existing.get("digest") or "") != digest:
                raise CommandRejected("command_id reused with a conflicting payload")
            return
        self._journal(
            event_key=f"phase8-cmd-plan-{command_id}",
            kind="phase8_command_plan",
            payload={
                "command_id": command_id,
                "digest": digest,
                "kind": kind,
                "utc_ns": clock.utc_ns,
                "mono_ns": clock.mono_ns,
                "clock_domain_id": clock.clock_domain_id,
            },
        )

    def persist_command_attempt(self, command_id: str, digest: str, clock: ClockSample, kind: str) -> None:
        seq = self._next_event_seq()
        self._journal(
            event_key=f"phase8-cmd-attempt-{command_id}-{seq}",
            kind="phase8_command_attempt",
            payload={
                "command_id": command_id,
                "digest": digest,
                "kind": kind,
                "utc_ns": clock.utc_ns,
                "mono_ns": clock.mono_ns,
                "event_seq": seq,
            },
        )

    def persist_command_prebind(
        self,
        command_id: str,
        digest: str,
        kind: str,
        clock: ClockSample,
        intended: dict[str, object],
    ) -> None:
        existing = self.load_command_prebind(command_id)
        if existing is not None:
            if str(existing.get("digest") or "") != digest:
                raise CommandRejected("command_id reused with a conflicting payload")
            return
        self._journal(
            event_key=f"phase8-cmd-prebind-{command_id}",
            kind="phase8_command_prebind",
            payload={
                "command_id": command_id,
                "digest": digest,
                "kind": kind,
                "utc_ns": clock.utc_ns,
                "mono_ns": clock.mono_ns,
                "intended": intended,
            },
        )

    def load_command_prebind(self, command_id: str) -> dict[str, object] | None:
        return self._load_json(f"phase8-cmd-prebind-{command_id}")

    def command_recovery_ambiguous(self, kind: str, payload: dict[str, object]) -> bool:
        command_id = str(payload.get("command_id") or "")
        if self.load_command_effect(command_id) is not None:
            return False
        return self.load_command_prebind(command_id) is not None

    def persist_command_effect(
        self,
        command_id: str,
        digest: str,
        *,
        kind: str,
        effect_key: str,
        applied: dict[str, object] | None,
    ) -> None:
        existing = self.load_command_effect(command_id)
        if existing is not None:
            if str(existing.get("digest") or "") != digest:
                raise CommandRejected("command_id reused with a conflicting payload")
            return
        self._journal(
            event_key=f"phase8-cmd-effect-{command_id}",
            kind="phase8_command_effect",
            payload={
                "command_id": command_id,
                "digest": digest,
                "kind": kind,
                "effect_key": effect_key,
                "applied": applied,
            },
        )

    def load_command_result(self, command_id: str) -> tuple[str, CommandResult] | None:
        body = self._load_json(f"phase8-cmd-{command_id}")
        if body is None:
            return None
        payload = body.get("payload")
        result_body = body.get("result")
        if not isinstance(payload, dict) or not isinstance(result_body, dict):
            return None
        result = CommandResult(
            command_id=command_id,
            status=str(result_body.get("status") or "rejected"),
            detail=str(result_body.get("detail") or ""),
            applied=result_body.get("applied") if isinstance(result_body.get("applied"), dict) else None,
        )
        return (str(body.get("digest") or payload_digest(payload)), result)

    def load_command_plan(self, command_id: str) -> dict[str, object] | None:
        return self._load_json(f"phase8-cmd-plan-{command_id}")

    def load_command_effect(self, command_id: str) -> dict[str, object] | None:
        return self._load_json(f"phase8-cmd-effect-{command_id}")

    def persist_command(self, result: CommandResult, payload: dict[str, object]) -> None:
        self._journal(
            event_key=f"phase8-cmd-{result.command_id}",
            kind="phase8_command",
            payload={
                "command_id": result.command_id,
                "digest": payload_digest(payload),
                "kind": payload.get("kind"),
                "payload": payload,
                "result": result.dump(),
            },
        )

    def reconcile_command(self, kind: str, payload: dict[str, object]) -> CommandResult | None:
        store = self._store
        if store is None:
            return None
        command_id = str(payload.get("command_id") or "")
        digest = payload_digest(payload)
        effect = self.load_command_effect(command_id)
        if effect is None:
            return None
        if str(effect.get("digest") or "") != digest:
            raise CommandRejected("command_id reused with a conflicting payload")
        if str(effect.get("kind") or "") != kind:
            return None
        effect_key = str(effect.get("effect_key") or "")
        event = store.get_event(effect_key)
        if event is None or str(event.get("status")) != "committed":
            return None
        applied = effect.get("applied") if isinstance(effect.get("applied"), dict) else None
        return CommandResult(command_id, "applied", "reconciled durable command effect", applied)

    def _load_json(self, event_key: str) -> dict[str, object] | None:
        store = self._store
        if store is None:
            return None
        event = store.get_event(event_key)
        if event is None:
            return None
        body = json.loads(str(event["payload_json"]))
        return body if isinstance(body, dict) else None


def gated_placeholder() -> RealFrame:
    from optionsbeta.execution.real_source import gated_real_frame

    return gated_real_frame()


def _empty_result() -> PipelineResult:
    return PipelineResult(
        forecasts=(),
        pricing_batch=None,
        decision=ResearchDecision(kind="ABSTAIN", reasons=("replay placeholder",), clock_domain_id="real-operator"),
        contract=_research_contract(gated_placeholder().contract, cutoff_ns=gated_placeholder().request.cutoff_ns),
        kronos=False,
        chronos=False,
        stages_ns={},
    )


_ = (Decimal, deque, APPLIED_QUOTE_MAX)
