"""Single-thread fixture owner: forecast, price, score, OMS, commands, snapshots."""

from __future__ import annotations

import json
import os
import resource
import threading
import time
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
    FIXTURE_CLOCK_DOMAIN,
    FixtureFrame,
    PipelineCompute,
    PipelineResult,
    clock_is_ok,
    compute_forecast_pricing,
    default_fixture_frame,
    fixture_forecasting,
    fixture_pricing,
    load_fixture_models,
    make_workers,
    recompute_books,
    require_synthetic_frame,
    score_computed_pipeline,
)
from optionsbeta.execution.paper_loop import LoopTick, PaperLoop
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.monitoring.latency_monitor import LatencyMonitor
from optionsbeta.risk.types import ClockSample, HealthSample, SupervisorState
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.operational_seal import (
    operational_journal_material,
    register_operational_seal,
)
from optionsbeta.storage.rights import Provenance
from optionsbeta.storage.sqlite_store import SqliteOperationalStore
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import DecisionKind, ResearchDecision

CLOCK_INTERVAL_S = 0.05
HEARTBEAT_INTERVAL_NS = 250_000_000
FRESH_NS = 2_000_000_000
COMMAND_QUEUE_MAX = 32
EMERGENCY_QUEUE_MAX = 8
FRAME_QUEUE_MAX = 8


@dataclass(slots=True)
class _QueuedCommand:
    payload: dict[str, object]
    future: Future[CommandResult]
    emergency: bool


def production_storage_budgets(config: AppConfig) -> StorageBudgets:
    budgets = config.storage.budgets
    return StorageBudgets(
        analytics_queue_max_items=budgets.analytics_queue_max_items,
        analytics_queue_max_bytes=budgets.analytics_queue_max_bytes,
        staging_max_bytes=budgets.staging_max_bytes,
        sqlite_max_bytes=budgets.sqlite_max_bytes,
        duckdb_spill_max_bytes=budgets.duckdb_spill_max_bytes,
        free_space_reserve_bytes=budgets.free_space_reserve_bytes,
        shutdown_drain_timeout_ms=budgets.shutdown_drain_timeout_ms,
        batch_max_rows=budgets.batch_max_rows,
        batch_max_bytes=budgets.batch_max_bytes,
    )


class FixtureRuntimeOwner:
    """Timestamped event owner. HTTP/WS never mutate engine state directly."""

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
        clock_domain_id: str = FIXTURE_CLOCK_DOMAIN,
        storage_budgets: StorageBudgets | None = None,
        fixture_mode: bool = True,
    ) -> None:
        self.sqlite_path = Path(sqlite_path)
        self.fees = fees
        self.config = config if config is not None else load_config("config/system.yaml")
        self.paper_submission_enabled = paper_submission_enabled
        self.shadow = shadow
        self.clock_domain_id = clock_domain_id
        self.fixture_mode = fixture_mode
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
        self._frames: Queue[tuple[FixtureFrame, Future[PipelineResult]]] = Queue(maxsize=FRAME_QUEUE_MAX)
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._closed = threading.Event()
        self._replay_jobs: Queue[tuple[int, Future[None]]] = Queue()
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
        self.last_frame: FixtureFrame | None = None
        self.forecast_count = 0
        self.pricing_count = 0
        self.forecast_published_utc_ns: int | None = None
        self.pricing_published_utc_ns: int | None = None
        self.context_bars = 0
        self.hub_dropped = 0
        self.pipeline_runs = 0
        self.inference_delay_s = 0.0
        self.command_fault: str | None = None
        self._publish_hook = None
        self._lock = threading.Lock()
        self._inflight_commands: dict[str, Future[CommandResult]] = {}
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="fixture-infer")
        self._clock_ticks = 0
        self._inference_inflight = False
        self.admit_refs: list[str] = []

    def start(self, *, timeout_s: float = 10.0) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="fixture-owner", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout_s):
            raise RuntimeError("fixture owner failed to start")

    def close(self) -> None:
        self._stop.set()
        for queue in (self._commands, self._emergency):
            try:
                queue.put_nowait(None)
            except Exception:
                pass
        if self._thread is not None:
            self._closed.wait(timeout=5)
            self._thread.join(timeout=5)
            self._thread = None
        self._executor.shutdown(wait=False, cancel_futures=True)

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
        if loop is None or loop.last_book is None or self.last_frame is None:
            ready = False
            reasons.append("admitted fixture frame is unavailable")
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
        if entry:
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

    def enqueue_frame(self, frame: FixtureFrame, *, timeout_s: float = 30.0) -> PipelineResult:
        require_synthetic_frame(frame)
        future: Future[PipelineResult] = Future()
        self._frames.put((frame, future), timeout=timeout_s)
        return future.result(timeout=timeout_s)

    def ingest_default_frame(self, **changes: object) -> PipelineResult:
        frame = default_fixture_frame(**changes)  # type: ignore[arg-type]
        return self.enqueue_frame(frame)

    def submit_command(self, payload: dict[str, object], *, timeout_s: float = COMMAND_TIMEOUT_S) -> CommandResult:
        kind = str(payload.get("kind") or "")
        command_id = str(payload.get("command_id") or "")
        if not command_id:
            raise CommandRejected("command_id is required")
        existing = self._inflight_commands.get(command_id)
        if existing is not None:
            try:
                return existing.result(timeout=timeout_s)
            except TimeoutError as exc:
                raise CommandRejected(
                    "command timed out; retry the same command_id with the identical payload"
                ) from exc
        queued = _QueuedCommand(payload=dict(payload), future=Future(), emergency=kind == "emergency_stop")
        if queued.emergency:
            if self._emergency.full():
                raise CommandRejected("emergency command queue is full")
            try:
                self._emergency.put(queued, timeout=timeout_s)
            except Full as exc:
                raise CommandRejected("emergency command queue is full") from exc
        else:
            if self._commands.full():
                raise CommandRejected("command queue is full")
            try:
                self._commands.put(queued, timeout=timeout_s)
            except Full as exc:
                raise CommandRejected("command queue is full") from exc
        self._inflight_commands[command_id] = queued.future
        try:
            return queued.future.result(timeout=timeout_s)
        except TimeoutError as exc:
            raise CommandRejected(
                "command timed out; retry the same command_id with the identical payload"
            ) from exc
        finally:
            if queued.future.done():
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
            "hub_dropped": self.hub_dropped,
            "pipeline_runs": self.pipeline_runs,
            "forecast_publications": self.forecast_count,
            "pricing_publications": self.pricing_count,
            "context_bars": self.context_bars,
            "free_space_reserve_bytes": self.storage_budgets.free_space_reserve_bytes,
            "clock_ticks": self._clock_ticks,
            "inference_inflight": self._inference_inflight,
        }

    def _run(self) -> None:
        try:
            self._run_loop()
        finally:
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
            reasons=("awaiting admitted fixture frame",),
        )
        self.commands.restore(store)
        forecasting = fixture_forecasting(self.config.forecasting)
        pricing = fixture_pricing()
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
        last_heartbeat = self.sample_clock().utc_ns
        while not self._stop.is_set():
            self._drain_emergency()
            now = time.monotonic()
            self._drain_replay()
            if now - last_clock_mono >= CLOCK_INTERVAL_S:
                self._tick_clock()
                last_clock_mono = now
            self._drain_commands(limit=4)
            self._drain_frames(limit=1)
            stamp = self.sample_clock().utc_ns
            if self._replay:
                if stamp > last_heartbeat:
                    self._publish_snapshot(heartbeat=True)
                    last_heartbeat = stamp
            elif stamp - last_heartbeat >= HEARTBEAT_INTERVAL_NS:
                self._publish_snapshot(heartbeat=True)
                last_heartbeat = stamp
            time.sleep(0.01 if self._replay else CLOCK_INTERVAL_S)

    def _drain_replay(self) -> None:
        while True:
            try:
                utc_ns, future = self._replay_jobs.get_nowait()
            except Empty:
                return
            try:
                replay = self._clock
                assert isinstance(replay, ReplayClock)
                replay.advance_to(utc_ns)
                self._tick_clock()
                self._publish_snapshot(heartbeat=True)
                future.set_result(None)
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
        except Exception as exc:
            item.future.set_exception(exc)
        try:
            self._publish_snapshot(heartbeat=False)
        except Exception:
            pass

    def _pump_while_waiting(self) -> None:
        self._drain_emergency()
        self._drain_replay()
        self._tick_clock()
        self._drain_commands(limit=2)

    def _apply_queued_quotes(self) -> None:
        pending: list[tuple[FixtureFrame, Future[PipelineResult]]] = []
        while True:
            try:
                frame, future = self._frames.get_nowait()
            except Empty:
                break
            self._apply_quote(frame)
            pending.append((frame, future))
        for item in pending:
            self._frames.put(item)

    def _apply_quote(self, frame: FixtureFrame) -> None:
        loop = self.loop
        if loop is None:
            return
        require_synthetic_frame(frame)
        if self._replay:
            replay = self._clock
            assert isinstance(replay, ReplayClock)
            if frame.request.cutoff_ns > replay.utc_now_ns():
                replay.advance_to(frame.request.cutoff_ns)
        clock = self.sample_clock()
        option, underlying = recompute_books(frame.option_book, frame.underlying_book, now_ns=clock.utc_ns)
        self.last_frame = FixtureFrame(
            request=frame.request,
            contract=frame.contract,
            option_book=option,
            underlying_book=underlying,
            observed_iv=frame.observed_iv,
            synthetic=True,
        )
        loop.last_book = option
        health = self.health_for_sample(clock, entry=True)
        loop.on_clock(LoopTick(clock=clock, health=health, book=option, synthetic=True, underlying_book=underlying))
        self._tick_clock()

    def _drain_frames(self, *, limit: int) -> None:
        processed = 0
        while processed < limit:
            try:
                frame, future = self._frames.get_nowait()
            except Empty:
                return
            try:
                result = self._process_frame(frame)
                future.set_result(result)
            except Exception as exc:
                future.set_exception(exc)
            processed += 1

    def _process_frame(self, frame: FixtureFrame) -> PipelineResult:
        loop = self._require_loop()
        started = time.monotonic_ns()
        require_synthetic_frame(frame)
        if self._replay:
            replay = self._clock
            assert isinstance(replay, ReplayClock)
            if frame.request.cutoff_ns > replay.utc_now_ns():
                replay.advance_to(frame.request.cutoff_ns)
        clock = self.sample_clock()
        now_ns = max(clock.utc_ns, frame.request.cutoff_ns)
        now_mono_ns = clock.mono_ns
        admitted = FixtureFrame(
            request=frame.request.model_copy(update={"mono_ns": now_mono_ns}),
            contract=frame.contract,
            option_book=frame.option_book,
            underlying_book=frame.underlying_book,
            observed_iv=frame.observed_iv,
            synthetic=True,
        )
        self.context_bars = len(admitted.request.candles)
        pipeline_start = self._clock.monotonic_ns()
        self._inference_inflight = True
        compute_future = self._executor.submit(
            self._compute_off_owner,
            admitted,
            now_ns,
            now_mono_ns,
        )
        while not compute_future.done() and not self._stop.is_set():
            self._pump_while_waiting()
            self._apply_queued_quotes()
            time.sleep(0.005)
        computed = compute_future.result()
        self._inference_inflight = False
        current = self.sample_clock()
        score_now = max(current.utc_ns, admitted.request.cutoff_ns)
        score_mono = current.mono_ns
        result = score_computed_pipeline(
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
        option, underlying = recompute_books(
            computed.frame.option_book,
            computed.frame.underlying_book,
            now_ns=score_now,
        )
        score_clock = ClockSample(
            utc_ns=score_now,
            mono_ns=score_mono,
            clock_domain_id=current.clock_domain_id,
        )
        for stage, (begin, end) in result.stages_ns.items():
            self.latency.record(stage, start_ns=begin, end_ns=end)
        self.forecast_count = len(result.forecasts)
        self.pricing_count = 0 if result.pricing_batch is None else 1
        self.forecast_published_utc_ns = result.forecast_published_utc_ns
        self.pricing_published_utc_ns = result.pricing_published_utc_ns
        self.last_pipeline = result
        self.last_frame = FixtureFrame(
            request=frame.request,
            contract=frame.contract,
            option_book=option,
            underlying_book=underlying,
            observed_iv=frame.observed_iv,
            synthetic=True,
        )
        market_health = self.health_for_sample(score_clock)
        entry_health = self.health_for_sample(score_clock, entry=True)
        loop._observe(
            score_clock,
            market_health,
            option,
            synthetic=True,
            contract=result.contract,
            gates=None,
            underlying_book=underlying,
        )
        loop.last_contract = result.contract
        loop.last_decision = result.decision
        loop.evaluate(
            tick=LoopTick(
                clock=score_clock,
                health=entry_health,
                book=option,
                contract=result.contract,
                synthetic=True,
            ),
            decision=result.decision,
        )
        tick = LoopTick(
            clock=score_clock,
            health=entry_health,
            book=option,
            contract=result.contract,
            synthetic=True,
            underlying_book=underlying,
            order_id=f"entry-{score_clock.utc_ns}",
        )
        stale = any("stale" in reason or "freshness" in reason for reason in result.decision.reasons)
        if not stale:
            self._auto_submit(tick, result.decision)
        self._persist_admit(frame, result, score_clock)
        self._tick_clock()
        self.pipeline_runs += 1
        self.latency.record("pipeline_total", start_ns=started, end_ns=time.monotonic_ns())
        self.latency.record("ingest", start_ns=pipeline_start, end_ns=self._clock.monotonic_ns())
        self._publish_snapshot(heartbeat=False)
        return result

    def _compute_off_owner(self, frame: FixtureFrame, now_ns: int, now_mono_ns: int) -> PipelineCompute:
        if self.inference_delay_s > 0:
            deadline = time.monotonic() + self.inference_delay_s
            while time.monotonic() < deadline and not self._stop.is_set():
                time.sleep(0.01)
        return compute_forecast_pricing(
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

    def _auto_submit(self, tick: LoopTick, decision: ResearchDecision) -> None:
        loop = self._require_loop()
        if decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE:
            return
        if not loop.runtime.started:
            return
        if not tick.health.ready:
            return
        order_id = tick.order_id or f"entry-{tick.clock.utc_ns}"
        loop.submit_candidate(tick, decision, order_id=order_id)

    def _health_for_books(self, clock: ClockSample, option, underlying) -> HealthSample:
        return self.health_for_sample(clock)

    def _tick_clock(self) -> None:
        loop = self.loop
        if loop is None:
            return
        clock = self.sample_clock()
        if self._last_clock_utc == clock.utc_ns and self._replay:
            return
        self._last_clock_utc = clock.utc_ns
        self._clock_ticks += 1
        book = loop.last_book
        if self.last_frame is not None and book is not None:
            option, underlying = recompute_books(book, self.last_frame.underlying_book, now_ns=clock.utc_ns)
            loop.last_book = option
            health = self.health_for_sample(clock, entry=True)
        else:
            health = HealthSample(
                utc_ns=clock.utc_ns,
                mono_ns=clock.mono_ns,
                clock_domain_id=clock.clock_domain_id,
                ready=False,
                reasons=("admitted fixture frame is unavailable",),
            )
        loop.on_clock(LoopTick(clock=clock, health=health, book=loop.last_book, synthetic=True))

    def advance_replay(self, utc_ns: int) -> None:
        if not self._replay:
            raise RuntimeError("replay advance is only valid for ReplayClock owners")
        future: Future[None] = Future()
        self._replay_jobs.put((utc_ns, future))
        future.result(timeout=5)

    def _publish_snapshot(self, *, heartbeat: bool) -> None:
        from optionsbeta.dashboard.snapshot import build_snapshot

        loop = self.loop
        if loop is None:
            return
        started = time.monotonic_ns()
        self.snapshot_version += 1
        clock = self.sample_clock()
        forecast_age = (
            None
            if self.forecast_published_utc_ns is None
            else max(0, clock.utc_ns - self.forecast_published_utc_ns)
        )
        pricing_age = (
            None
            if self.pricing_published_utc_ns is None
            else max(0, clock.utc_ns - self.pricing_published_utc_ns)
        )
        loop.health_coverage = {
            **self.resource_stats(),
            "context_last_ns": None if self.last_frame is None else self.last_frame.request.cutoff_ns,
            "observed_iv": None if self.last_frame is None else format(self.last_frame.observed_iv, "f"),
            "observed_iv_ns": None if self.last_frame is None else self.last_frame.request.cutoff_ns,
            "forecast_publications": self.forecast_count,
            "pricing_publications": self.pricing_count,
            "forecast_publications_utc_ns": self.forecast_published_utc_ns,
            "pricing_publications_utc_ns": self.pricing_published_utc_ns,
            "forecast_publications_age_ns": forecast_age,
            "pricing_publications_age_ns": pricing_age,
        }
        current = self.health_for_sample(clock)
        if loop.last_clock is not None:
            loop.health.observe(
                clock=clock,
                health=current,
                book=loop.last_book,
                synthetic=True,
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
            current_health=current,
        )
        payload["snapshot_version"] = self.snapshot_version
        payload["heartbeat"] = heartbeat
        payload["heartbeat_utc_ns"] = clock.utc_ns
        payload["snapshot_age_ns"] = 0
        payload["resources"] = self.resource_stats()
        payload["latency"] = self.latency.snapshot()
        payload["admission"] = {
            "clock_utc_ns": clock.utc_ns,
            "market_health_ready": current.ready,
            "entry_health_ready": self.health_for_sample(clock, entry=True).ready,
            "forecast_published_utc_ns": self.forecast_published_utc_ns,
            "pricing_published_utc_ns": self.pricing_published_utc_ns,
            "forecast_publications_age_ns": forecast_age,
            "pricing_publications_age_ns": pricing_age,
        }
        with self._lock:
            self.last_snapshot = payload
        self.latency.record("snapshot", start_ns=started, end_ns=time.monotonic_ns())
        if self._publish_hook is not None:
            self._publish_hook(payload)

    def _require_loop(self) -> PaperLoop:
        if self.loop is None:
            raise RuntimeError("fixture owner is not started")
        return self.loop

    def _journal(self, *, event_key: str, kind: str, payload: dict[str, object]) -> None:
        store = self._store
        if store is None:
            return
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

    def persist_command_intent(self, command_id: str, digest: str, payload: dict[str, object]) -> None:
        self._journal(
            event_key=f"phase8-cmd-intent-{command_id}",
            kind="phase8_command_intent",
            payload={
                "command_id": command_id,
                "digest": digest,
                "kind": payload.get("kind"),
                "payload": payload,
            },
        )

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
        loop = self.loop
        if loop is None:
            return None
        command_id = str(payload.get("command_id") or "")
        runtime = loop.runtime
        if kind == "trading_start" and runtime.started:
            return CommandResult(
                command_id,
                "applied",
                "trading start reconciled from durable control event",
                {"supervisor": runtime.supervisor.state.value, "started": True},
            )
        if kind == "emergency_stop" and runtime.emergency_latched:
            return CommandResult(
                command_id,
                "applied",
                "emergency stop reconciled from durable control event",
                {"supervisor": runtime.supervisor.state.value},
            )
        if kind == "graceful_stop" and runtime.graceful_latched:
            return CommandResult(
                command_id,
                "applied",
                "graceful stop reconciled from durable control event",
                {"supervisor": runtime.supervisor.state.value},
            )
        if kind == "session_config":
            expected = payload.get("expected_config_version")
            if expected is not None and runtime.config.version == int(expected) + 1:
                return CommandResult(
                    command_id,
                    "applied",
                    "session config reconciled from durable config event",
                    {
                        "version": runtime.config.version,
                        "allocated_capital": format(runtime.config.allocated_capital, "f"),
                    },
                )
        return None

    def _persist_admit(self, frame: FixtureFrame, result: PipelineResult, clock: ClockSample) -> None:
        event_key = f"phase8-admit-{frame.request.request_id}-{clock.utc_ns}"
        self.admit_refs.append(event_key)
        self._journal(
            event_key=event_key,
            kind="phase8_admit",
            payload={
                "request_id": frame.request.request_id,
                "digest": frame.request.input_digest(),
                "cutoff_ns": frame.request.cutoff_ns,
                "option_available_ns": frame.option_book.available_ns,
                "underlying_available_ns": frame.underlying_book.available_ns,
                "decision_kind": result.decision.kind.value,
                "instrument_id": result.decision.instrument_id,
                "quantity": result.decision.quantity,
                "utc_ns": clock.utc_ns,
            },
        )


_ = (SupervisorState, Decimal, CommandFault)
