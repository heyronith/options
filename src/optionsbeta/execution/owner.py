"""Single-thread fixture owner: forecast, price, score, OMS, commands, snapshots."""

from __future__ import annotations

import json
import os
import resource
import threading
import time
from concurrent.futures import Future
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from queue import Empty, Queue

from optionsbeta.config import AppConfig, load_config
from optionsbeta.core.clock import Clock, ReplayClock, SystemClock
from optionsbeta.dashboard.commands import CommandQueue, CommandRejected, CommandResult
from optionsbeta.execution.fixture_pipeline import (
    FIXTURE_CLOCK_DOMAIN,
    FixtureFrame,
    PipelineResult,
    default_fixture_frame,
    fixture_forecasting,
    fixture_pricing,
    load_fixture_models,
    make_workers,
    recompute_books,
    require_synthetic_frame,
    run_production_pipeline,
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

COMMAND_TIMEOUT_S = 8.0
CLOCK_INTERVAL_S = 0.05
HEARTBEAT_INTERVAL_NS = 250_000_000
FRESH_NS = 2_000_000_000


@dataclass(slots=True)
class _QueuedCommand:
    payload: dict[str, object]
    future: Future[CommandResult]
    emergency: bool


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
    ) -> None:
        self.sqlite_path = Path(sqlite_path)
        self.fees = fees
        self.config = config if config is not None else load_config("config/system.yaml")
        self.paper_submission_enabled = paper_submission_enabled
        self.shadow = shadow
        self.clock_domain_id = clock_domain_id
        self._clock = clock if clock is not None else SystemClock()
        self._replay = isinstance(self._clock, ReplayClock)
        self._load_models = (
            os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1" if load_models is None else load_models
        )
        self._models_root = models_root if models_root is not None else Path(self.config.forecasting.models_root)
        if not self._models_root.is_absolute():
            self._models_root = Path(__file__).resolve().parents[3] / self._models_root
        self._commands: Queue[_QueuedCommand | None] = Queue(maxsize=32)
        self._frames: Queue[tuple[FixtureFrame, Future[PipelineResult]]] = Queue(maxsize=8)
        self._stop = threading.Event()
        self._started = threading.Event()
        self._ready = threading.Event()
        self._closed = threading.Event()
        self._replay_jobs: Queue[tuple[int, Future[None]]] = Queue()
        self._last_clock_utc: int | None = None
        self._thread: threading.Thread | None = None
        self._store: SqliteOperationalStore | None = None
        self.runtime: PaperRuntime | None = None
        self.loop: PaperLoop | None = None
        self.commands = CommandQueue(max_pending=32)
        self.latency = LatencyMonitor()
        self.snapshot_version = 0
        self.last_snapshot: dict[str, object] | None = None
        self.last_pipeline: PipelineResult | None = None
        self.last_frame: FixtureFrame | None = None
        self.forecast_count = 0
        self.pricing_count = 0
        self.context_bars = 0
        self.hub_dropped = 0
        self.pipeline_runs = 0
        self._publish_hook = None
        self._lock = threading.Lock()

    def start(self, *, timeout_s: float = 10.0) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="fixture-owner", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout_s):
            raise RuntimeError("fixture owner failed to start")

    def close(self) -> None:
        self._stop.set()
        try:
            self._commands.put_nowait(None)
        except Exception:
            pass
        if self._thread is not None:
            self._closed.wait(timeout=5)
            self._thread.join(timeout=5)
            self._thread = None

    def sample_clock(self) -> ClockSample:
        return ClockSample(
            utc_ns=self._clock.utc_now_ns(),
            mono_ns=self._clock.monotonic_ns(),
            clock_domain_id=self.clock_domain_id,
        )

    def current_health(self) -> HealthSample:
        clock = self.sample_clock()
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
            if not option.observational_fresh or not option.observational_skew_ok:
                ready = False
                reasons.append("option book is stale or invalid")
            if not underlying.observational_fresh:
                ready = False
                reasons.append("underlying book is stale or invalid")
            if loop.last_health is not None and clock.utc_ns - loop.last_health.utc_ns > FRESH_NS:
                ready = False
                reasons.append("paired health sample is stale")
        return HealthSample(
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            ready=ready,
            reasons=tuple(reasons),
        )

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
        queued = _QueuedCommand(payload=dict(payload), future=Future(), emergency=kind == "emergency_stop")
        if not queued.emergency and self._commands.full():
            raise CommandRejected("command queue is full")
        self._commands.put(queued, timeout=timeout_s)
        return queued.future.result(timeout=timeout_s)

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
            "frame_queue": self._frames.qsize(),
            "hub_dropped": self.hub_dropped,
            "pipeline_runs": self.pipeline_runs,
            "forecast_publications": self.forecast_count,
            "pricing_publications": self.pricing_count,
            "context_bars": self.context_bars,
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
            budgets=StorageBudgets(free_space_reserve_bytes=1),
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
            if stamp - last_heartbeat >= HEARTBEAT_INTERVAL_NS:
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
        pending: list[_QueuedCommand] = []
        while True:
            try:
                item = self._commands.get_nowait()
            except Empty:
                break
            if item is None:
                self._stop.set()
                continue
            if item.emergency:
                self._apply_command(item)
            else:
                pending.append(item)
        for item in pending:
            try:
                self._commands.put_nowait(item)
            except Exception:
                item.future.set_exception(CommandRejected("command queue is full"))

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
            try:
                self._apply_command(item)
            except Exception as exc:
                item.future.set_exception(exc)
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
        clock = ClockSample(utc_ns=now_ns, mono_ns=now_mono_ns, clock_domain_id=clock.clock_domain_id)
        option, underlying = recompute_books(frame.option_book, frame.underlying_book, now_ns=now_ns)
        health = self._health_for_books(clock, option, underlying)
        self.context_bars = len(frame.request.candles)
        pipeline_start = self._clock.monotonic_ns()
        result = run_production_pipeline(
            FixtureFrame(
                request=frame.request.model_copy(update={"mono_ns": now_mono_ns}),
                contract=frame.contract,
                option_book=option,
                underlying_book=underlying,
                observed_iv=frame.observed_iv,
                synthetic=True,
            ),
            forecasting=self._forecasting,
            pricing=self._pricing,
            worker=self._worker,
            registry=self._registry,
            pricing_worker=self._pricing_worker,
            published=self._published,
            fence=self._fence,
            clock=self._clock,
            fees=self.fees,
            cash=loop.runtime.ledger.cash,
            settled_cash=loop.runtime.ledger.settled_cash,
            daily_loss=loop.runtime.ledger.daily_loss,
            open_positions=loop.runtime.positions.open_quantity(),
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
        )
        for stage, (begin, end) in result.stages_ns.items():
            self.latency.record(stage, start_ns=begin, end_ns=end)
        self.forecast_count = len(result.forecasts)
        self.pricing_count = 0 if result.pricing_batch is None else 1
        self.last_pipeline = result
        self.last_frame = FixtureFrame(
            request=frame.request,
            contract=frame.contract,
            option_book=option,
            underlying_book=underlying,
            observed_iv=frame.observed_iv,
            synthetic=True,
        )
        loop._observe(
            ClockSample(utc_ns=now_ns, mono_ns=now_mono_ns, clock_domain_id=clock.clock_domain_id),
            health,
            option,
            synthetic=True,
            contract=result.contract,
            gates=None,
            underlying_book=underlying,
        )
        loop.last_contract = result.contract
        loop.last_decision = result.decision
        loop.evaluate(tick=LoopTick(clock=clock, health=health, book=option, contract=result.contract, synthetic=True), decision=result.decision)
        tick = LoopTick(
            clock=clock,
            health=health,
            book=option,
            contract=result.contract,
            synthetic=True,
            underlying_book=underlying,
            order_id=f"entry-{clock.utc_ns}",
        )
        self._auto_submit(tick, result.decision)
        self._tick_clock()
        self.pipeline_runs += 1
        self.latency.record("pipeline_total", start_ns=started, end_ns=time.monotonic_ns())
        self.latency.record(
            "ingest",
            start_ns=pipeline_start,
            end_ns=self._clock.monotonic_ns(),
        )
        self._publish_snapshot(heartbeat=False)
        return result

    def _auto_submit(self, tick: LoopTick, decision: ResearchDecision) -> None:
        loop = self._require_loop()
        if decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE:
            return
        if not loop.runtime.started:
            return
        order_id = tick.order_id or f"entry-{tick.clock.utc_ns}"
        loop.submit_candidate(tick, decision, order_id=order_id)

    def _health_for_books(self, clock: ClockSample, option, underlying) -> HealthSample:
        ready = (
            option.observational_fresh
            and option.observational_skew_ok
            and underlying.observational_fresh
            and underlying.observational_skew_ok
        )
        reasons = () if ready else ("fixture books are stale, invalid, or skewed",)
        return HealthSample(
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            ready=ready,
            reasons=reasons,
        )

    def _tick_clock(self) -> None:
        loop = self.loop
        if loop is None:
            return
        clock = self.sample_clock()
        if self._last_clock_utc == clock.utc_ns and self._replay:
            return
        self._last_clock_utc = clock.utc_ns
        book = loop.last_book
        if self.last_frame is not None and book is not None:
            option, underlying = recompute_books(book, self.last_frame.underlying_book, now_ns=clock.utc_ns)
            loop.last_book = option
            health = self._health_for_books(clock, option, underlying)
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
        loop.health_coverage = {
            **self.resource_stats(),
            "context_last_ns": None if self.last_frame is None else self.last_frame.request.cutoff_ns,
            "observed_iv": None if self.last_frame is None else format(self.last_frame.observed_iv, "f"),
            "observed_iv_ns": None if self.last_frame is None else self.last_frame.request.cutoff_ns,
            "forecast_publications": self.forecast_count,
            "pricing_publications": self.pricing_count,
            "forecast_publications_utc_ns": clock.utc_ns if self.forecast_count else None,
            "pricing_publications_utc_ns": clock.utc_ns if self.pricing_count else None,
            "forecast_publications_age_ns": 0 if self.forecast_count else None,
            "pricing_publications_age_ns": 0 if self.pricing_count else None,
        }
        if loop.last_clock is not None and loop.last_health is not None:
            loop.health.observe(
                clock=loop.last_clock,
                health=loop.last_health,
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
        )
        payload["snapshot_version"] = self.snapshot_version
        payload["heartbeat"] = heartbeat
        payload["heartbeat_utc_ns"] = clock.utc_ns
        payload["snapshot_age_ns"] = 0
        payload["resources"] = self.resource_stats()
        payload["latency"] = self.latency.snapshot()
        with self._lock:
            self.last_snapshot = payload
        self.latency.record("snapshot", start_ns=started, end_ns=time.monotonic_ns())
        if self._publish_hook is not None:
            self._publish_hook(payload)

    def _require_loop(self) -> PaperLoop:
        if self.loop is None:
            raise RuntimeError("fixture owner is not started")
        return self.loop

    def persist_command(self, result: CommandResult, payload: dict[str, object]) -> None:
        store = self._store
        if store is None:
            return
        body = {
            "command_id": result.command_id,
            "kind": payload.get("kind"),
            "payload": payload,
            "result": result.dump(),
        }
        payload_json = json.dumps(body, sort_keys=True, separators=(",", ":"), default=str)
        kind = "phase8_command"
        token = register_operational_seal(
            store._fence,
            operational_journal_material(
                kind=kind,
                payload_json=payload_json,
                provenance=Provenance.TRUSTED_SYNTHETIC,
            ),
        )
        store.durable_append(
            event_key=f"phase8-cmd-{result.command_id}",
            kind=kind,
            payload_json=payload_json,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )


_ = (SupervisorState, Decimal)
