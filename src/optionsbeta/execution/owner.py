"""Single-thread fixture owner: forecast, price, score, OMS, commands, snapshots."""

from __future__ import annotations

import hashlib
import json
import os
import resource
import tempfile
import threading
import time
from collections import OrderedDict, deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
from queue import Empty, Full, Queue

from optionsbeta.config import AppConfig, load_config
from optionsbeta.core.clock import Clock, ReplayClock, SystemClock
from optionsbeta.core.decision_timing import (
    book_observation_ns,
    input_age_reason,
    paired_budget_exceeded,
    separated_compute,
)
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
from optionsbeta.storage.budgets import StorageBudgets, directory_byte_size, ensure_free_space
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.operational_seal import (
    operational_journal_material,
    register_operational_seal,
)
from optionsbeta.storage.rights import Provenance
from optionsbeta.storage.sqlite_store import SqliteOperationalStore
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import _research_contract
from optionsbeta.strategy.types import DecisionKind, ResearchBook, ResearchDecision

CLOCK_INTERVAL_S = 0.05
HEARTBEAT_INTERVAL_NS = 250_000_000
FRESH_NS = 2_000_000_000
COMMAND_QUEUE_MAX = 32
EMERGENCY_QUEUE_MAX = 8
FRAME_QUEUE_MAX = 8
QUOTE_QUEUE_MAX = 8
BOOK_UPDATE_QUEUE_MAX = 16
OWNER_CALL_MAX = 32
DRAIN_QUOTE_LIMIT = 1
DRAIN_FRAME_LIMIT = 1
APPLIED_QUOTE_MAX = 256
ADMIT_REF_MAX = 256
COMMAND_HISTORY_MAX = 256


@dataclass(slots=True)
class _QueuedCommand:
    payload: dict[str, object]
    future: Future[CommandResult]
    emergency: bool


@dataclass(slots=True)
class _ComputeItem:
    frame: FixtureFrame
    future: Future[PipelineResult]
    generation: int
    frame_ref: str
    digest: str
    admission_mono_ns: int | None = None
    admission_utc_ns: int | None = None
    risk_config: str | None = None
    source_epoch: tuple[object, ...] | None = None


@dataclass(frozen=True, slots=True)
class QuoteAdmission:
    status: str
    digest: str
    generation: int
    frame_ref: str | None
    reason: str


@dataclass(frozen=True, slots=True)
class AppliedQuote:
    digest: str
    generation: int
    frame_ref: str | None
    status: str


def frame_content_digest(payload: dict[str, object]) -> str:
    body = {key: value for key, value in payload.items() if key != "digest"}
    encoded = json.dumps(body, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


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
        hold_publication: bool = False,
        kronos: object | None = None,
        chronos: object | None = None,
    ) -> None:
        if (kronos is None) != (chronos is None):
            raise ValueError("injected forecast engines require both Kronos and Chronos")
        self._injected_kronos = kronos
        self._injected_chronos = chronos
        if kronos is not None and load_models is None:
            load_models = True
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
        self._quotes: Queue[FixtureFrame] = Queue(maxsize=QUOTE_QUEUE_MAX)
        self._book_updates: Queue[tuple[object, ...]] = Queue(maxsize=BOOK_UPDATE_QUEUE_MAX)
        # Latest valid book per instrument (option + paired underlying). Owner thread writes only.
        self.books_by_instrument: dict[str, ResearchBook] = {}
        self._underlying_by_instrument: dict[str, ResearchBook] = {}
        self.book_update_gaps = 0
        self._compute_backlog: deque[_ComputeItem] = deque()
        self._applied_quotes: OrderedDict[tuple[str, str, int, int], AppliedQuote] = OrderedDict()
        self._admit_generation = 0
        self._latest_quote_key: tuple[str, int, int, int] | None = None
        self.frame_gaps = 0
        self.quote_gaps = 0
        self.entry_invalid = False
        self.recovery_required = False
        self.command_unresolved = False
        self._overflow_generation: int | None = None
        self._overflow_persist_pending = False
        self._owner_calls: Queue[tuple[object, Future[object]]] = Queue(maxsize=OWNER_CALL_MAX)
        self.publication_generation: int | None = None
        self.publication_digest: str | None = None
        self.last_applied_quote_digest: str | None = None
        self.last_applied_quote_generation: int | None = None
        self.hold_publication = hold_publication
        self._publication_release = threading.Event()
        self.quote_fault: str | None = None
        self.admission_fault: str | None = None
        self.storage_fault: str | None = None
        self.journal_fault: str | None = None
        self._fault_continuation_active = False
        self._command_lock = threading.Lock()
        self.capture_dir = self.sqlite_path.with_suffix(".frames")
        self.capture_seq = 0
        self._event_seq = 0
        self.owner_epoch = 0
        self.heartbeat_mono_ns: int | None = None
        self.heartbeat_hold = False
        self.writer_alive = False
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
        self._iv_by_instrument: dict[str, tuple[object, int]] = {}
        self._contracts_by_instrument: dict[str, object] = {}
        self.decision_timing: list[dict[str, object]] = []
        self._validated_submission: dict[str, object] | None = None
        self._active_compute_item: _ComputeItem | None = None
        self.command_fault: str | None = None
        self._publish_hook = None
        self._lock = threading.Lock()
        self._inflight_commands: dict[str, tuple[str, Future[CommandResult]]] = {}
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="fixture-infer")
        self._clock_ticks = 0
        self._inference_inflight = False
        self.admit_refs: deque[str] = deque(maxlen=ADMIT_REF_MAX)
        self._pending_frame_futures: dict[str, Future[PipelineResult]] = {}

    def start(self, *, timeout_s: float = 10.0) -> None:
        if self._thread is not None:
            return
        self.owner_epoch = time.time_ns()
        self._thread = threading.Thread(target=self._run, name="fixture-owner", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout_s):
            raise RuntimeError("fixture owner failed to start")

    def close(self) -> None:
        self._stop.set()
        self.writer_alive = False
        self._on_owner_stop()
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
        while self._compute_backlog:
            item = self._compute_backlog.popleft()
            if not item.future.done():
                item.future.set_exception(RuntimeError("owner closed"))
        for future in list(self._pending_frame_futures.values()):
            if not future.done():
                future.set_exception(RuntimeError("owner closed"))
        self._pending_frame_futures.clear()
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
        while True:
            try:
                _utc, future = self._replay_jobs.get_nowait()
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
        focus = self._focus_instrument()
        if focus is not None:
            option_src = self.books_by_instrument.get(focus)
            underlying_src = self._underlying_by_instrument.get(focus)
        else:
            option_src = None if loop is None else loop.last_book
            underlying_src = None if self.last_frame is None else self.last_frame.underlying_book
        if loop is None or self.last_frame is None:
            ready = False
            reasons.append(self._frame_unavailable_reason())
        elif option_src is None or underlying_src is None:
            ready = False
            reasons.append(
                self._frame_unavailable_reason()
                if focus is None
                else "held or pending instrument book is unavailable"
            )
        else:
            option, underlying = recompute_books(option_src, underlying_src, now_ns=clock.utc_ns)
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
                    publication_limit = FRESH_NS
                    if self._separated_compute():
                        from optionsbeta.execution.postcompute import publication_age_limit_ns

                        publication_limit = publication_age_limit_ns(self._forecasting)
                    if clock.utc_ns - self.forecast_published_utc_ns > publication_limit:
                        ready = False
                        reasons.append("forecast publication is stale")
                    if clock.utc_ns - self.pricing_published_utc_ns > publication_limit:
                        ready = False
                        reasons.append("pricing publication is stale")
        extra = self._health_extra_reasons(entry=entry)
        if extra:
            ready = False
            reasons.extend(extra)
        return HealthSample(
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            ready=ready,
            reasons=tuple(reasons),
        )

    def current_health(self) -> HealthSample:
        return self.health_for_sample(self.sample_clock())

    def _focus_instrument(self) -> str | None:
        """Held instrument, else the working order's instrument. None when flat with no orders."""
        loop = self.loop
        if loop is None:
            return None
        runtime = loop.runtime
        for instrument_id, position in list(runtime.positions.positions.items()):
            if position.quantity > 0:
                return instrument_id
        for order in list(runtime.orders.orders.values()):
            if order.machine.working and not order.machine.terminal:
                return order.intent.instrument_id
        return None

    def _safety_instruments(self) -> set[str]:
        loop = self.loop
        if loop is None:
            return set()
        runtime = loop.runtime
        ids = {item for item, position in list(runtime.positions.positions.items()) if position.quantity > 0}
        ids.update(
            order.intent.instrument_id
            for order in list(runtime.orders.orders.values())
            if order.machine.working and not order.machine.terminal
        )
        return ids

    def _current_books(self, clock: ClockSample) -> dict[str, ResearchBook]:
        """Instrument-bound books for held/pending safety, recomputed at ``clock``."""
        books: dict[str, ResearchBook] = {}
        for instrument_id in self._safety_instruments():
            option = self.books_by_instrument.get(instrument_id)
            underlying = self._underlying_by_instrument.get(instrument_id)
            if option is None or underlying is None:
                continue
            books[instrument_id] = recompute_books(option, underlying, now_ns=clock.utc_ns)[0]
        return books

    def _store_book(self, option: ResearchBook, underlying: ResearchBook) -> bool:
        """Owner thread only. Keeps the newest book per instrument; returns True on change."""
        instrument_id = option.instrument_id
        prior = self.books_by_instrument.get(instrument_id)
        if prior is not None:
            if option.available_ns < prior.available_ns:
                return False
            prior_under = self._underlying_by_instrument.get(instrument_id)
            if (
                option.available_ns == prior.available_ns
                and option.liquidity_identity() == prior.liquidity_identity()
                and prior_under is not None
                and underlying.available_ns == prior_under.available_ns
                and underlying.liquidity_identity() == prior_under.liquidity_identity()
            ):
                return False
        self.books_by_instrument[instrument_id] = option
        self._underlying_by_instrument[instrument_id] = underlying
        return True

    def _remember_iv(self, instrument_id: str, iv, *, known: bool, available_ns: int) -> None:
        prior = self._iv_by_instrument.get(instrument_id)
        if prior is not None and prior[1] > available_ns:
            return
        if not known or iv is None:
            if self._separated_compute():
                # A later observation without implied volatility must not reuse
                # an earlier known value.
                self._iv_by_instrument[instrument_id] = (None, available_ns)
            return
        self._iv_by_instrument[instrument_id] = (iv, available_ns)

    def _store_frame_books(self, frame: FixtureFrame) -> None:
        for item in (frame, *getattr(frame, "cycle_candidates", ())):
            self._store_book(item.option_book, item.underlying_book)
            self._remember_iv(
                item.contract.instrument_id,
                item.observed_iv,
                known=True,
                available_ns=item.option_book.available_ns,
            )
            self._contracts_by_instrument[item.contract.instrument_id] = item.contract

    def _separated_compute(self) -> bool:
        return separated_compute(getattr(self, "_forecasting", None)) and separated_compute(
            getattr(self, "_pricing", None)
        )

    def _refresh_separated_observations(self, item: _ComputeItem) -> None:
        """Paper/real owners may recapture current books after compute. Fixture path is unchanged."""
        del item

    def _fresh_observations(self) -> dict[str, object]:
        from optionsbeta.execution.postcompute import FreshObservation

        observations: dict[str, object] = {}
        for instrument_id, option in self.books_by_instrument.items():
            underlying = self._underlying_by_instrument.get(instrument_id)
            contract = self._contracts_by_instrument.get(instrument_id)
            if underlying is None or contract is None:
                continue
            iv_record = self._iv_by_instrument.get(instrument_id)
            observations[instrument_id] = FreshObservation(
                contract=contract,
                option_book=option,
                underlying_book=underlying,
                observed_iv=None if iv_record is None else iv_record[0],
                observed_iv_known=iv_record is not None and iv_record[0] is not None,
            )
        return observations

    def _validate_book_update(self, update: object) -> tuple[ResearchBook, ResearchBook] | None:
        contract = getattr(update, "contract", None)
        option = getattr(update, "option_book", None)
        underlying = getattr(update, "underlying_book", None)
        if contract is None or not isinstance(option, ResearchBook) or not isinstance(underlying, ResearchBook):
            return None
        if option.instrument_id != contract.instrument_id or underlying.instrument_id != contract.underlying:
            return None
        if option.clock_domain_id != underlying.clock_domain_id:
            return None
        return option, underlying

    def observe_books(self, updates: tuple[object, ...]) -> bool:
        """Thread-safe per-instrument book delivery. Never advances admission generation."""
        if not updates:
            return True
        try:
            self._book_updates.put_nowait(tuple(updates))
            return True
        except Full:
            self.book_update_gaps += 1
            return False

    def _drain_book_updates(self, *, limit: int) -> None:
        processed = 0
        changed: set[str] = set()
        while processed < limit:
            try:
                updates = self._book_updates.get_nowait()
            except Empty:
                break
            for update in updates:
                pair = self._validate_book_update(update)
                if pair is not None:
                    self._remember_iv(
                        pair[0].instrument_id,
                        getattr(update, "observed_iv", None),
                        known=bool(getattr(update, "observed_iv_known", False)),
                        available_ns=pair[0].available_ns,
                    )
                    self._contracts_by_instrument[pair[0].instrument_id] = getattr(update, "contract", None)
                if pair is not None and self._store_book(*pair):
                    changed.add(pair[0].instrument_id)
            processed += 1
        if changed & self._safety_instruments():
            self._apply_focus_tick(source="book")

    def _apply_focus_tick(self, *, source: str) -> None:
        loop = self.loop
        focus = self._focus_instrument()
        if loop is None or focus is None:
            return
        clock = self.sample_clock()
        option = self.books_by_instrument.get(focus)
        underlying = self._underlying_by_instrument.get(focus)
        if option is not None and underlying is not None:
            option, underlying = recompute_books(option, underlying, now_ns=clock.utc_ns)
        self._apply_owner_clock(
            LoopTick(
                clock=clock,
                health=self.health_for_sample(clock, entry=True),
                book=option,
                synthetic=self._loop_synthetic(),
                underlying_book=underlying,
            ),
            source=source,
        )
        self._last_clock_utc = clock.utc_ns

    def _require_admitted_frame(self, frame: FixtureFrame) -> FixtureFrame:
        return require_synthetic_frame(frame)

    def _clone_frame(
        self,
        frame: FixtureFrame,
        *,
        option_book,
        underlying_book,
        request=None,
    ) -> FixtureFrame:
        return FixtureFrame(
            request=frame.request if request is None else request,
            contract=frame.contract,
            option_book=option_book,
            underlying_book=underlying_book,
            observed_iv=frame.observed_iv,
            synthetic=True,
        )

    def _loop_synthetic(self) -> bool:
        return True

    def _frame_unavailable_reason(self) -> str:
        return "admitted fixture frame is unavailable"

    def _awaiting_frame_reason(self) -> str:
        return "awaiting admitted fixture frame"

    def _forecasting_config(self):
        return fixture_forecasting(self.config.forecasting)

    def _pricing_config(self):
        return fixture_pricing()

    def _score_pipeline(self, computed, **kwargs):
        if self._separated_compute():
            from optionsbeta.execution.postcompute import score_fixture_postcompute

            return score_fixture_postcompute(computed, fresh=self._fresh_observations(), **kwargs)
        return score_computed_pipeline(computed, **kwargs)

    def _journal_provenance(self) -> Provenance:
        return Provenance.TRUSTED_SYNTHETIC

    def _paper_journal_provenance(self) -> Provenance:
        return Provenance.TRUSTED_SYNTHETIC

    def _persist_market_sidecars(self) -> bool:
        return True

    def _frame_ref_payload(
        self,
        frame: FixtureFrame,
        *,
        seq: int,
        sidecar_digest: str,
        name: str,
        generation: int,
        digest: str,
    ) -> dict[str, object]:
        return {
            "seq": seq,
            "digest": sidecar_digest,
            "content_digest": digest,
            "file": name,
            "request_id": frame.request.request_id,
            "cutoff_ns": frame.request.cutoff_ns,
            "generation": generation,
            "fee_version": self.fees.version,
            "policy_id": "research_paper_v1",
        }

    def _quote_journal_payload(
        self,
        frame: FixtureFrame,
        clock: ClockSample,
        *,
        generation: int,
        digest: str,
        seq: int,
        sidecar_digest: str,
        name: str,
    ) -> dict[str, object]:
        return {
            "request_id": frame.request.request_id,
            "instrument_id": frame.contract.instrument_id,
            "available_ns": frame.option_book.available_ns,
            "bid": format(frame.option_book.bid, "f"),
            "ask": format(frame.option_book.ask, "f"),
            "utc_ns": clock.utc_ns,
            "generation": generation,
            "seq": seq,
            "digest": sidecar_digest,
            "content_digest": digest,
            "file": name,
            "fee_version": self.fees.version,
            "policy_id": "research_paper_v1",
        }

    def _restore_owner_state(self) -> None:
        self._restore_capture_state()
        self._restore_incomplete_commands()

    def _on_owner_ready(self) -> None:
        return None

    def _on_owner_stop(self) -> None:
        return None

    def _health_extra_reasons(self, *, entry: bool) -> tuple[str, ...]:
        _ = entry
        return ()

    def _after_score(self, result: PipelineResult, *, clock: ClockSample, superseded: bool) -> None:
        _ = (result, clock, superseded)
        return None

    def _after_submit(self, result: PipelineResult, outcome: dict[str, object]) -> None:
        _ = (result, outcome)
        return None

    def submit_frame(self, frame: FixtureFrame) -> Future[PipelineResult]:
        self._require_admitted_frame(frame)
        future: Future[PipelineResult] = Future()
        try:
            self._frames.put_nowait((frame, future))
        except Full as exc:
            self._mark_overflow()
            self.frame_gaps += 1
            raise CommandRejected("compute queue is full") from exc
        return future

    def enqueue_frame(self, frame: FixtureFrame, *, timeout_s: float = 30.0) -> PipelineResult:
        return self.submit_frame(frame).result(timeout=timeout_s)

    def admit_quote(self, frame: FixtureFrame) -> bool:
        self._require_admitted_frame(frame)
        try:
            self._quotes.put_nowait(frame)
            return True
        except Full:
            self.quote_gaps += 1
            self._mark_overflow()
            return False

    def release_publication(self) -> None:
        self._publication_release.set()

    def _mark_overflow(self) -> None:
        self.entry_invalid = True
        self._overflow_generation = self._admit_generation
        self._overflow_persist_pending = True

    def call_on_owner(self, fn, *, timeout_s: float = 5.0):
        future: Future[object] = Future()
        try:
            self._owner_calls.put_nowait((fn, future))
        except Full as exc:
            raise RuntimeError("owner call queue is full") from exc
        return future.result(timeout=timeout_s)

    def halt_new_entries(self, reason: str) -> None:
        self.entry_invalid = True
        self.command_unresolved = True
        self.recovery_required = True
        try:
            self._journal(
                event_key=f"phase8-halt-{self._next_event_seq()}",
                kind="phase8_halt",
                payload={"reason": reason, "generation": self._admit_generation},
            )
        except Exception:
            pass

    def writer_terminated(self) -> bool:
        return self._closed.is_set() and (self._thread is None or not self._thread.is_alive())

    def ingest_default_frame(self, **changes: object) -> PipelineResult:
        frame = default_fixture_frame(**changes)  # type: ignore[arg-type]
        return self.enqueue_frame(frame)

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
            "quote_queue": self._quotes.qsize(),
            "compute_backlog": len(self._compute_backlog),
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
            "book_update_gaps": self.book_update_gaps,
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
            journal_provenance=self._paper_journal_provenance(),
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
            reasons=(self._awaiting_frame_reason(),),
        )
        self.commands.restore(store)
        self._restore_owner_state()
        forecasting = self._forecasting_config()
        pricing = self._pricing_config()
        budget = self.config.session.decision_compute_budget_ms
        if budget is not None:
            # Bound inputs can omit the session budget. The session configuration is authoritative.
            forecasting = forecasting.model_copy(update={"decision_compute_budget_ms": budget})
            pricing = pricing.model_copy(update={"decision_compute_budget_ms": budget})
        kronos = chronos = None
        if self._injected_kronos is not None:
            kronos, chronos = self._injected_kronos, self._injected_chronos
        elif self._load_models:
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
        self._on_owner_ready()
        last_clock_mono = time.monotonic()
        last_heartbeat_mono = time.monotonic_ns()
        while not self._stop.is_set():
            try:
                self._drain_emergency()
                now = time.monotonic()
                if now - last_clock_mono >= CLOCK_INTERVAL_S:
                    self._tick_clock()
                    last_clock_mono = now
                self._drain_replay()
                self._drain_owner_calls()
                if self._overflow_persist_pending:
                    self._overflow_persist_pending = False
                    try:
                        self._persist_overflow()
                    except Exception:
                        self.halt_new_entries("overflow persist failed")
                try:
                    self._drain_book_updates(limit=BOOK_UPDATE_QUEUE_MAX)
                    self._drain_quotes(limit=DRAIN_QUOTE_LIMIT)
                    self._drain_producer_frames(limit=DRAIN_FRAME_LIMIT)
                except Exception:
                    self.halt_new_entries("capture or quote drain failed")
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
                try:
                    event_seq = self._persist_clock(utc_ns)
                except Exception as exc:
                    self.halt_new_entries("replay clock persist failed")
                    self._continue_risk_after_fault()
                    raise exc
                self._tick_clock()
                try:
                    self._persist_clock_applied(self.sample_clock(), event_seq=event_seq, source="replay_advance")
                except Exception as exc:
                    self.halt_new_entries("replay clock acknowledgement persist failed")
                    self._continue_risk_after_fault()
                    raise exc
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
        self._drain_replay()
        self._drain_owner_calls()
        try:
            self._drain_book_updates(limit=BOOK_UPDATE_QUEUE_MAX)
            self._drain_quotes(limit=DRAIN_QUOTE_LIMIT)
            self._drain_producer_frames(limit=DRAIN_FRAME_LIMIT)
        except Exception:
            self.halt_new_entries("capture or quote drain failed")
            self._continue_risk_after_fault()
        self._drain_commands(limit=2)

    def _quote_key(self, frame: FixtureFrame) -> tuple[str, int, int, int]:
        request_ns = frame.option_book.request_ns if frame.option_book.request_ns is not None else frame.option_book.receipt_ns
        return (frame.contract.instrument_id, frame.option_book.available_ns, request_ns, frame.request.cutoff_ns)

    @staticmethod
    def _quote_order(key: tuple[str, int, int, int]) -> tuple[int, int, int]:
        # Admission order is temporal across contracts; the identity prefix must not
        # make a lexically later contract look newer.
        return key[1:]

    def _drain_quotes(self, *, limit: int) -> None:
        processed = 0
        while processed < limit:
            try:
                frame = self._quotes.get_nowait()
            except Empty:
                return
            try:
                self._apply_quote_once(frame)
            except Exception:
                self.halt_new_entries("quote apply failed")
                self._continue_risk_after_fault()
            processed += 1

    def _drain_producer_frames(self, *, limit: int) -> None:
        processed = 0
        while processed < limit:
            try:
                frame, future = self._frames.get_nowait()
            except Empty:
                return
            try:
                admission = self._apply_quote_once(frame)
            except Exception as exc:
                self.halt_new_entries("producer frame admission failed")
                if not future.done():
                    future.set_exception(exc)
                processed += 1
                continue
            if admission.status == "rejected":
                if not future.done():
                    try:
                        future.set_result(self._rejected_admission_result(frame, admission.reason))
                    except Exception as exc:
                        future.set_exception(exc)
                processed += 1
                continue
            if admission.status == "identical_duplicate" and admission.generation != self._admit_generation:
                if not future.done():
                    try:
                        future.set_result(
                            self._rejected_admission_result(
                                frame, "identical duplicate is not the current admitted generation"
                            )
                        )
                    except Exception as exc:
                        future.set_exception(exc)
                processed += 1
                continue
            if len(self._compute_backlog) >= FRAME_QUEUE_MAX:
                self.frame_gaps += 1
                self._mark_overflow()
                future.set_exception(CommandRejected("compute backlog overflow"))
                processed += 1
                continue
            try:
                frame_ref = self._persist_frame_capture(
                    frame,
                    generation=admission.generation,
                    digest=admission.digest,
                )
            except Exception as exc:
                self.halt_new_entries("frame capture failed")
                if not future.done():
                    future.set_exception(exc)
                processed += 1
                continue
            admission_clock = self.sample_clock()
            item = _ComputeItem(
                frame=frame,
                future=future,
                generation=admission.generation,
                frame_ref=frame_ref,
                digest=admission.digest,
                admission_mono_ns=admission_clock.mono_ns,
                admission_utc_ns=admission_clock.utc_ns,
                risk_config=self._risk_config_identity(),
                source_epoch=getattr(self, "_submitted_source_epoch", None),
            )
            self._pending_frame_futures[frame_ref] = future
            self._compute_backlog.append(item)
            processed += 1

    def _rejected_admission_result(self, frame: FixtureFrame, reason: str) -> PipelineResult:
        loop = self._require_loop()
        clock = self.sample_clock()
        contract = loop.last_contract
        if contract is None:
            contract = _research_contract(frame.contract, cutoff_ns=frame.request.cutoff_ns)
            loop.last_contract = contract
        return PipelineResult(
            forecasts=(),
            pricing_batch=None,
            decision=ResearchDecision(
                kind="ABSTAIN",
                reasons=(reason,),
                clock_domain_id=clock.clock_domain_id,
            ),
            contract=contract,
            kronos=False,
            chronos=False,
            stages_ns={},
        )

    def _obs_ident(self, frame: FixtureFrame) -> tuple[str, str, int, int]:
        return (
            frame.contract.instrument_id,
            frame.request.request_id,
            frame.option_book.available_ns,
            frame.request.cutoff_ns,
        )

    def frame_digest(self, frame: FixtureFrame) -> str:
        payload = {
            "request": frame.request.model_dump(mode="json"),
            "contract": frame.contract.model_dump(mode="json"),
            "option_book": frame.option_book.model_dump(mode="json"),
            "underlying_book": frame.underlying_book.model_dump(mode="json"),
            "observed_iv": format(frame.observed_iv, "f"),
            "synthetic": True,
            "fee_version": self.fees.version,
            "policy_id": "research_paper_v1",
        }
        return frame_content_digest(payload)

    def _remember_quote(
        self,
        ident: tuple[str, str, int, int],
        digest: str,
        generation: int,
        frame_ref: str | None,
        *,
        status: str,
    ) -> None:
        self._applied_quotes[ident] = AppliedQuote(digest, generation, frame_ref, status)
        self._applied_quotes.move_to_end(ident)
        while len(self._applied_quotes) > APPLIED_QUOTE_MAX:
            self._applied_quotes.popitem(last=False)

    def _apply_quote_once(self, frame: FixtureFrame) -> QuoteAdmission:
        loop = self.loop
        digest = self.frame_digest(frame)
        if loop is None:
            return QuoteAdmission("rejected", digest, self._admit_generation, None, "owner runtime is unavailable")
        self._require_admitted_frame(frame)
        ident = self._obs_ident(frame)
        prior = self._applied_quotes.get(ident)
        if prior is not None:
            if prior.status == "rejected":
                return QuoteAdmission(
                    "rejected",
                    digest,
                    self._admit_generation,
                    None,
                    "previously rejected observation remains rejected",
                )
            if prior.digest == digest:
                return QuoteAdmission(
                    "identical_duplicate",
                    digest,
                    prior.generation,
                    prior.frame_ref,
                    "identical duplicate reuses the admitted frame",
                )
            return QuoteAdmission(
                "rejected",
                digest,
                self._admit_generation,
                None,
                "conflicting payload for the same request, available, and cutoff",
            )
        key = self._quote_key(frame)
        if self._latest_quote_key is not None and self._quote_order(key) < self._quote_order(self._latest_quote_key):
            self._remember_quote(ident, digest, self._admit_generation, None, status="rejected")
            return QuoteAdmission(
                "rejected",
                digest,
                self._admit_generation,
                None,
                "older or out-of-order frame rejected",
            )
        if self._replay:
            replay = self._clock
            assert isinstance(replay, ReplayClock)
            if frame.request.cutoff_ns > replay.utc_now_ns():
                replay.advance_to(frame.request.cutoff_ns)
                event_seq = self._persist_clock(frame.request.cutoff_ns)
                self._persist_clock_applied(
                    self.sample_clock(),
                    event_seq=event_seq,
                    source="replay_advance",
                )
        clock = self.sample_clock()
        option, underlying = recompute_books(frame.option_book, frame.underlying_book, now_ns=clock.utc_ns)
        generation = self._admit_generation + 1
        quote_ref = self._persist_quote(frame, clock, generation=generation, digest=digest)
        if self.quote_fault == "after_persist":
            self.quote_fault = None
            return QuoteAdmission("rejected", digest, self._admit_generation, quote_ref, "quote persist fault before book apply")
        self.last_frame = self._clone_frame(frame, option_book=option, underlying_book=underlying)
        loop.last_book = option
        self._store_frame_books(self.last_frame)
        self._latest_quote_key = key
        self._admit_generation = generation
        self.publication_generation = None
        self.publication_digest = None
        if (
            self.entry_invalid
            and not self.recovery_required
            and not self.command_unresolved
            and (self._overflow_generation is None or self._admit_generation > self._overflow_generation)
        ):
            self.entry_invalid = False
        health = self.health_for_sample(clock, entry=True)
        tick = LoopTick(
            clock=clock,
            health=health,
            book=option,
            synthetic=self._loop_synthetic(),
            underlying_book=underlying,
        )
        source = "same_utc_book" if self._last_clock_utc == clock.utc_ns else "quote"
        self._apply_owner_clock(tick, source=source)
        self._last_clock_utc = clock.utc_ns
        self._persist_quote_applied(frame, clock, generation=generation, digest=digest, frame_ref=quote_ref)
        self.last_applied_quote_digest = digest
        self.last_applied_quote_generation = generation
        self._remember_quote(ident, digest, generation, quote_ref, status="accepted")
        return QuoteAdmission("accepted", digest, generation, quote_ref, "accepted")

    def _entry_veto_health(self, clock: ClockSample, reason: str) -> HealthSample:
        market = self.health_for_sample(clock)
        return HealthSample(
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            ready=False,
            reasons=tuple(market.reasons) + (reason,),
        )

    def _apply_owner_clock(self, tick: LoopTick, *, source: str) -> None:
        loop = self._require_loop()
        event_seq = self._next_event_seq()
        clock_intent = False
        try:
            self._persist_clock_event(tick.clock, event_seq=event_seq, source=source)
            clock_intent = True
        except Exception:
            self.halt_new_entries("clock persist failed")
            if not self._fault_continuation_active:
                self._continue_risk_after_fault()
        health = tick.health
        if (
            not clock_intent
            or self.entry_invalid
            or self.recovery_required
            or self.command_unresolved
            or not health.ready
        ):
            health = self._entry_veto_health(tick.clock, "clock mutation is unproven or entry is halted")
            tick = LoopTick(
                clock=tick.clock,
                health=health,
                book=tick.book,
                contract=tick.contract,
                gates=tick.gates,
                marks=tick.marks,
                synthetic=tick.synthetic,
                underlying_book=tick.underlying_book,
                order_id=tick.order_id,
            )
        loop._observe_tick(tick)
        try:
            loop.runtime.on_clock(
                tick.clock,
                book=tick.book,
                health=health,
                event_seq=event_seq,
                books=self._current_books(tick.clock),
            )
        except Exception:
            self.halt_new_entries("oms clock transition failed")
            self.recovery_required = True
            raise
        if not clock_intent:
            return
        try:
            self._persist_clock_applied(tick.clock, event_seq=event_seq, source=source)
        except Exception:
            self.halt_new_entries("clock acknowledgement persist failed")
            if not self._fault_continuation_active:
                self._continue_risk_after_fault()

    def _drain_frames(self, *, limit: int) -> None:
        processed = 0
        while processed < limit:
            if not self._compute_backlog:
                return
            item = self._compute_backlog.popleft()
            try:
                if item.generation != self._admit_generation or item.digest != self.frame_digest(item.frame):
                    result = self._discard_superseded(item)
                else:
                    result = self._process_frame(item)
                if not item.future.done():
                    item.future.set_result(result)
            except Exception as exc:
                self._halt_unproven_admission(item, exc)
                if not item.future.done():
                    item.future.set_exception(exc)
            self._pending_frame_futures.pop(item.frame_ref, None)
            processed += 1

    def _halt_unproven_admission(self, item: _ComputeItem, exc: BaseException) -> None:
        self.halt_new_entries("admission or execution mutation is unproven")
        clock = self.sample_clock()
        try:
            store = self._store
            admitted = store is not None and store.get_event(
                f"phase8-admit-{item.frame_ref}-{item.frame.request.request_id}-{clock.utc_ns}"
            )
            # Admit keys include the admission clock, which may already have advanced.
            if store is not None and not admitted:
                admitted = any(
                    item_event["kind"] == "phase8_admit"
                    and item.frame_ref in str(item_event["payload_json"])
                    for item_event in store.list_events()
                )
            effect = store is not None and store.get_event(f"phase8-admit-effect-{item.frame_ref}") is not None
            if admitted and not effect:
                self._persist_admit_effect(
                    frame_ref=item.frame_ref,
                    digest=item.digest,
                    generation=item.generation,
                    clock=clock,
                    decision_kind="ABSTAIN",
                    outcome={
                        "submitted": False,
                        "order_id": None,
                        "approved": False,
                        "reasons": [f"admission aborted after unproven mutation: {exc}"],
                        "order_state": "indeterminate",
                    },
                )
        except Exception:
            self.recovery_required = True
        self._continue_risk_after_fault()

    def _discard_superseded(self, item: _ComputeItem) -> PipelineResult:
        loop = self._require_loop()
        clock = self.sample_clock()
        decision = ResearchDecision(
            kind="ABSTAIN",
            reasons=("superseded by a newer admitted generation",),
            clock_domain_id=clock.clock_domain_id,
        )
        contract = loop.last_contract
        if contract is None:
            raise RuntimeError("superseded frame has no admitted contract")
        result = PipelineResult(
            forecasts=(),
            pricing_batch=None,
            decision=decision,
            contract=contract,
            kronos=False,
            chronos=False,
            stages_ns={},
        )
        self._persist_admit(
            item.frame,
            result,
            clock,
            superseded=True,
            generation=item.generation,
            frame_ref=item.frame_ref,
            digest=item.digest,
            computed_kind="ABSTAIN",
        )
        self._persist_admit_effect(
            frame_ref=item.frame_ref,
            digest=item.digest,
            generation=item.generation,
            clock=clock,
            decision_kind=result.decision.kind.value,
            outcome={
                "submitted": False,
                "order_id": None,
                "approved": False,
                "reasons": list(result.decision.reasons),
                "order_state": None,
            },
        )
        return result

    def _process_frame(self, item: _ComputeItem) -> PipelineResult:
        frame = item.frame
        loop = self._require_loop()
        started = time.monotonic_ns()
        self._active_compute_item = item
        self._validated_submission = None
        self._require_admitted_frame(frame)
        if self._replay:
            replay = self._clock
            assert isinstance(replay, ReplayClock)
            if frame.request.cutoff_ns > replay.utc_now_ns():
                replay.advance_to(frame.request.cutoff_ns)
        clock = self.sample_clock()
        if self._separated_compute():
            now_ns = clock.utc_ns
        else:
            now_ns = max(clock.utc_ns, frame.request.cutoff_ns)
        now_mono_ns = clock.mono_ns
        # The freeze/sample mono stays on the request; queue wait counts against request age.
        admitted = self._clone_frame(
            frame,
            option_book=frame.option_book,
            underlying_book=frame.underlying_book,
        )
        self.context_bars = len(admitted.request.candles)
        pipeline_start = self._clock.monotonic_ns()
        generation = item.generation
        self._inference_inflight = True
        compute_future = self._executor.submit(
            self._compute_off_owner,
            admitted,
            now_ns,
            now_mono_ns,
        )
        while not compute_future.done() and not self._stop.is_set():
            self._pump_while_waiting()
            time.sleep(0.005)
        computed = compute_future.result()
        self._inference_inflight = False
        if self.hold_publication:
            while not self._publication_release.wait(0.005) and not self._stop.is_set():
                self._pump_while_waiting()
            self._publication_release.clear()
        self._drain_priority_before_decision()
        self._refresh_separated_observations(item)
        refresh_started = self._clock.monotonic_ns()
        current = self.sample_clock()
        if self._separated_compute():
            score_now = current.utc_ns
        else:
            score_now = max(current.utc_ns, admitted.request.cutoff_ns)
        score_mono = current.mono_ns
        timing_reasons = self._decision_timing_reasons(item, current)
        result = self._score_pipeline(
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
        revalidation_ended = self._clock.monotonic_ns()
        if timing_reasons and self._separated_compute():
            result = PipelineResult(
                forecasts=result.forecasts,
                pricing_batch=result.pricing_batch,
                decision=ResearchDecision(
                    kind="ABSTAIN",
                    reasons=tuple(timing_reasons),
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
                decision_option_book=result.decision_option_book,
                decision_underlying_book=result.decision_underlying_book,
                decision_request=result.decision_request,
                decision_observed_iv=result.decision_observed_iv,
                decision_iv_known=result.decision_iv_known,
                postcompute_contract_results=result.postcompute_contract_results,
            )
        decision_option = (
            result.decision_option_book
            if result.decision_option_book is not None
            else computed.frame.option_book
        )
        decision_underlying = (
            result.decision_underlying_book
            if result.decision_underlying_book is not None
            else computed.frame.underlying_book
        )
        option, underlying = recompute_books(
            decision_option,
            decision_underlying,
            now_ns=score_now,
        )
        score_clock = ClockSample(
            utc_ns=score_now,
            mono_ns=score_mono,
            clock_domain_id=current.clock_domain_id,
        )
        for stage, (begin, end) in result.stages_ns.items():
            self.latency.record(stage, start_ns=begin, end_ns=end)
        computed_kind = result.decision.kind.value
        superseded = (
            self._admit_generation != generation
            or item.digest != self.frame_digest(frame)
            or self._stop.is_set()
        )
        if superseded or self.entry_invalid or self.recovery_required or self.command_unresolved:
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
            self.last_pipeline = result
        else:
            self.forecast_count = len(result.forecasts)
            self.pricing_count = 0 if result.pricing_batch is None else 1
            self.forecast_published_utc_ns = result.forecast_published_utc_ns
            self.pricing_published_utc_ns = result.pricing_published_utc_ns
            self.last_pipeline = result
            self.publication_generation = generation
            self.publication_digest = item.digest
        self._after_score(result, clock=self.sample_clock(), superseded=superseded)
        if not superseded and (
            self.last_frame is None
            or self._quote_order(self._quote_key(self.last_frame))
            <= self._quote_order(
                self._quote_key(self._clone_frame(frame, option_book=option, underlying_book=underlying))
            )
            or (
                result.contract.instrument_id != frame.contract.instrument_id
                and result.decision_option_book is not None
            )
        ):
            # Bind OMS to the scored winner's contract and current executable quote.
            winner_frame = frame
            if (
                result.contract.instrument_id != frame.contract.instrument_id
                and hasattr(frame, "cycle_candidates")
            ):
                for candidate in getattr(frame, "cycle_candidates", ()):
                    if candidate.contract.instrument_id == result.contract.instrument_id:
                        winner_frame = candidate
                        break
            decision_request = result.decision_request
            self.last_frame = self._clone_frame(
                winner_frame,
                option_book=option,
                underlying_book=underlying,
                request=decision_request if decision_request is not None else winner_frame.request,
            )
            loop.last_book = option
        admit_clock = self.sample_clock()
        if self._separated_compute():
            admit_now = admit_clock.utc_ns
        else:
            admit_now = max(admit_clock.utc_ns, admitted.request.cutoff_ns)
        admit_sample = ClockSample(
            utc_ns=admit_now,
            mono_ns=admit_clock.mono_ns,
            clock_domain_id=admit_clock.clock_domain_id,
        )
        current_option = option if self.last_frame is None else self.last_frame.option_book
        current_underlying = underlying if self.last_frame is None else self.last_frame.underlying_book
        market_health = self.health_for_sample(admit_sample)
        entry_health = self.health_for_sample(admit_sample, entry=True)
        loop._observe(
            admit_sample,
            market_health,
            current_option,
            synthetic=self._loop_synthetic(),
            contract=result.contract,
            gates=None,
            underlying_book=current_underlying,
        )
        loop.last_contract = result.contract
        loop.last_decision = result.decision
        loop.evaluate(
            tick=LoopTick(
                clock=admit_sample,
                health=entry_health,
                book=current_option,
                contract=result.contract,
                synthetic=self._loop_synthetic(),
            ),
            decision=result.decision,
        )
        tick = LoopTick(
            clock=admit_sample,
            health=entry_health,
            book=current_option,
            contract=result.contract,
            synthetic=self._loop_synthetic(),
            underlying_book=current_underlying,
            order_id=f"entry-{admit_sample.utc_ns}",
        )
        stale = any("stale" in reason or "freshness" in reason for reason in result.decision.reasons)
        if superseded or self.entry_invalid or self.recovery_required or self.command_unresolved or self._stop.is_set():
            stale = True
        if item.generation != self._admit_generation or item.digest != self.publication_digest:
            stale = True
        self._persist_admit(
            frame,
            result,
            admit_sample,
            superseded=superseded,
            generation=generation,
            frame_ref=item.frame_ref,
            digest=item.digest,
            computed_kind=computed_kind,
        )
        if self.admission_fault == "after_admit":
            self.admission_fault = None
            raise RuntimeError("fault after durable admission before execution")
        outcome = {
            "submitted": False,
            "order_id": None,
            "approved": False,
            "reasons": list(result.decision.reasons),
            "order_state": None,
        }
        if self._separated_compute():
            # The aggregate budget includes publication of every decision, including no-trade.
            publication_clock = self.sample_clock()
            publication_reasons = [
                reason
                for reason in self._decision_timing_reasons(item, publication_clock)
                if "compute" in reason or "computation" in reason or "admission clock" in reason
            ]
            if publication_reasons:
                result = replace(
                    result,
                    decision=ResearchDecision(
                        kind="ABSTAIN",
                        reasons=tuple(publication_reasons),
                        clock_domain_id=result.decision.clock_domain_id,
                        policy_id=result.decision.policy_id,
                        fill_model=result.decision.fill_model,
                    ),
                )
                stale = True
                outcome["reasons"] = publication_reasons
        if not stale and self._separated_compute() and result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE:
            # Capture the authoritative entry screen before the final drain so a
            # blocking recapture cannot stale the submission tick. Drain queued
            # books, sample the final clock, then revalidate. Fresh books after
            # capture force another capture/drain/clock/veto cycle or abstain.
            instrument_id = result.decision.instrument_id or result.contract.instrument_id
            submit_veto: str | None = None
            for _attempt in range(3):
                prepare_veto = self._prepare_final_entry_submission(item, result)
                if prepare_veto is not None:
                    submit_veto = prepare_veto
                    break
                self._drain_book_updates(limit=BOOK_UPDATE_QUEUE_MAX)
                if self._final_entry_capture_stale(item, result):
                    submit_veto = "fresh books arrived after the entry-screen capture"
                    if _attempt < 2:
                        continue
                    break
                submission_clock = self.sample_clock()
                submission_option = self.books_by_instrument.get(instrument_id, tick.book)
                submission_underlying = self._underlying_by_instrument.get(instrument_id, tick.underlying_book)
                if submission_option is not None and submission_underlying is not None:
                    submission_option, submission_underlying = recompute_books(
                        submission_option, submission_underlying, now_ns=submission_clock.utc_ns
                    )
                tick = replace(
                    tick,
                    clock=submission_clock,
                    health=self.health_for_sample(submission_clock, entry=True),
                    book=submission_option,
                    underlying_book=submission_underlying,
                    order_id=f"entry-{submission_clock.utc_ns}",
                )
                submit_veto = self._presubmission_veto(item, result, tick)
                if submit_veto is None:
                    submit_veto = self._final_entry_screen_veto(item, result, tick)
                if submit_veto is not None or self._book_updates.empty():
                    break
                submit_veto = "book updates arrived after the submission tick was built"
            if submit_veto is None and not self._book_updates.empty():
                submit_veto = "book updates arrived after the submission tick was built"
            if submit_veto is not None:
                stale = True
                outcome["reasons"] = [submit_veto]
        if not stale:
            outcome = self._auto_submit(tick, result.decision)
        if self._separated_compute():
            self._record_decision_timing(
                item,
                result,
                refresh_started=refresh_started,
                revalidation_ended=revalidation_ended,
                tick=tick,
            )
        self._active_compute_item = None
        self._after_submit(result, outcome)
        if self.admission_fault == "after_submit":
            self.admission_fault = None
            raise RuntimeError("fault after execution before admission acknowledgement")
        self._persist_admit_effect(
            frame_ref=item.frame_ref,
            digest=item.digest,
            generation=generation,
            clock=admit_sample,
            decision_kind=result.decision.kind.value,
            outcome=outcome,
        )
        self._tick_clock()
        self.pipeline_runs += 1
        self.latency.record("pipeline_total", start_ns=started, end_ns=time.monotonic_ns())
        self.latency.record("ingest", start_ns=pipeline_start, end_ns=self._clock.monotonic_ns())
        self._publish_snapshot(heartbeat=False)
        if self._separated_compute():
            published_clock = self.sample_clock()
            published_reasons = [
                reason
                for reason in self._decision_timing_reasons(item, published_clock)
                if "compute" in reason
                or "computation" in reason
                or "admission clock" in reason
                or "configuration changed" in reason
            ]
            if self.decision_timing:
                admission_mono = item.admission_mono_ns
                if admission_mono is not None:
                    self.decision_timing[-1]["total_decision_age_ms"] = (
                        published_clock.mono_ns - admission_mono
                    ) / 1_000_000
                self.decision_timing[-1]["publication_utc_ns"] = published_clock.utc_ns
                self.decision_timing[-1]["publication_mono_ns"] = published_clock.mono_ns
            if published_reasons:
                # Post-submit reporting latency does not change the decision or
                # the order outcome that submission already recorded.
                if self.decision_timing:
                    self.decision_timing[-1]["post_submit_publication_overrun"] = published_reasons
                self._journal(
                    event_key=f"phase8-publication-budget-{item.frame_ref}",
                    kind="phase8_publication_budget",
                    payload={
                        "frame_ref": item.frame_ref,
                        "digest": item.digest,
                        "generation": generation,
                        "utc_ns": published_clock.utc_ns,
                        "mono_ns": published_clock.mono_ns,
                        "decision_kind": result.decision.kind.value,
                        "submitted": bool(outcome.get("submitted")),
                        "order_id": outcome.get("order_id"),
                        "approved": bool(outcome.get("approved")),
                        "classification": "post_submit_reporting_latency",
                        "reasons": published_reasons,
                    },
                )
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
            input_clock_ns=self._input_clock_ns(),
        )

    def _risk_config_identity(self) -> str | None:
        loop = self.loop
        if loop is None:
            return None
        config = loop.runtime.config
        return json.dumps(config.model_dump(mode="json"), sort_keys=True, default=str)

    def _decision_timing_reasons(self, item: _ComputeItem, clock: ClockSample) -> list[str]:
        if not self._separated_compute():
            return []
        reasons: list[str] = []
        if item.risk_config is not None and self._risk_config_identity() != item.risk_config:
            reasons.append("risk or session configuration changed during the decision")
        admission_mono = item.admission_mono_ns
        admission_utc = item.admission_utc_ns
        if admission_mono is None or admission_utc is None:
            return ["decision admission clock is unavailable"]
        budget = paired_budget_exceeded(
            admission_mono_ns=admission_mono,
            admission_utc_ns=admission_utc,
            now_mono_ns=clock.mono_ns,
            now_utc_ns=clock.utc_ns,
        )
        if budget is not None:
            reasons.append(budget)
        capture_ns = max(admission_utc, item.frame.request.cutoff_ns)
        for frame in (item.frame, *getattr(item.frame, "cycle_candidates", ())):
            for book in (frame.option_book, frame.underlying_book):
                reason = input_age_reason(book, capture_ns=capture_ns)
                if reason is not None:
                    reasons.append(f"{frame.contract.instrument_id}: {reason}")
            request_age = admission_mono - frame.request.mono_ns
            if request_age < 0:
                reasons.append(f"{frame.contract.instrument_id}: request timestamp is after decision admission")
            if frame.request.cutoff_ns > admission_utc + 150_000_000:
                reasons.append(f"{frame.contract.instrument_id}: immutable decision cutoff is after admission beyond clock uncertainty")
        return list(dict.fromkeys(reasons))

    def _prepare_final_entry_submission(self, item: _ComputeItem, result: PipelineResult) -> str | None:
        """Hook for a genuine source to capture the current entry screen before the final tick."""
        return None

    def _final_entry_capture_stale(self, item: _ComputeItem, result: PipelineResult) -> bool:
        """True when books drained after capture require another capture before the tick."""
        return False

    def _final_entry_screen_veto(self, item: _ComputeItem, result: PipelineResult, tick: LoopTick) -> str | None:
        """Hook for a genuine source to regrade the prepared entry screen against the final tick."""
        return None

    def _presubmission_veto(self, item: _ComputeItem, result: PipelineResult, tick: LoopTick) -> str | None:
        """Revalidate immediately before simulated submission on the owner loop.

        Queued book updates are drained by the caller before the submission tick
        is built. This check does not drain again, so it validates the clock and
        books carried by the tick that submission receives.
        """
        clock = tick.clock
        timing = self._decision_timing_reasons(item, clock)
        # Input age was checked at admission. Submission checks the current executable quote.
        timing = [
            reason
            for reason in timing
            if "compute" in reason
            or "admission clock" in reason
            or "computation" in reason
            or "configuration changed" in reason
        ]
        if timing:
            return timing[0]
        if item.generation != self._admit_generation:
            return "membership or admitted generation changed before submission"
        decision = result.decision
        if decision.valid_until_ns is None or clock.utc_ns >= decision.valid_until_ns:
            return "decision validity expired before submission"
        instrument_id = decision.instrument_id or result.contract.instrument_id
        current = self.books_by_instrument.get(instrument_id)
        underlying = self._underlying_by_instrument.get(instrument_id)
        validated = result.decision_option_book
        if current is None or underlying is None or validated is None:
            return "current executable quote is unavailable before submission"
        current, underlying = recompute_books(current, underlying, now_ns=clock.utc_ns)
        if not current.observational_fresh or not underlying.observational_fresh:
            return "executable quote is older than 2 s at submission"
        if not current.observational_skew_ok:
            return "executable quote skew exceeds 1 s at submission"
        if current.liquidity_identity() != validated.liquidity_identity() or current.ask != decision.buy_limit:
            return "executable quote changed after post-compute validation"
        validated_underlying = result.decision_underlying_book
        if validated_underlying is not None and underlying.liquidity_identity() != validated_underlying.liquidity_identity():
            return "underlying quote changed after post-compute validation"
        contract = self._contracts_by_instrument.get(instrument_id)
        if contract is not None:
            original = next(
                (
                    frame.contract
                    for frame in (item.frame, *getattr(item.frame, "cycle_candidates", ()))
                    if frame.contract.instrument_id == instrument_id
                ),
                None,
            )
            if original is not None and contract.model_dump(mode="json") != original.model_dump(mode="json"):
                return "contract terms changed before submission"
        loop = self.loop
        if loop is not None:
            runtime = loop.runtime
            if runtime.positions.open_quantity() >= 1:
                return "an open position vetoes a new entry before submission"
            if any(order.machine.working and not order.machine.terminal for order in runtime.orders.orders.values()):
                return "a working order vetoes a new entry before submission"
        if self.entry_invalid or self.recovery_required or self.command_unresolved:
            return "entry is halted pending recovery"
        if not result.decision_iv_known or result.decision_observed_iv is None:
            return "post-compute validation implied volatility is unavailable before submission"
        iv_record = self._iv_by_instrument.get(instrument_id)
        if iv_record is None or iv_record[0] is None:
            return "current implied volatility is unavailable before submission"
        if iv_record[1] < current.available_ns:
            return "current implied volatility is not tied to the latest quote observation"
        if iv_record[1] > clock.utc_ns + 150_000_000:
            return "current implied volatility timestamp is in the future"
        if clock.utc_ns - iv_record[1] > 2_000_000_000:
            return "current implied volatility is older than 2 s at submission"
        if Decimal(str(iv_record[0])) != Decimal(str(result.decision_observed_iv)):
            return "implied volatility changed after post-compute validation"
        self._validated_submission = {
            "instrument_id": instrument_id,
            "submit_utc_ns": clock.utc_ns,
            "option_age_ns": clock.utc_ns - book_observation_ns(current),
            "underlying_age_ns": clock.utc_ns - book_observation_ns(underlying),
        }
        tick_book = tick.book
        if (
            tick_book is None
            or tick_book.instrument_id != instrument_id
            or tick_book.liquidity_identity() != current.liquidity_identity()
            or tick_book.ask != current.ask
        ):
            return "submission tick quote differs from the current executable quote"
        if (
            tick.underlying_book is None
            or tick.underlying_book.instrument_id != underlying.instrument_id
            or tick.underlying_book.liquidity_identity() != underlying.liquidity_identity()
        ):
            return "submission tick underlying differs from the current underlying quote"
        if tick.contract is None or tick.contract.instrument_id != instrument_id:
            return "submission tick contract differs from the validated contract"
        return None

    def _record_decision_timing(
        self,
        item: _ComputeItem,
        result: PipelineResult,
        *,
        refresh_started: int,
        revalidation_ended: int,
        tick: LoopTick,
    ) -> None:
        clock = self.sample_clock()
        admission_mono = item.admission_mono_ns if item.admission_mono_ns is not None else clock.mono_ns
        admission_utc = item.admission_utc_ns if item.admission_utc_ns is not None else clock.utc_ns
        submission = self._validated_submission or {}
        option = result.decision_option_book
        record = {
            "instrument_id": result.contract.instrument_id,
            "decision_kind": result.decision.kind.value,
            "input_option_age_at_admission_ms": (admission_utc - book_observation_ns(item.frame.option_book)) / 1_000_000,
            "input_underlying_age_at_admission_ms": (
                admission_utc - book_observation_ns(item.frame.underlying_book)
            )
            / 1_000_000,
            "compute_and_queue_ms": (refresh_started - admission_mono) / 1_000_000,
            "postcompute_refresh_revalidation_ms": (revalidation_ended - refresh_started) / 1_000_000,
            "postcompute_quote_age_ms": None
            if option is None
            else (revalidation_ended and (tick.clock.utc_ns - book_observation_ns(option)) / 1_000_000),
            "submit_time_quote_age_ms": None
            if "option_age_ns" not in submission
            else int(submission["option_age_ns"]) / 1_000_000,
            "total_decision_age_ms": (clock.mono_ns - admission_mono) / 1_000_000,
            "decision_compute_budget_ms": self.config.session.decision_compute_budget_ms,
            "observation_freshness_ms": 2000,
            "reasons": list(result.decision.reasons),
        }
        self.decision_timing.append(record)
        if len(self.decision_timing) > 64:
            del self.decision_timing[:-64]

    def _input_clock_ns(self) -> int | None:
        item = self._active_compute_item
        if not self._separated_compute() or item is None or item.admission_utc_ns is None:
            return None
        return item.admission_utc_ns

    def _drain_priority_before_decision(self) -> None:
        self._drain_emergency()
        self._tick_clock()
        self._drain_replay()
        self._drain_book_updates(limit=BOOK_UPDATE_QUEUE_MAX)
        self._drain_quotes(limit=DRAIN_QUOTE_LIMIT)
        self._drain_producer_frames(limit=DRAIN_FRAME_LIMIT)
        self._drain_commands(limit=2)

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
        order_id = tick.order_id or f"entry-{tick.clock.utc_ns}"
        submitted = loop.submit_candidate(tick, decision, order_id=order_id)
        decision_or_risk = submitted[0]
        order = submitted[1]
        approved = bool(getattr(decision_or_risk, "approved", False))
        reasons = list(getattr(decision_or_risk, "reasons", ()) or ())
        return {
            "submitted": True,
            "order_id": order_id,
            "approved": approved,
            "reasons": reasons,
            "order_state": None if order is None else order.machine.state.value,
        }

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
        focus = self._focus_instrument()
        if focus is not None:
            book = self.books_by_instrument.get(focus)
            underlying_src = self._underlying_by_instrument.get(focus)
        else:
            book = loop.last_book
            underlying_src = None if self.last_frame is None else self.last_frame.underlying_book
        if self.last_frame is not None and book is not None and underlying_src is not None:
            option, underlying = recompute_books(book, underlying_src, now_ns=clock.utc_ns)
            loop.last_book = option
            health = self.health_for_sample(clock, entry=True)
            underlying_book = underlying
        else:
            health = HealthSample(
                utc_ns=clock.utc_ns,
                mono_ns=clock.mono_ns,
                clock_domain_id=clock.clock_domain_id,
                ready=False,
                reasons=(self._frame_unavailable_reason(),),
            )
            underlying_book = None
        self._apply_owner_clock(
            LoopTick(
                clock=clock,
                health=health,
                book=loop.last_book,
                synthetic=self._loop_synthetic(),
                underlying_book=underlying_book,
            ),
            source="tick",
        )

    def _continue_risk_after_fault(self) -> None:
        loop = self.loop
        if loop is None:
            self.recovery_required = True
            return
        if self._fault_continuation_active:
            return
        self._fault_continuation_active = True
        try:
            clock = self.sample_clock()
            health = self._entry_veto_health(clock, "fault continuation vetoes BUY fills")
            underlying_book = None if self.last_frame is None else self.last_frame.underlying_book
            self._apply_owner_clock(
                LoopTick(
                    clock=clock,
                    health=health,
                    book=loop.last_book,
                    synthetic=self._loop_synthetic(),
                    underlying_book=underlying_book,
                ),
                source="fault",
            )
        except Exception:
            self.recovery_required = True
            self.entry_invalid = True
            self.command_unresolved = True
        finally:
            self._fault_continuation_active = False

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
            "observed_iv": None
            if self.last_frame is None or self.last_frame.observed_iv is None
            else format(self.last_frame.observed_iv, "f"),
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
                synthetic=self._loop_synthetic(),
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
        heartbeat_mono = time.monotonic_ns()
        payload["heartbeat_mono_ns"] = heartbeat_mono
        payload["owner_epoch"] = self.owner_epoch
        payload["snapshot_age_ns"] = 0
        if self.heartbeat_hold:
            if self.heartbeat_mono_ns is None:
                self.heartbeat_mono_ns = heartbeat_mono
            payload["heartbeat_mono_ns"] = self.heartbeat_mono_ns
        else:
            self.heartbeat_mono_ns = heartbeat_mono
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
        if self._stop.is_set():
            return
        if self._publish_hook is not None:
            try:
                self._publish_hook(payload)
            except Exception:
                self.hub_dropped += 1

    def _require_loop(self) -> PaperLoop:
        if self.loop is None:
            raise RuntimeError("fixture owner is not started")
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
                provenance=self._journal_provenance(),
            ),
        )
        store.durable_append(
            event_key=event_key,
            kind=kind,
            payload_json=payload_json,
            provenance=self._journal_provenance(),
            trust_token=token,
        )

    def _next_event_seq(self) -> int:
        self._event_seq += 1
        return self._event_seq

    def load_command_intent(self, command_id: str) -> dict[str, object] | None:
        store = self._store
        if store is None:
            return None
        event = store.get_event(f"phase8-cmd-intent-{command_id}")
        if event is None:
            return None
        body = json.loads(str(event["payload_json"]))
        return body if isinstance(body, dict) else None

    def persist_command_intent(self, command_id: str, digest: str, payload: dict[str, object]) -> None:
        store = self._store
        if store is not None and store.get_event(f"phase8-cmd-intent-{command_id}") is not None:
            return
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
        store = self._store
        if store is None:
            return None
        event = store.get_event(f"phase8-cmd-prebind-{command_id}")
        if event is None:
            return None
        body = json.loads(str(event["payload_json"]))
        return body if isinstance(body, dict) else None

    def command_recovery_ambiguous(self, kind: str, payload: dict[str, object]) -> bool:
        command_id = str(payload.get("command_id") or "")
        if self.load_command_effect(command_id) is not None:
            return False
        if self.load_command_prebind(command_id) is not None:
            return True
        store = self._store
        if store is None:
            return False
        plan = self.load_command_plan(command_id)
        if plan is None:
            return False
        plan_utc = int(plan.get("utc_ns") or 0)
        keys = {
            "trading_start": f"phase7-start-{plan_utc}",
            "emergency_stop": f"phase7-emergency-{plan_utc}",
            "graceful_stop": f"phase7-graceful-{plan_utc}",
        }
        if kind in keys and store.get_event(keys[kind]) is not None:
            return True
        if kind == "session_config":
            loop = self.loop
            if loop is not None:
                expected = payload.get("expected_config_version")
                if expected is not None and loop.runtime.config.version != int(expected):
                    return True
        return False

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
        store = self._store
        if store is None:
            return None
        event = store.get_event(f"phase8-cmd-{command_id}")
        if event is None:
            return None
        body = json.loads(str(event["payload_json"]))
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
        store = self._store
        if store is None:
            return None
        event = store.get_event(f"phase8-cmd-plan-{command_id}")
        if event is None:
            return None
        body = json.loads(str(event["payload_json"]))
        return body if isinstance(body, dict) else None

    def load_command_effect(self, command_id: str) -> dict[str, object] | None:
        store = self._store
        if store is None:
            return None
        event = store.get_event(f"phase8-cmd-effect-{command_id}")
        if event is None:
            return None
        body = json.loads(str(event["payload_json"]))
        return body if isinstance(body, dict) else None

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
        if not effect_key or effect_key in {"phase7-start", "phase7-emergency", "phase7-graceful"}:
            return None
        event = store.get_event(effect_key)
        if event is None or str(event.get("status")) != "committed":
            return None
        applied = effect.get("applied") if isinstance(effect.get("applied"), dict) else None
        body = json.loads(str(event["payload_json"]))
        if not isinstance(body, dict):
            return None
        if kind == "session_config":
            if str(event.get("kind")) != "phase7_config":
                return None
            config = body.get("config") if isinstance(body.get("config"), dict) else None
            proposed = payload.get("config")
            if not isinstance(config, dict) or not isinstance(proposed, dict):
                return None
            for field in (
                "allocated_capital",
                "max_risk_per_trade",
                "max_daily_loss",
                "daily_net_realized_profit_target",
            ):
                if field in proposed and str(config.get(field)) != str(proposed.get(field)):
                    return None
            if applied is not None and applied.get("utc_ns") is not None:
                if int(applied.get("utc_ns") or 0) <= 0:
                    return None
                audit = body.get("audit")
                if isinstance(audit, list) and audit:
                    last = audit[-1]
                    if isinstance(last, dict) and last.get("utc_ns") is not None:
                        if int(last.get("utc_ns") or 0) != int(applied.get("utc_ns") or 0):
                            return None
        elif kind in {"trading_start", "emergency_stop", "graceful_stop"}:
            if str(event.get("kind")) != "phase7_control":
                return None
            expected_kind = {
                "trading_start": "trading_start",
                "emergency_stop": "emergency_stop",
                "graceful_stop": "graceful_stop",
            }[kind]
            if str(body.get("kind")) != expected_kind:
                return None
            if kind != "trading_start":
                reason = str(payload.get("reason") or ("operator emergency" if kind == "emergency_stop" else "operator graceful stop"))
                if str(body.get("reason") or "") != reason:
                    return None
            if applied is not None and applied.get("utc_ns") is not None and int(body.get("utc_ns") or 0) != int(applied.get("utc_ns") or 0):
                return None
        else:
            return None
        return CommandResult(
            command_id,
            "applied",
            "command effect reconciled from durable command binding",
            applied,
        )

    def _atomic_write_sidecar(self, path: Path, payload: dict[str, object]) -> None:
        data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        max_bytes = self.storage_budgets.batch_max_bytes
        if len(data) > max_bytes:
            raise ValueError("captured frame exceeds the byte budget")
        used = directory_byte_size(self.capture_dir)
        if used + len(data) > self.storage_budgets.staging_max_bytes:
            raise ValueError("captured frame storage exceeds the staging budget")
        ensure_free_space(
            self.capture_dir if self.capture_dir.exists() else self.sqlite_path.parent,
            self.storage_budgets,
            projected_write_bytes=len(data),
        )
        if self.storage_fault == "sidecar_io":
            self.storage_fault = None
            raise OSError("injected sidecar IO failure")
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".frame.", suffix=".tmp", dir=str(path.parent))
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, path)
            dir_fd = os.open(str(path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        finally:
            if tmp_path.exists() and tmp_path != path:
                tmp_path.unlink(missing_ok=True)

    def _write_frame_sidecar(self, frame: FixtureFrame) -> tuple[int, str, str]:
        self.capture_seq += 1
        self.capture_dir.mkdir(parents=True, exist_ok=True)
        if self._persist_market_sidecars():
            payload = {
                "seq": self.capture_seq,
                "request": frame.request.model_dump(mode="json"),
                "contract": frame.contract.model_dump(mode="json"),
                "option_book": frame.option_book.model_dump(mode="json"),
                "underlying_book": frame.underlying_book.model_dump(mode="json"),
                "observed_iv": format(frame.observed_iv, "f"),
                "synthetic": True,
                "fee_version": self.fees.version,
                "policy_id": "research_paper_v1",
            }
        else:
            payload = {
                "seq": self.capture_seq,
                "request_id": frame.request.request_id,
                "cutoff_ns": frame.request.cutoff_ns,
                "generation": frame.request.generation,
                "instrument_id": frame.contract.instrument_id,
                "available_ns": frame.option_book.available_ns,
                "content_digest": self.frame_digest(frame),
                "retention_mode": "no_market_data_retention",
                "fee_version": self.fees.version,
                "policy_id": "research_paper_v1",
            }
        digest = frame_content_digest(payload)
        payload["digest"] = digest
        name = f"{self.capture_seq:06d}-{digest}.json"
        self._atomic_write_sidecar(self.capture_dir / name, payload)
        return self.capture_seq, digest, name

    def _persist_frame_capture(self, frame: FixtureFrame, *, generation: int, digest: str | None = None) -> str:
        seq, sidecar_digest, name = self._write_frame_sidecar(frame)
        event_key = f"phase8-frame-{seq:06d}"
        self._journal(
            event_key=event_key,
            kind="phase8_frame_ref",
            payload=self._frame_ref_payload(
                frame,
                seq=seq,
                sidecar_digest=sidecar_digest,
                name=name,
                generation=generation,
                digest=digest or self.frame_digest(frame),
            ),
        )
        self.admit_refs.append(event_key)
        return event_key

    def _persist_quote(self, frame: FixtureFrame, clock: ClockSample, *, generation: int, digest: str) -> str:
        seq, sidecar_digest, name = self._write_frame_sidecar(frame)
        event_key = f"phase8-quote-{frame.request.request_id}-{frame.option_book.available_ns}-{clock.utc_ns}"
        self._journal(
            event_key=event_key,
            kind="phase8_quote",
            payload=self._quote_journal_payload(
                frame,
                clock,
                generation=generation,
                digest=digest,
                seq=seq,
                sidecar_digest=sidecar_digest,
                name=name,
            ),
        )
        return event_key

    def _persist_quote_applied(
        self,
        frame: FixtureFrame,
        clock: ClockSample,
        *,
        generation: int,
        digest: str,
        frame_ref: str,
    ) -> None:
        self._journal(
            event_key=f"phase8-quote-applied-{generation}-{frame.request.request_id}",
            kind="phase8_quote_applied",
            payload={
                "request_id": frame.request.request_id,
                "generation": generation,
                "digest": digest,
                "frame_ref": frame_ref,
                "utc_ns": clock.utc_ns,
            },
        )

    def _persist_clock(self, utc_ns: int) -> int:
        event_seq = self._next_event_seq()
        sampled = self.sample_clock()
        clock = ClockSample(
            utc_ns=utc_ns,
            mono_ns=sampled.mono_ns,
            clock_domain_id=sampled.clock_domain_id,
        )
        self._persist_clock_event(clock, event_seq=event_seq, source="replay_advance")
        return event_seq

    def _persist_clock_event(self, clock: ClockSample, *, event_seq: int, source: str) -> None:
        self._journal(
            event_key=f"phase8-clock-{event_seq:08d}",
            kind="phase8_clock",
            payload={
                "utc_ns": clock.utc_ns,
                "mono_ns": clock.mono_ns,
                "event_seq": event_seq,
                "source": source,
                "clock_domain_id": clock.clock_domain_id,
            },
        )

    def _persist_clock_applied(self, clock: ClockSample, *, event_seq: int, source: str) -> None:
        self._journal(
            event_key=f"phase8-clock-applied-{event_seq:08d}",
            kind="phase8_clock_applied",
            payload={
                "utc_ns": clock.utc_ns,
                "mono_ns": clock.mono_ns,
                "event_seq": event_seq,
                "source": source,
                "clock_domain_id": clock.clock_domain_id,
            },
        )

    def _persist_overflow(self) -> None:
        seq = self._next_event_seq()
        self._journal(
            event_key=f"phase8-overflow-{seq:08d}",
            kind="phase8_overflow",
            payload={
                "event_seq": seq,
                "generation": self._admit_generation,
                "quote_gaps": self.quote_gaps,
                "frame_gaps": self.frame_gaps,
            },
        )

    def _persist_admit(
        self,
        frame: FixtureFrame,
        result: PipelineResult,
        clock: ClockSample,
        *,
        superseded: bool,
        generation: int,
        frame_ref: str,
        digest: str,
        computed_kind: str,
    ) -> None:
        event_key = f"phase8-admit-{frame_ref}-{frame.request.request_id}-{clock.utc_ns}"
        self._journal(
            event_key=event_key,
            kind="phase8_admit",
            payload={
                "request_id": frame.request.request_id,
                "digest": digest,
                "cutoff_ns": frame.request.cutoff_ns,
                "option_available_ns": frame.option_book.available_ns,
                "underlying_available_ns": frame.underlying_book.available_ns,
                "decision_kind": result.decision.kind.value,
                "computed_kind": computed_kind,
                "instrument_id": result.decision.instrument_id,
                "quantity": result.decision.quantity,
                "utc_ns": clock.utc_ns,
                "generation": generation,
                "superseded": superseded,
                "frame_ref": frame_ref,
                "fee_version": self.fees.version,
                "policy_id": "research_paper_v1",
            },
        )

    def _persist_admit_effect(
        self,
        *,
        frame_ref: str,
        digest: str,
        generation: int,
        clock: ClockSample,
        decision_kind: str,
        outcome: dict[str, object],
    ) -> None:
        self._journal(
            event_key=f"phase8-admit-effect-{frame_ref}",
            kind="phase8_admit_effect",
            payload={
                "frame_ref": frame_ref,
                "digest": digest,
                "generation": generation,
                "utc_ns": clock.utc_ns,
                "mono_ns": clock.mono_ns,
                "decision_kind": decision_kind,
                "submitted": bool(outcome.get("submitted")),
                "order_id": outcome.get("order_id"),
                "approved": bool(outcome.get("approved")),
                "reasons": list(outcome.get("reasons") or []),
                "order_state": outcome.get("order_state"),
                "fee_version": self.fees.version,
                "policy_id": "research_paper_v1",
            },
        )

    def _restore_capture_state(self) -> None:
        store = self._store
        if store is None:
            return
        max_seq = 0
        max_gen = 0
        max_event = 0
        for item in store.list_events():
            body = json.loads(str(item["payload_json"]))
            if not isinstance(body, dict):
                continue
            if "seq" in body:
                max_seq = max(max_seq, int(body.get("seq") or 0))
            if "generation" in body:
                max_gen = max(max_gen, int(body.get("generation") or 0))
            if "event_seq" in body and body.get("event_seq") is not None:
                max_event = max(max_event, int(body.get("event_seq") or 0))
            if item["kind"] in {"phase8_frame_ref", "phase8_quote"} and body.get("file"):
                try:
                    reconstruct = self.capture_dir / str(body["file"])
                    sidecar = json.loads(reconstruct.read_text(encoding="utf-8"))
                    digest = frame_content_digest(sidecar)
                    if digest != str(sidecar.get("digest") or "") or digest != str(body.get("digest") or ""):
                        self.recovery_required = True
                        self.entry_invalid = True
                except Exception:
                    self.recovery_required = True
                    self.entry_invalid = True
        self.capture_seq = max_seq
        self._admit_generation = max_gen
        self._event_seq = max_event
        latest_key = None
        for item in store.list_events():
            if item["kind"] != "phase8_quote_applied":
                continue
            body = json.loads(str(item["payload_json"]))
            quote_event = store.get_event(str(body.get("frame_ref") or ""))
            if quote_event is None:
                continue
            quote = json.loads(str(quote_event["payload_json"]))
            ident = (
                str(quote.get("instrument_id") or ""),
                str(quote.get("request_id") or ""),
                int(quote.get("available_ns") or 0),
                int(quote.get("utc_ns") or quote.get("available_ns") or 0),
            )
            # cutoff is not stored on quote payload; recover from sidecar when present
            if quote.get("file"):
                try:
                    sidecar = json.loads((self.capture_dir / str(quote["file"])).read_text(encoding="utf-8"))
                    cutoff = int(sidecar["request"]["cutoff_ns"])
                    instrument_id = str(sidecar["contract"]["instrument_id"])
                    ident = (
                        instrument_id,
                        str(sidecar["request"]["request_id"]),
                        int(sidecar["option_book"]["available_ns"]),
                        cutoff,
                    )
                    key = (
                        instrument_id,
                        int(sidecar["option_book"]["available_ns"]),
                        int(sidecar["option_book"].get("request_ns") or sidecar["option_book"]["receipt_ns"]),
                        cutoff,
                    )
                    if latest_key is None or self._quote_order(key) > self._quote_order(latest_key):
                        latest_key = key
                except Exception:
                    self.recovery_required = True
                    self.entry_invalid = True
            self._remember_quote(
                ident,
                str(body.get("digest") or quote.get("content_digest") or ""),
                int(body.get("generation") or 0),
                str(body.get("frame_ref") or ""),
                status="accepted",
            )
        self._latest_quote_key = latest_key
        self._restore_incomplete_chains()
        if self.recovery_required:
            self.halt_new_entries("capture recovery verification failed")

    def _restore_incomplete_chains(self) -> None:
        store = self._store
        if store is None:
            return
        quotes: set[str] = set()
        applied_quotes: set[str] = set()
        frames: set[str] = set()
        admits: set[str] = set()
        admit_effects: set[str] = set()
        clocks: set[int] = set()
        applied_clocks: set[int] = set()
        halted = False
        for item in store.list_events():
            kind = str(item["kind"])
            body = json.loads(str(item["payload_json"]))
            if not isinstance(body, dict):
                continue
            if kind == "phase8_quote":
                quotes.add(str(item["event_key"]))
            elif kind == "phase8_quote_applied":
                frame_ref = str(body.get("frame_ref") or "")
                if frame_ref:
                    applied_quotes.add(frame_ref)
            elif kind == "phase8_frame_ref":
                frames.add(str(item["event_key"]))
            elif kind == "phase8_admit":
                frame_ref = str(body.get("frame_ref") or "")
                if frame_ref:
                    admits.add(frame_ref)
            elif kind == "phase8_admit_effect":
                frame_ref = str(body.get("frame_ref") or "")
                if frame_ref:
                    admit_effects.add(frame_ref)
            elif kind == "phase8_clock" and body.get("event_seq") is not None:
                clocks.add(int(body["event_seq"]))
            elif kind == "phase8_clock_applied" and body.get("event_seq") is not None:
                applied_clocks.add(int(body["event_seq"]))
            elif kind == "phase8_halt":
                halted = True
        incomplete = (
            halted
            or bool(quotes - applied_quotes)
            or bool(frames - admits)
            or bool(admits - admit_effects)
            or bool(clocks - applied_clocks)
        )
        if incomplete:
            self.recovery_required = True
            self.entry_invalid = True
            self.command_unresolved = True

    def _restore_incomplete_commands(self) -> None:
        store = self._store
        if store is None:
            return
        intents: set[str] = set()
        receipts: dict[str, str] = {}
        halted = False
        for item in store.list_events():
            kind = str(item["kind"])
            if kind == "phase8_halt":
                halted = True
                continue
            if kind not in {"phase8_command_intent", "phase8_command"}:
                continue
            body = json.loads(str(item["payload_json"]))
            command_id = str(body.get("command_id") or "")
            if not command_id:
                continue
            if kind == "phase8_command_intent":
                intents.add(command_id)
            else:
                result = body.get("result")
                status = "rejected"
                if isinstance(result, dict):
                    status = str(result.get("status") or "rejected")
                receipts[command_id] = status
        unresolved = {command_id for command_id, status in receipts.items() if status == "indeterminate"}
        if halted or intents - set(receipts) or unresolved:
            self.halt_new_entries("incomplete command recovery requires explicit reconciliation")


_ = (SupervisorState, Decimal, CommandFault)
