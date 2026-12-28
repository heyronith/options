"""Supervised, read-only ingestion. Decisions use immutable current views on the owner loop.

Underlying M1 context may be seeded from Webull historical RTH bars before the
open. Webull OpenAPI option history is trade OHLCV only (no historical IV,
bid/ask or mid); option series keep the 32-minute same-session live warmup.
"""

import asyncio
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from functools import partial
from typing import Protocol

from optionsbeta.broker.base import ReadOnlyMarketDataBroker
from optionsbeta.broker.webull_read_only import WebullReadOnlyAdapter
from optionsbeta.config import UniverseConfig
from optionsbeta.core.schemas import OptionContract

from .candles import HISTORICAL_BOOTSTRAP, BarCoverage, CandleIngestor
from .discovery import Discovery, Universe
from .equity_stream import EquityStream, EquityTransport
from .mqtt import MQTT, StreamingClient
from .polling import DEFAULT_POLICY, Admission, Policy, Poller
from .rate_limit import SECOND, Budgets, Endpoint
from .sdk import Failure, ProviderError, WebullHTTP, stock_symbols
from .sessions import MINUTE, in_session, last_rth_minute_end
from .state import CandleObservation, MarketState, Observation, Update, standard
from .stream_lifecycle import StreamStatus
from .temporal import ClockSample, paired_elapsed_ok
from .webull_contracts import ContractRequest
from .webull_stream import depth_observation, snapshot_ids


class Queries(Protocol):
    async def stock_bars(self, symbol: str, category: str) -> object: ...
    async def stocks(self, symbols: tuple[str, ...], category: str) -> object: ...
    async def depth(self, symbol: str, category: str) -> object: ...
    async def contracts(self, page: ContractRequest) -> object: ...
    async def close(self) -> None: ...


class Status(StrEnum):
    STARTING = "starting"
    READY = "ready"
    DEGRADED = "degraded"
    FAILED = "failed"
    STOPPED = "stopped"


@dataclass(frozen=True, slots=True)
class Snapshot:
    cutoff_ns: int
    generation: int
    stream_generation: int
    revision: int
    contract: OptionContract
    stock: Observation
    option: Observation
    synthetic: bool
    event_time_baseline: bool


@dataclass(frozen=True, slots=True)
class DualCoverage:
    """One owner-loop cutoff for both modes. Strict event-time is a subset of observational."""

    cutoff_ns: int
    mono_ns: int
    observational: tuple[Snapshot, ...]
    event_time: tuple[Snapshot, ...]
    clock_ok: bool


@dataclass(frozen=True, slots=True)
class SampleView:
    """Immutable monitor→measure→candles capture taken without yielding the runtime loop."""

    coverage: DualCoverage
    candle_tails: tuple[tuple[str, tuple[CandleObservation, ...]], ...]
    state_generation: int
    stream_generation: int
    revision: int
    stock_generation: int
    synthetic: bool
    position: str | None
    monitor_error: str | None = None
    membership_ids: tuple[str, ...] = ()
    probe_ids: tuple[str, ...] = ()
    dynamic_membership: bool = False
    pinned_ids: tuple[str, ...] = ()
    clock_generation: int = 0
    membership_generation: int = 0
    member_admission: tuple[tuple[str, int], ...] = ()
    entry_verdicts: tuple[tuple[str, bool, tuple[str, ...]], ...] = ()

    def candles(self, symbol: str) -> tuple[CandleObservation, ...]:
        for name, rows in self.candle_tails:
            if name == symbol:
                return rows
        return ()


_UNSET = object()


def capture_sample_view(runtime: object, held_id: str | None, *, symbols: Sequence[str] = ()) -> SampleView:
    """Synchronous capture. Call only on the thread that owns ``runtime`` (its event loop)."""
    monitor_error: str | None = None
    current = getattr(runtime, "position", _UNSET)
    if (held_id is not None and current != held_id) or (held_id is None and current not in (None, _UNSET)):
        try:
            runtime.monitor(held_id)  # type: ignore[attr-defined]
        except (ValueError, ProviderError) as exc:
            monitor_error = str(exc) or "held position cannot be monitored"
    coverage = runtime.measure()  # type: ignore[attr-defined]
    refresh = getattr(runtime, "refresh_entry_verdicts", None)
    if callable(refresh):
        refresh(now=coverage.cutoff_ns, mono=coverage.mono_ns)
    names = dict.fromkeys((*symbols, *(item.contract.underlying for item in coverage.observational)))
    tails = tuple((name, tuple(runtime.candles(name))) for name in names)  # type: ignore[attr-defined]
    state = getattr(runtime, "state", None)
    stream = getattr(runtime, "stream", None)
    poller = getattr(runtime, "poller", None)
    return SampleView(
        coverage=coverage,
        candle_tails=tails,
        state_generation=int(getattr(state, "generation", 0)),
        stream_generation=int(getattr(stream, "generation", 0)),
        revision=int(getattr(poller, "revision", 0)),
        stock_generation=int(getattr(state, "stock_generation", 0)),
        synthetic=bool(getattr(state, "synthetic", False)),
        position=getattr(runtime, "position", None),
        monitor_error=monitor_error,
        membership_ids=tuple(getattr(runtime, "membership_ids", ()) or ()),
        probe_ids=tuple(sorted(getattr(runtime, "_probe_ids", ()) or ())),
        dynamic_membership=bool(getattr(runtime, "dynamic_membership", False)),
        pinned_ids=tuple(
            dict.fromkeys(
                item
                for item in (
                    held_id,
                    getattr(runtime, "position", None),
                    *tuple(getattr(runtime, "pending_ids", ()) or ()),
                )
                if item
            )
        ),
        clock_generation=int(
            getattr(getattr(getattr(runtime, "poller", None), "continuity", None), "breaks", 0) or 0
        ),
        membership_generation=int(getattr(runtime, "membership_generation", 0) or 0),
        member_admission=tuple(
            sorted((getattr(runtime, "member_admission", None) or {}).items())
        ),
        entry_verdicts=tuple(
            (
                str(instrument_id),
                bool(getattr(verdict, "eligible", False)),
                tuple(getattr(verdict, "reasons", ()) or ()),
            )
            for instrument_id, verdict in sorted((getattr(runtime, "entry_verdicts", None) or {}).items())
        ),
    )


class MarketRuntime:
    """Single-use owner. Synthetic mode requires explicit injected offline transports."""

    def __init__(
        self,
        config: UniverseConfig,
        categories: Mapping[str, str],
        budgets: Budgets,
        queries: Queries,
        transport: EquityTransport,
        broker: ReadOnlyMarketDataBroker,
        *,
        synthetic: bool,
        policy: Policy = DEFAULT_POLICY,
        shortlist: int = 100,
        capacity: int = 256,
        refresh_seconds: float = 300,
        staged: bool = False,
    ):
        if (
            set(categories) != set(config.tickers)
            or not 1 <= shortlist <= 25000
            or not 1 <= refresh_seconds <= 86400
        ):
            raise ValueError("invalid runtime configuration")
        for symbol, category in categories.items():
            stock_symbols((symbol,), category)
        self.config, self.categories = config, dict(categories)
        self.budgets, self.queries, self.clock = budgets, queries, budgets.clock
        self.shortlist, self.refresh_seconds = shortlist, refresh_seconds
        self.state = MarketState(
            # Forecasting membership stays at most five. Bounded screening probes
            # share one snapshot batch, so state capacity includes that poll budget.
            max_instruments=len(categories) + max(shortlist, min(20, int(policy.batch))),
            candles_per_instrument=256,
            synthetic=synthetic,
        )
        self.state.replace(config.tickers, ())
        self.ingestor = CandleIngestor(queries, budgets, self.state)
        self.bar_coverage: dict[str, BarCoverage] = {}
        self._bar_lock = asyncio.Lock()
        self._bootstrap: dict[str, int] = {}
        self._bars = asyncio.Event()
        self.poller = Poller(broker, budgets, self.state, policy)
        self.poller.on_clock_fault = self._clock_fault
        self.admission = self.poller.admission(shortlist, False)
        self.excluded_capacity = 0
        self.discovery = Discovery(config, self._page, synthetic=synthetic)
        self.stream = EquityStream(
            transport,
            config.tickers,
            capacity=capacity,
            recover=self._recover,
            invalidate=self._invalidate,
            now_ns=self.clock.utc_now_ns,
            consume=self._consume,
            reject=self._reject,
            max_age_ns=policy.max_provider_event_lag_ns,
            max_clock_uncertainty_ns=policy.max_clock_uncertainty_ns,
            sleep=budgets.sleep,
            monotonic=lambda: self.clock.monotonic_ns() / SECOND,
        )
        self.poller.blocked = self.stream.blocked
        self.universe: Universe | None = None
        self.position: str | None = None
        self.discovery_failure: Failure | None = None
        self._phase = Status.STOPPED
        self._used = False
        self.staged = staged
        self._halt = asyncio.Event()
        self._poll = asyncio.Event()
        self._refresh = asyncio.Event()
        self.changed = asyncio.Event()
        self._admitted_ns = 0
        self._needs_selection = True
        self._identities: dict[str, str] = {}
        self._recovered: dict[str, Observation] = {}
        self._bad: set[str] = set()
        self._known: dict[str, OptionContract] = {}
        self._by_symbol: dict[str, str] = {}
        self._frozen_bound = False
        self._frozen: tuple[OptionContract, ...] = ()
        # Optional owner-loop screening inputs (verified fees + remaining cash).
        self.screening_fees = None
        self.screening_cash = None
        self._probe_ids: set[str] = set()
        self.membership_ids: tuple[str, ...] = ()
        self.membership_generation = 0
        self.member_admission: dict[str, int] = {}
        self.screening_abstention: str | None = None
        self.dynamic_membership = False
        self.entry_verdicts: dict[str, object] = {}
        from optionsbeta.activation.monitoring import MonitoringState

        self.monitoring_state = MonitoringState()
        self._pending_monitoring_state = None
        self.authorized_deadline_ns: int | None = None
        self.pending_ids: tuple[str, ...] = ()
        self._probe_round = 0
        self.probe_coverage: dict[str, int] = {}
        self.unresolved_exposure: tuple[str, ...] = ()
        self.universe_ready_mono_ns: int | None = None
        self.chain_ready_ns: int | None = None
        from optionsbeta.activation.search import DiscoverySearch

        self.search = DiscoverySearch()
        self.last_search_diagnostics: dict[str, object] = {}

    @classmethod
    def webull(
        cls,
        config: UniverseConfig,
        categories: dict[str, str],
        budgets: Budgets,
        http: WebullHTTP,
        factory: Callable[[], StreamingClient],
        *,
        policy: Policy = DEFAULT_POLICY,
        capacity: int = 256,
    ) -> "MarketRuntime":
        """Caller supplies authorized, same-environment clients with SDK retries disabled."""

        async def admit(send):
            await budgets.call(Endpoint.SUBSCRIBE, send)

        transport = MQTT(
            factory,
            categories,
            capacity=capacity,
            admit=admit,
            now=budgets.clock.utc_now_ns,
            mono=budgets.clock.monotonic_ns,
            max_clock_uncertainty_ns=policy.max_clock_uncertainty_ns,
        )
        return cls(
            config,
            categories,
            budgets,
            http,
            transport,
            WebullReadOnlyAdapter(http),
            synthetic=False,
            policy=policy,
            capacity=capacity,
        )

    async def _page(self, page: ContractRequest) -> object:
        return await self.budgets.call(Endpoint.CONTRACTS, lambda: self.queries.contracts(page))

    async def _recover(self, symbols: Sequence[str]) -> dict[str, str]:
        trace = self.stream.journal.current
        trace.mark("stocks", self.clock.utc_now_ns())
        ids: dict[str, str] = {}
        books = {}
        try:
            for category in sorted(set(self.categories.values())):
                group = tuple(s for s in symbols if self.categories[s] == category)
                for i in range(0, len(group), 20):
                    batch = group[i : i + 20]
                    rows = await self.budgets.call(
                        Endpoint.STOCKS, partial(self.queries.stocks, batch, category)
                    )
                    ids.update(snapshot_ids(batch, rows))
        except (ValueError, TypeError):
            trace.hit("stock_snapshot_invalid")
            raise ProviderError(Failure.MALFORMED) from None
        trace.mark("depth", self.clock.utc_now_ns())
        for s, pid in ids.items():
            if self._identities.get(s, pid) != pid:
                trace.hit("recover_identity")
                raise ProviderError(Failure.MALFORMED)
            for attempt in range(3):
                if attempt:
                    trace.hit("depth_retry")
                    await self.budgets.sleep(0.25 * attempt)
                body = await self.budgets.call(
                    Endpoint.DEPTH, partial(self.queries.depth, s, self.categories[s])
                )
                if (
                    not isinstance(body, dict)
                    or body.get("symbol") != s
                    or body.get("instrument_id") != pid
                ):
                    trace.hit("depth_identity")
                    raise ProviderError(Failure.MALFORMED)
                now = self.clock.utc_now_ns()
                try:
                    item = depth_observation(
                        s,
                        pid,
                        body,
                        now,
                        max_clock_uncertainty_ns=self.poller.policy.max_clock_uncertainty_ns,
                    )
                except (ValueError, TypeError):
                    reason = "depth_invalid"
                    if not body.get("bids") or not body.get("asks"):
                        reason = "depth_one_sided"
                    elif (
                        str(body.get("quote_time")).isascii()
                        and str(body.get("quote_time")).isdigit()
                        and len(str(body["quote_time"])) <= 16
                        and int(body["quote_time"]) * 1_000_000
                        > now + self.poller.policy.max_clock_uncertainty_ns
                    ):
                        reason = "depth_future"
                    trace.hit(reason)
                    continue
                # Depth quote_time is last BBO change, used only as recovery
                # identity context. Currency still requires subsequent MQTT.
                books[s] = item
                break
            else:
                raise ProviderError(Failure.INCOMPLETE)
        now = self.clock.utc_now_ns()
        trace.mark("recovery", now)
        self._identities, self._recovered = ids, books
        return ids

    def _reject(self, symbol: str, stamp: int, reason: str) -> None:
        trace = self.stream.journal.current
        recovered = self._recovered.get(symbol)
        if recovered and stamp < recovered.quote.timestamp_ns:
            trace.hit("before_snapshot")
            return
        if symbol not in self._bad:
            trace.hit("quality_block")
        self._bad.add(symbol)
        self.state.suppress(symbol, through_ns=stamp)
        self.changed.set()

    def _consume(self, item: Observation) -> bool:
        trace = self.stream.journal.current
        symbol = item.quote.symbol
        stamp = item.quote.timestamp_ns
        recovered = self._recovered.get(symbol)
        if recovered:
            a, b = recovered.quote, item.quote
            if stamp < a.timestamp_ns:
                trace.hit("before_snapshot")
                return False
            if stamp == a.timestamp_ns and a.model_dump(exclude={"data_quality"}) != b.model_dump(
                exclude={"data_quality"}
            ):
                trace.hit("snapshot_conflict")
                self._reject(symbol, stamp, "snapshot_conflict")
                return False
        if not self.state.synthetic and item.session != "RTH":
            trace.hit("off_session")
            self._reject(symbol, stamp, "off_session")
            return False
        if not self.state.synthetic and item.received_mono_ns is None:
            trace.hit("state_error")
            raise ProviderError(Failure.MALFORMED)
        # Owner-loop current sample only. Receipt stamps are not chronological peers.
        processing = ClockSample(self.clock.utc_now_ns(), self.clock.monotonic_ns())
        if not self.poller.continuity.observe(processing):
            self._clock_fault()
            return False
        if item.received_mono_ns is not None and not paired_elapsed_ok(
            ClockSample(item.received_ns, item.received_mono_ns),
            processing,
            max_discontinuity_ns=self.poller.policy.max_clock_discontinuity_ns,
        ):
            self._clock_fault()
            return False
        try:
            item = replace(item, available_ns=processing.utc_ns)
            outcome = self.state.put_quote(
                symbol,
                item,
                max_provider_event_lag_ns=self.poller.policy.max_provider_event_lag_ns,
                max_clock_uncertainty_ns=self.poller.policy.max_clock_uncertainty_ns,
            )
        except ValueError:
            trace.hit("state_error")
            raise ProviderError(Failure.MALFORMED) from None
        if outcome != Update.ACCEPTED:
            trace.hit(outcome.value)
            if outcome not in (Update.DUPLICATE, Update.OUT_OF_ORDER, Update.REOBSERVED):
                self._reject(symbol, stamp, outcome.value)
            return False
        trace.accepted(processing.utc_ns)
        if symbol in self._bad:
            self._bad.remove(symbol)
            trace.hit("quality_recovered")
        if recovered:
            del self._recovered[symbol]
            if not self._recovered:
                self._bars.set()
        if not self._recovered:
            self._poll.set()
        self.changed.set()
        return True

    def _invalidate(self) -> None:
        self.state.invalidate()
        self._recovered.clear()
        self._bad.clear()
        self.bar_coverage.clear()
        self._bars.set()
        self._needs_selection = True
        self._poll.set()
        self.changed.set()

    def _complete_books(self, now: int) -> bool:
        mono = self.clock.monotonic_ns()
        return (
            self.stream.ready
            and not self._recovered
            and all(
                self.state.latest(
                    s,
                    now,
                    self.poller.policy.max_observation_age_ns,
                    now_mono_ns=mono,
                )
                for s in self.config.tickers
            )
        )

    @property
    def status(self) -> Status:
        return self._status_at(self.clock.utc_now_ns())

    def _status_at(self, now: int) -> Status:
        status = self.transport_status
        # Candidate decision readiness uses observational validity, not quote-change.
        if status == Status.READY and not any(
            self.poller.pair(c, now, require_event_time_baseline=False)
            for c in self.poller.contracts.values()
        ):
            return Status.DEGRADED
        return status

    @property
    def transport_status(self) -> Status:
        if self._phase != Status.STARTING:
            return self._phase
        if (
            self._halt.is_set()
            or self.discovery_failure
            or self.stream.failure
            or self.stream.lifecycle.status == StreamStatus.READY
            and not self.stream.ready
        ):
            return Status.DEGRADED
        if not self.stream.ready or self.universe is None:
            return Status.STARTING
        if (
            self._recovered
            or self._needs_selection
            or self.poller.transport_failure
            or not self.admission.sustainable
        ):
            return Status.DEGRADED
        return Status.READY

    def _view_at(
        self,
        symbol: str,
        cutoff: ClockSample,
        *,
        event_time_baseline: bool,
    ) -> Snapshot | None:
        """Evaluate one symbol at an already-captured owner-loop cutoff."""
        c = self.poller.contracts.get(symbol)
        if self.transport_status != Status.READY or not c or self._admitted_ns > cutoff.utc_ns:
            return None
        pair = self.poller.pair(
            c,
            cutoff.utc_ns,
            require_event_time_baseline=event_time_baseline,
            now_mono_ns=cutoff.mono_ns,
        )
        if not pair:
            return None
        return Snapshot(
            cutoff.utc_ns,
            self.state.generation,
            self.stream.generation,
            self.poller.revision,
            c,
            *pair,
            self.state.synthetic,
            event_time_baseline,
        )

    def _view(
        self,
        symbol: str,
        cutoff_ns: int | None,
        *,
        event_time_baseline: bool,
    ) -> Snapshot | None:
        """Current-only public view. External cutoffs must match a fresh clock read."""
        sample = ClockSample(self.clock.utc_now_ns(), self.clock.monotonic_ns())
        if not self.poller.continuity.observe(sample):
            self._clock_fault()
            return None
        if cutoff_ns is not None and (type(cutoff_ns) is not int or cutoff_ns != sample.utc_ns):
            return None
        return self._view_at(symbol, sample, event_time_baseline=event_time_baseline)

    def measure(self) -> DualCoverage:
        """Atomic dual-mode sample: one paired cutoff, no external equality gate."""
        sample = ClockSample(self.clock.utc_now_ns(), self.clock.monotonic_ns())
        if not self.poller.continuity.observe(sample):
            self._clock_fault()
            return DualCoverage(sample.utc_ns, sample.mono_ns, (), (), False)
        observational = []
        event_time = []
        for symbol in self.poller.contracts:
            observed = self._view_at(symbol, sample, event_time_baseline=False)
            if observed:
                observational.append(observed)
            # Strict quote-change baseline retained for diagnostic comparison only.
            strict = self._view_at(symbol, sample, event_time_baseline=True)
            if strict:
                event_time.append(strict)
        return DualCoverage(
            sample.utc_ns,
            sample.mono_ns,
            tuple(observational),
            tuple(event_time),
            True,
        )

    async def atomic_sample_view(self, held_id: str | None) -> SampleView:
        """Coherent sample for other threads via ``run_coroutine_threadsafe``. No await inside."""
        return capture_sample_view(self, held_id, symbols=self.config.tickers)

    def discovery_aggregates(self) -> dict[str, object]:
        """Immutable owner-loop discovery snapshot. Call only on the runtime loop."""
        from optionsbeta.activation.discovery import recompute_current_screen_diagnostics

        poller = self.poller
        history = tuple(getattr(poller, "history", ()) or ())
        now_ns = self.clock.utc_now_ns()
        now_mono_ns = self.clock.monotonic_ns()
        cumulative = dict(self.search.diagnostics())
        current = recompute_current_screen_diagnostics(
            self, now_ns=now_ns, now_mono_ns=now_mono_ns
        )
        historical = dict(self.last_search_diagnostics or {})
        historical_epoch = historical.get("chain_epoch")
        if isinstance(historical_epoch, (tuple, list, dict)):
            historical = {}
        elif historical and int(historical_epoch or 0) not in {0, self.search.epoch_id}:
            historical = {}
        if historical:
            historical = {
                key: value
                for key, value in historical.items()
                if key not in {"membership_ids", "epoch"}
            }
            historical["historical"] = True
            historical["chain_epoch"] = int(historical.get("chain_epoch") or self.search.epoch_id)
        probe_symbols = {
            contract.option_symbol
            for contract in getattr(poller, "contracts", {}).values()
            if contract.instrument_id in self._probe_ids
        }
        probe_polls = sum(
            1
            for report in history
            if probe_symbols.intersection(getattr(report, "requested", ()) or ())
        )
        payload = dict(cumulative)
        payload["chain_epoch"] = self.search.epoch_id
        payload["current_snapshot"] = current["current_snapshot"]
        payload["current_screen_quotes"] = current["current_screen_quotes"]
        payload["current_status"] = current["status"]
        payload["current_reason"] = current["reason"]
        payload["passed"] = current["passed"]
        payload["selected"] = current["selected"]
        payload["eligible_not_selected"] = current["eligible_not_selected"]
        payload["capture_ns"] = now_ns
        payload["capture_mono_ns"] = now_mono_ns
        services = tuple(int(getattr(report, "service_ns", 0) or 0) for report in history)
        ordered = tuple(sorted(services))
        return {
            "aggregates_status": "current",
            "capture_ns": now_ns,
            "capture_mono_ns": now_mono_ns,
            "chain_epoch": self.search.epoch_id,
            "chain_contracts": 0 if self.universe is None else len(self.universe.contracts),
            "membership_generation": self.membership_generation,
            "membership_count": len(self.membership_ids),
            "monitoring": self.monitoring_state.dump_aggregates(
                ineligible_now=sum(
                    1
                    for instrument_id in self.membership_ids
                    if not bool(getattr(self.entry_verdicts.get(instrument_id), "eligible", False))
                ),
                now_ns=now_ns,
            ),
            "entry_ready_monitored": sum(
                1
                for instrument_id in self.membership_ids
                if bool(getattr(self.entry_verdicts.get(instrument_id), "eligible", False))
            ),
            "probe_count": len(self._probe_ids),
            "probe_coverage": dict(self.probe_coverage),
            "option_poll_count": len(history),
            "probe_polls": probe_polls,
            "normalized_adapter_rows": sum(int(getattr(report, "returned", 0) or 0) for report in history),
            "identity_validated_rows": sum(len(getattr(report, "received", ()) or ()) for report in history),
            "poll_retries": sum(max(0, int(getattr(report, "attempts", 1) or 1) - 1) for report in history),
            "quota_waits": int(getattr(self.budgets, "waits", 0) or 0),
            "service_latency_ns": {
                "count": len(ordered),
                "p50_ns": None if not ordered else ordered[max(0, (len(ordered) - 1) // 2)],
                "p95_ns": None
                if not ordered
                else ordered[min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1))))],
                "max_ns": None if not ordered else ordered[-1],
            },
            "poll_transport_failure": None
            if poller.transport_failure is None
            else str(getattr(poller.transport_failure, "value", poller.transport_failure)),
            "universe_failure": None
            if self.discovery_failure is None
            else str(getattr(self.discovery_failure, "value", self.discovery_failure)),
            "screening_abstention": self.screening_abstention,
            "search": payload,
            "current": current,
            "historical_screen": historical or None,
            "row_coverage_note": (
                "Coverage.returned is normalized adapter rows, not raw HTTP rows. "
                "Rejected batches are not claimed as raw provider coverage."
            ),
        }

    async def atomic_discovery_aggregates(self) -> dict[str, object]:
        """Coherent discovery aggregates for other threads. No await inside."""
        return self.discovery_aggregates()

    def snapshot(self, symbol: str, cutoff_ns: int | None = None) -> Snapshot | None:
        """Candidate decision view: observational freshness/skew. Not provider-confirmed as-of."""
        return self._view(symbol, cutoff_ns, event_time_baseline=False)

    def observational_view(self, symbol: str, cutoff_ns: int | None = None) -> Snapshot | None:
        """Alias of candidate observational validity. Explicit name for dual-metric reports."""
        return self._view(symbol, cutoff_ns, event_time_baseline=False)

    def strict_event_time_view(self, symbol: str, cutoff_ns: int | None = None) -> Snapshot | None:
        """Diagnostic-only original quote-change baseline. Not decision authority."""
        return self._view(symbol, cutoff_ns, event_time_baseline=True)

    def _clock_fault(self) -> None:
        """Host discontinuity: invalidate, fence in-flight work, force stream recovery."""
        self.stream.journal.current.hit("clock_discontinuity")
        self._invalidate()
        self.poller.continuity.reset()
        self.poller.transport_failure = Failure.UNAVAILABLE
        self.poller.revoke()
        reconnect = getattr(self.stream.transport, "request_reconnect", None)
        if reconnect is None:
            reconnect = getattr(self.stream.transport, "reconnect", None)
        if reconnect is not None:
            try:
                reconnect()
            except ProviderError:
                self.stream.failure = Failure.UNAVAILABLE
        else:
            self.stream.failure = Failure.UNAVAILABLE
        self.changed.set()

    def monitor(self, position: str | None) -> None:
        """One existing position by instrument ID. Never create an order."""
        if position is not None and position not in self._known and (
            not self.universe
            or not any(c.instrument_id == position for c in self.universe.contracts)
        ):
            self.unresolved_exposure = tuple(dict.fromkeys((*self.unresolved_exposure, position)))
            raise ValueError("unknown position")
        if (
            position is not None
            and self._frozen_bound
            and not self.dynamic_membership
            and not any(c.instrument_id == position for c in self._frozen)
        ):
            raise ValueError("position outside the frozen shortlist")
        self.position = position
        self._needs_selection = True
        self._select()
        self._poll.set()

    def _frozen_membership(self) -> tuple[OptionContract, ...]:
        """Exact frozen set re-verified against the current universe; held position first."""
        if self.universe is None:
            raise ProviderError(Failure.UNSUPPORTED)
        current = {c.instrument_id: c for c in self.universe.contracts}
        pinned = {item for item in (self.position, *self.pending_ids) if item}
        for c in self._frozen:
            listed = current.get(c.instrument_id)
            if (
                listed is None
                and self.dynamic_membership
                and c.instrument_id in pinned
                and self._known.get(c.instrument_id) == c
            ):
                listed = c
            if listed != c or self._known.get(c.instrument_id) != c:
                raise ProviderError(Failure.UNSUPPORTED)
            if not standard(c) or c.underlying not in self.config.tickers:
                raise ProviderError(Failure.MALFORMED)
            if not self.state.synthetic and (
                c.equity_terms is None
                or c.equity_terms.underlying_id != self._identities.get(c.underlying)
            ):
                raise ProviderError(Failure.MALFORMED)
        if (
            self.position is not None
            and not self.dynamic_membership
            and not any(c.instrument_id == self.position for c in self._frozen)
        ):
            raise ProviderError(Failure.UNSUPPORTED)
        held = tuple(c for c in self._frozen if c.instrument_id == self.position)
        return held + tuple(c for c in self._frozen if c.instrument_id != self.position)

    def _apply_membership(self, contracts: tuple[OptionContract, ...], now: int) -> bool:
        generation = self.state.generation
        previous_membership = self.membership_ids
        membership = tuple(contracts)
        if self.dynamic_membership and getattr(self.poller, "_busy", False) and self.poller.contracts:
            # An option snapshot request is in flight. Replacing the poll set now
            # changes the poll epoch and discards that response as obsolete.
            self._needs_selection = True
            return False
        self.membership_ids = tuple(c.instrument_id for c in membership)
        membership_changed = previous_membership != self.membership_ids
        if membership_changed:
            # Continuity is per monitored contract. Probe rotation must not reset
            # retained members, but a leave/re-admit is a new admission even when
            # the poll set is unchanged.
            self.membership_generation += 1
            previous_ids = set(previous_membership)
            current_ids = set(self.membership_ids)
            for instrument_id in previous_ids - current_ids:
                self.member_admission.pop(instrument_id, None)
            for instrument_id in self.membership_ids:
                if instrument_id not in previous_ids:
                    self.member_admission[instrument_id] = self.membership_generation
        polled = membership
        if self.dynamic_membership and self.universe is not None:
            probes = self._bounded_probe_contracts(membership)
            self._probe_ids = {c.instrument_id for c in probes}
            polled = tuple(dict.fromkeys((*membership, *probes)))
            # Held and pending instruments remain in the poll set, including when
            # the current chain listing no longer contains a previously known contract.
            pinned = tuple(
                dict.fromkeys(item for item in (self.position, *self.pending_ids) if item)
            )
            missing_pinned = []
            for instrument_id in reversed(pinned):
                if any(c.instrument_id == instrument_id for c in polled):
                    continue
                known = self._known.get(instrument_id)
                if known is None:
                    missing_pinned.append(instrument_id)
                    continue
                polled = (known, *polled)
            self.unresolved_exposure = tuple(missing_pinned)
            # Bound poll load to one snapshot batch.
            batch = max(1, min(20, int(self.poller.policy.batch), self.state.capacity - len(self.config.tickers)))
            if len(polled) > batch:
                keep = set(pinned) | set(self.membership_ids)
                polled = tuple(
                    [c for c in polled if c.instrument_id in keep]
                    + [c for c in polled if c.instrument_id not in keep]
                )[:batch]
        else:
            self._probe_ids = set()
        probe_only = (
            self.dynamic_membership
            and previous_membership == self.membership_ids
            and bool(self.poller.contracts)
            and bool(polled)
        )
        self.state.replace(self.config.tickers, polled, bump_generation=not probe_only)
        self.poller.replace(polled, self.position, bump_revision=not probe_only)
        self._needs_selection = False
        if membership_changed or (not probe_only and generation != self.state.generation):
            self._admitted_ns = now
        pending = getattr(self, "_pending_monitoring_state", None)
        if pending is not None:
            # Monitoring counters commit with the actual membership transition.
            self.monitoring_state = pending
            self._pending_monitoring_state = None
        return True

    def _underlying_book(self, now: int, mono: int) -> tuple[object, object]:
        item = self.state.latest(
            "AAPL",
            now,
            self.poller.policy.max_observation_age_ns,
            now_mono_ns=mono,
        )
        if item is None:
            return None, None
        return item.quote.bid, item.quote.ask

    def _bounded_probe_contracts(self, membership: tuple[OptionContract, ...]) -> tuple[OptionContract, ...]:
        """Unique-first discovery probes. Membership, held, and pending keep batch priority.

        Polling stays within one snapshot batch (policy.batch, at most 20). Probe
        rotation does not change monitored membership identity.
        """
        if self.universe is None:
            return ()
        self.search.bind_chain(self.universe.contracts)
        reserved = tuple(
            dict.fromkeys(
                (
                    *(c.instrument_id for c in membership),
                    *(item for item in (self.position, *self.pending_ids) if item),
                )
            )
        )
        limit = max(0, min(20, int(self.poller.policy.batch)) - len(reserved))
        now = self.clock.utc_now_ns()
        mono = self.clock.monotonic_ns()
        spot_bid, spot_ask = self._underlying_book(now, mono)
        cash = getattr(self, "screening_cash", None)
        fees = getattr(self, "screening_fees", None)
        if cash is not None:
            from decimal import Decimal

            self.search.rank(
                spot_bid=None if spot_bid is None else Decimal(str(spot_bid)),
                spot_ask=None if spot_ask is None else Decimal(str(spot_ask)),
                cash=Decimal(str(cash)),
                fees=fees,
            )
        chosen = self.search.select_probes(reserved_ids=reserved, limit=limit)
        self._held_probes = chosen
        candidates = [
            c
            for c in self.universe.contracts
            if c.instrument_id not in set(reserved) and c.underlying == "AAPL"
        ]
        self.probe_coverage = {
            "candidates": len(candidates),
            "probed": len(chosen),
            "expiries": len({c.expiration_timestamp_ns for c in chosen}),
            "poll_budget": min(20, int(self.poller.policy.batch)),
            "unique_attempted": self.search.unique_attempted,
            "unique_returned": self.search.unique_returned,
            "not_yet_queried": self.search.diagnostics()["not_yet_queried"],
        }
        return chosen

    def note_option_poll(self, report: object) -> None:
        requested = tuple(getattr(report, "requested", ()) or ())
        received = tuple(getattr(report, "received", ()) or ())
        usable = tuple(getattr(report, "usable", ()) or ())
        failure = getattr(report, "failure", None)
        self.search.note_poll(
            requested_symbols=requested,
            received_symbols=received,
            usable_symbols=usable,
            now_ns=self.clock.utc_now_ns(),
            rows_received=int(getattr(report, "returned", len(received)) or 0),
            service_ns=getattr(report, "service_ns", None),
            attempts=int(getattr(report, "attempts", 1) or 1),
            outcomes=tuple(getattr(report, "outcomes", ()) or ()),
            batch_rejected=str(getattr(failure, "value", failure) or "")
            not in {"", "incomplete"},
        )

    def enable_dynamic_membership(self) -> None:
        """Allow screened replacement of the initial membership on the owner loop."""
        self.dynamic_membership = True
        self._needs_selection = True
        self._select()

    def bind_frozen_shortlist(self, contracts: tuple[OptionContract, ...]) -> None:
        """Pin polling/state membership to exactly the frozen contracts. Never widened."""
        ids = tuple(c.instrument_id for c in contracts)
        if not contracts or len(set(ids)) != len(ids) or len(contracts) > self.shortlist:
            raise ValueError("invalid frozen shortlist")
        if (
            self._frozen_bound
            and not self.dynamic_membership
            and ids != tuple(c.instrument_id for c in self._frozen)
        ):
            raise ValueError("frozen shortlist is already bound to different contracts")
        previous = (self._frozen_bound, self._frozen)
        self._frozen_bound, self._frozen = True, tuple(contracts)
        try:
            ordered = self._frozen_membership()
        except ProviderError:
            self._frozen_bound, self._frozen = previous
            raise ValueError("frozen shortlist is not admissible in the discovered universe") from None
        now = self.clock.utc_now_ns()
        self.admission = self._frozen_admission(len(ordered))
        self.excluded_capacity = 0
        self._apply_membership(ordered, now)
        self.changed.set()
        self._poll.set()

    def _frozen_admission(self, count: int) -> Admission:
        plan = self.poller.admission(self.shortlist, self.position is not None)
        # A frozen set that cannot be polled in full is degraded, never truncated.
        return plan if plan.limit >= count else replace(plan, sustainable=False)

    def _select(self) -> None:
        if not self.universe or not self._complete_books(self.clock.utc_now_ns()):
            return
        if self._frozen_bound and not self.dynamic_membership:
            contracts = self._frozen_membership()
            self.admission = self._frozen_admission(len(contracts))
            self.excluded_capacity = 0
            self._apply_membership(contracts, self.clock.utc_now_ns())
            return
        now = self.clock.utc_now_ns()
        mono = self.clock.monotonic_ns()
        spots = {}
        underlying_obs: dict[str, int] = {}
        for s in self.config.tickers:
            item = self.state.latest(
                s,
                now,
                self.poller.policy.max_observation_age_ns,
                now_mono_ns=mono,
            )
            if item:
                spots[s] = item.quote.bid
                obs = item.available_ns if item.available_ns is not None else item.received_ns
                underlying_obs[s] = int(obs)
        if len(spots) != len(self.config.tickers):
            return
        self.admission = self.poller.admission(self.shortlist, self.position is not None)
        if self._frozen_bound:
            from optionsbeta.activation.scope import MAX_MONITORED_CONTRACTS

            self.admission = replace(self.admission, limit=min(self.admission.limit, MAX_MONITORED_CONTRACTS))
        contracts = self._screened_or_nearest(spots, underlying_obs, now=now, mono=mono)
        if not self.state.synthetic:
            for c in contracts:
                if (
                    c.equity_terms is None
                    or c.equity_terms.underlying_id != self._identities[c.underlying]
                ):
                    raise ProviderError(Failure.MALFORMED)
        if self.dynamic_membership:
            pinned_ids = tuple(dict.fromkeys(item for item in (self.position, *self.pending_ids) if item))
            pinned_contracts = tuple(
                self._known[item]
                for item in pinned_ids
                if item in self._known and not any(c.instrument_id == item for c in contracts)
            )
            contracts = (*pinned_contracts, *contracts)
            from optionsbeta.activation.scope import MAX_MONITORED_CONTRACTS

            contracts = contracts[:MAX_MONITORED_CONTRACTS]
        self.excluded_capacity = len(self.universe.contracts) - len(contracts)
        applied = self._apply_membership(contracts, now)
        if not applied:
            # Keep the last committed monitoring state until the in-flight poll finishes.
            self._pending_monitoring_state = None
        if applied and self.dynamic_membership and contracts:
            self._frozen = tuple(contracts)

    def refresh_entry_verdicts(self, *, now: int | None = None, mono: int | None = None) -> None:
        """Recompute current full-screen verdicts from authoritative books on the owner loop."""
        from decimal import Decimal

        from optionsbeta.activation.monitoring import entry_verdict
        from optionsbeta.activation.screening import ScreeningThresholds, observational_screen_quote

        if not getattr(self, "dynamic_membership", False):
            return
        now_ns = self.clock.utc_now_ns() if now is None else int(now)
        mono_ns = self.clock.monotonic_ns() if mono is None else int(mono)
        cash = getattr(self, "screening_cash", None)
        fees = getattr(self, "screening_fees", None)
        policy = self.poller.policy
        spots: dict[str, object] = {}
        underlying_obs: dict[str, int] = {}
        for symbol in self.config.tickers:
            item = self.state.latest(
                symbol,
                now_ns,
                policy.max_observation_age_ns,
                now_mono_ns=mono_ns,
            )
            if item:
                spots[symbol] = item.quote.bid
                obs = item.available_ns if item.available_ns is not None else item.received_ns
                underlying_obs[symbol] = int(obs)
        verdicts: dict[str, object] = {}
        members = tuple(
            dict.fromkeys(
                (
                    *tuple(getattr(self, "membership_ids", ()) or ()),
                    *(item for item in (self.position, *tuple(getattr(self, "pending_ids", ()) or ())) if item),
                )
            )
        )
        known = getattr(self, "_known", {}) or {}
        universe = () if self.universe is None else self.universe.contracts
        by_id = {item.instrument_id: item for item in universe}
        by_id.update(known)
        for instrument_id in members:
            contract = by_id.get(instrument_id)
            if contract is None:
                continue
            item = self.state.latest(
                instrument_id,
                now_ns,
                policy.max_observation_age_ns,
                now_mono_ns=mono_ns,
            )
            quote = None
            if item is not None:
                quote = observational_screen_quote(
                    item,
                    spot=Decimal(str(spots[contract.underlying])) if contract.underlying in spots else None,
                    now_ns=now_ns,
                    underlying_obs_ns=underlying_obs.get(contract.underlying),
                )
            if cash is None or fees is None:
                from optionsbeta.activation.monitoring import EntryVerdict

                verdicts[instrument_id] = EntryVerdict(
                    instrument_id, False, ("verified_fees_or_remaining_cash_unavailable",)
                )
                continue
            verdicts[instrument_id] = entry_verdict(
                contract,
                quote,
                now_ns=now_ns,
                cash=Decimal(str(cash)),
                fees=fees,
                thresholds=ScreeningThresholds(max_monitored=min(self.admission.limit, 5)),
            )
        self.entry_verdicts = verdicts

    def _screened_or_nearest(
        self,
        spots: Mapping[str, object],
        underlying_obs: Mapping[str, int],
        *,
        now: int,
        mono: int,
    ) -> tuple[OptionContract, ...]:
        """Prefer deterministic screening when option BBOs exist; never force nearest on zero admits."""
        from decimal import Decimal

        from optionsbeta.activation.scope import MIN_READY_FOR_ENTRY
        from optionsbeta.activation.screening import (
            ScreeningThresholds,
            observational_screen_quote,
            screen_membership,
        )

        assert self.universe is not None
        from optionsbeta.activation.scope import UNDERLYING

        # Screening is AAPL-rule scoped. Synthetic multi-ticker sims keep nearest-strike.
        if not any(c.underlying == UNDERLYING for c in self.universe.contracts):
            return self.universe.shortlist(spots, self.admission.limit, self.position)
        policy = self.poller.policy
        quotes = {}
        for contract in self.universe.contracts:
            item = self.state.latest(
                contract.instrument_id,
                now,
                policy.max_observation_age_ns,
                now_mono_ns=mono,
            )
            if item is None:
                continue
            built = observational_screen_quote(
                item,
                spot=Decimal(str(spots[contract.underlying])) if contract.underlying in spots else None,
                now_ns=now,
                underlying_obs_ns=underlying_obs.get(contract.underlying),
            )
            if built is not None:
                quotes[contract.instrument_id] = built
        held_ids = () if self.position is None else (self.position,)
        pending_ids = tuple(
            item for item in tuple(getattr(self, "pending_ids", ()) or ()) if item not in held_ids
        )
        probes = set(getattr(self, "_probe_ids", ()) or ())
        prior = tuple(getattr(self, "membership_ids", ()) or ()) or tuple(
            item for item in self.poller.contracts if item not in probes
        )
        from optionsbeta.activation.scope import MAX_MONITORED_CONTRACTS

        capacity = min(self.admission.limit, MAX_MONITORED_CONTRACTS)
        dynamic = bool(getattr(self, "dynamic_membership", False))
        cash = getattr(self, "screening_cash", None)
        fees = getattr(self, "screening_fees", None)
        if dynamic and (fees is None or cash is None) and (quotes or prior):
            self.screening_abstention = "verified fees or remaining cash unavailable; screening abstains"
            pinned = tuple(dict.fromkeys((*held_ids, *pending_ids, *prior)))
            if pinned:
                return tuple(self._known[i] for i in pinned if i in self._known)
            return ()
        if cash is None:
            cash = Decimal("100.00")
        if dynamic:
            from optionsbeta.activation.monitoring import MonitoringState, select_monitored_membership

            identities = getattr(self, "_identities", {}) or {}
            committed = getattr(self, "monitoring_state", None) or MonitoringState()
            selected, policy, verdicts = select_monitored_membership(
                self.universe.contracts,
                quotes,
                now_ns=now,
                cash=Decimal(str(cash)),
                fees=fees,
                prior_ids=prior,
                held_ids=held_ids,
                pending_ids=pending_ids,
                known=getattr(self, "_known", {}),
                state=committed.copy(),
                expected_underlying_id=identities.get("AAPL"),
                authorized_deadline_ns=getattr(self, "authorized_deadline_ns", None),
                thresholds=ScreeningThresholds(max_monitored=capacity),
                capacity=capacity,
            )
            self._pending_monitoring_state = policy
            self.entry_verdicts = verdicts
            if selected:
                ineligible = [
                    item.instrument_id
                    for item in selected
                    if not bool(getattr(verdicts.get(item.instrument_id), "eligible", False))
                ]
                self.screening_abstention = (
                    None
                    if not ineligible
                    else "retained monitored members are not currently entry-eligible"
                )
                return selected
            self.screening_abstention = "deterministic screening admitted zero trade-ready contracts; abstain"
            pinned = tuple(dict.fromkeys((*held_ids, *pending_ids)))
            if pinned:
                held = tuple(self._known[i] for i in pinned if i in self._known)
                if held:
                    return held
            return ()
        if len(quotes) >= MIN_READY_FOR_ENTRY:
            result = screen_membership(
                self.universe.contracts,
                quotes,
                now_ns=now,
                cash=Decimal(str(cash)),
                thresholds=ScreeningThresholds(max_monitored=capacity),
                held_ids=held_ids,
                pending_ids=pending_ids,
                prior_monitored=prior,
                fees=fees,
            )
            selected = tuple(item.contract for item in result.admitted)
            if selected:
                self.screening_abstention = None
                return selected
            self.screening_abstention = "deterministic screening admitted zero trade-ready contracts; abstain"
            # Quotes were present but none admitted: keep held/pending only — no nearest-strike force.
            pinned = tuple(dict.fromkeys((*held_ids, *pending_ids)))
            if pinned:
                held = tuple(self._known[i] for i in pinned if i in self._known)
                if held:
                    return held
            return ()
        return self.universe.shortlist(spots, self.admission.limit, self.position)

    async def _discover(self) -> None:
        while True:
            self._refresh.clear()
            try:
                result = await self.discovery.refresh(self.clock.utc_now_ns())
                for c in result.contracts:
                    if (
                        self._known.get(c.instrument_id, c) != c
                        or self._by_symbol.get(c.option_symbol, c.instrument_id) != c.instrument_id
                    ):
                        raise ProviderError(Failure.MALFORMED)
                if len(self._known.keys() | {c.instrument_id for c in result.contracts}) > 25000:
                    raise ProviderError(Failure.OVERLOAD)
                for c in result.contracts:
                    self._known[c.instrument_id] = c
                    self._by_symbol[c.option_symbol] = c.instrument_id
                if (
                    self.position
                    and not any(c.instrument_id == self.position for c in result.contracts)
                    and self.position not in self._known
                ):
                    self.unresolved_exposure = tuple(
                        dict.fromkeys((*self.unresolved_exposure, self.position))
                    )
                    raise ProviderError(Failure.UNSUPPORTED)
                self.universe = result
                self.search.bind_chain(result.contracts)
                if self.universe_ready_mono_ns is None:
                    self.universe_ready_mono_ns = self.clock.monotonic_ns()
                    self.chain_ready_ns = self.clock.utc_now_ns()
                self._needs_selection = True
                self.discovery_failure = None
                self._select()
            except (ProviderError, ValueError) as exc:
                self.discovery_failure = (
                    exc.kind if isinstance(exc, ProviderError) else Failure.MALFORMED
                )
                self.universe = None
                self.poller.revoke()
                if self.position:
                    monitored = tuple(
                        c
                        for c in self.poller.contracts.values()
                        if c.instrument_id == self.position
                    )
                    if monitored:
                        self.poller.replace(monitored, self.position)
            self.changed.set()
            self._poll.set()
            await self._wait(self._refresh, self.refresh_seconds)

    @staticmethod
    async def _wait(event: asyncio.Event, seconds: float | None) -> None:
        try:
            async with asyncio.timeout(seconds):
                await event.wait()
        except TimeoutError:
            return  # scheduled refresh or next polling deadline

    async def _poll_loop(self) -> None:
        while True:
            self._poll.clear()
            if not self.stream.ready or self._recovered:
                await self._poll.wait()
                continue
            if (
                self._needs_selection
                and self.universe
                and self._complete_books(self.clock.utc_now_ns())
            ):
                self._select()
            if self.universe is None and not self.position:
                await self._poll.wait()
                continue
            report = await self.poller.step()
            if report:
                failure = getattr(report, "failure", None)
                if str(getattr(failure, "value", failure) or "") != "obsolete":
                    self.note_option_poll(report)
            if report and self.dynamic_membership:
                # Re-screen after new observations, including bounded chain probes.
                self._needs_selection = True
            if report:
                plan = (
                    self._frozen_admission(len(self._frozen))
                    if self._frozen_bound
                    else self.poller.admission(self.shortlist, self.position is not None)
                )
                if (
                    plan.limit != self.admission.limit
                    or plan.sustainable != self.admission.sustainable
                ):
                    self._needs_selection = True
                    self._select()
                else:
                    self.admission = plan
                self.changed.set()
            delay = self.poller.scheduler.delay_ns(self.clock.monotonic_ns())
            if delay == 0:
                await asyncio.sleep(0)  # yield between nonempty batches
            else:
                await self._wait(self._poll, None if delay is None else delay / SECOND)

    def candles(self, symbol: str) -> tuple[CandleObservation, ...]:
        """Session-aware contiguous complete tail through the latest closed RTH minute.

        In session this requires a ready stream. Out of session only a verified
        historical bootstrap is served, so the underlying can warm before the open.
        """
        now = self.clock.utc_now_ns()
        coverage = self.bar_coverage.get(symbol)
        if self._halt.is_set() or not coverage or coverage.failure:
            return ()
        if in_session(now):
            if not self.stream.ready:
                return ()
        elif coverage.source != HISTORICAL_BOOTSTRAP:
            return ()
        bars = self.state.bar_history(symbol, now)
        return bars if bars and bars[-1].candle.end_ns == last_rth_minute_end(now) else ()

    async def _resolve_identity(self, symbol: str) -> str:
        known = self._identities.get(symbol)
        if known:
            return known
        rows = await self.budgets.call(
            Endpoint.STOCKS, partial(self.queries.stocks, (symbol,), self.categories[symbol])
        )
        try:
            return snapshot_ids((symbol,), rows)[symbol]
        except (KeyError, TypeError, ValueError):
            raise ProviderError(Failure.MALFORMED) from None

    async def bootstrap_underlying_context(self, symbol: str, *, context_bars: int = 256) -> BarCoverage:
        """Seed trailing RTH M1 context from Webull history. Await on the runtime loop only.

        Underlying only: option history is trade OHLCV (no IV, bid/ask or mid),
        so option series keep the same-session live warmup. Idempotent while a
        healthy coverage already holds ``context_bars``.
        """
        if symbol not in self.categories:
            raise ValueError("unknown bootstrap symbol")
        if not 1 <= context_bars <= self.state.candle_capacity:
            raise ValueError("context_bars must fit the candle capacity")
        self._bootstrap[symbol] = context_bars
        async with self._bar_lock:
            current = self.bar_coverage.get(symbol)
            if current and not current.failure and current.context >= context_bars:
                return current
            try:
                pid = await self._resolve_identity(symbol)
            except ProviderError as exc:
                report = BarCoverage(context_bars, 0, context_bars, exc.kind, HISTORICAL_BOOTSTRAP)
            else:
                report = await self.ingestor.bootstrap_context(
                    symbol, self.categories[symbol], pid, context_bars=context_bars
                )
            self.bar_coverage[symbol] = report
            self.changed.set()
            return report

    async def _bar_loop(self) -> None:
        while True:
            self._bars.clear()
            now = self.clock.utc_now_ns()
            live = in_session(now)
            if self.stream.ready and not self._recovered and live:
                generation = self.stream.generation
                for symbol, category in self.categories.items():
                    async with self._bar_lock:
                        report = await self.ingestor.refresh(symbol, category, self._identities[symbol])
                    if not self.stream.ready or self.stream.generation != generation:
                        break
                    self.bar_coverage[symbol] = report
                    self.changed.set()
            elif not live:
                # Invalidation clears bootstrap context; reseed at most once per minute out of session.
                for symbol, bars in tuple(self._bootstrap.items()):
                    current = self.bar_coverage.get(symbol)
                    if current is None or current.failure:
                        await self.bootstrap_underlying_context(symbol, context_bars=bars)
            next_minute = (MINUTE - self.clock.utc_now_ns() % MINUTE) / SECOND + 1
            retry = live and any(r.failure for r in self.bar_coverage.values())
            await self._wait(self._bars, min(10, next_minute) if retry else next_minute)

    def refresh(self) -> None:
        self._refresh.set()

    def stop(self) -> None:
        self._halt.set()

    async def run(self) -> None:
        if self._used:
            raise RuntimeError("construct a fresh runtime")
        self._used = True
        self._phase = Status.STARTING
        try:
            async with asyncio.TaskGroup() as group:
                warm = group.create_task(self.budgets.warmup())
                stop = group.create_task(self._halt.wait())
                await asyncio.wait((warm, stop), return_when=asyncio.FIRST_COMPLETED)
                if self._halt.is_set():
                    warm.cancel()
                    return
                workers = (
                    group.create_task(self.stream.run()),
                    *(() if self.staged else (group.create_task(self._discover()),)),
                    group.create_task(self._poll_loop()),
                    group.create_task(self._bar_loop()),
                )
                await stop
                for worker in workers:
                    worker.cancel()
        except Exception:
            self._phase = Status.FAILED
            raise
        finally:
            self._invalidate()
            if self._phase != Status.FAILED:
                self._phase = Status.STOPPED
            try:
                async with asyncio.timeout(10):
                    await self.queries.close()
            except Exception:
                self._phase = Status.FAILED
                raise
