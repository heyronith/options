"""One outstanding option batch. Backlog is the bounded set of due symbols."""

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass

from optionsbeta.broker.base import ReadOnlyMarketDataBroker
from optionsbeta.broker.webull_read_only import IncompleteSnapshotBatchError
from optionsbeta.core.schemas import OptionContract, OptionQuote

from .rate_limit import SECOND, Budgets, Endpoint
from .scheduler import Candidate, PollScheduler, Priority
from .sdk import Failure, ProviderError
from .sessions import same_session
from .state import MarketState, Observation, Update
from .temporal import (
    ClockSample,
    ContinuityGuard,
    TemporalPolicy,
    observation_skew_ns,
    paired_elapsed_ok,
    quote_change_skew_ns,
)


@dataclass(frozen=True, slots=True)
class Policy:
    position_ns: int = SECOND // 2
    liquid_ns: int = SECOND
    other_ns: int = 3 * SECOND // 2
    max_observation_age_ns: int = 2 * SECOND
    max_observation_skew_ns: int = SECOND
    max_quote_change_age_ns: int = 2 * SECOND
    max_quote_change_skew_ns: int = SECOND
    max_provider_event_lag_ns: int = 2 * SECOND
    max_clock_discontinuity_ns: int = TemporalPolicy().max_clock_discontinuity_ns
    max_clock_uncertainty_ns: int = TemporalPolicy().max_clock_uncertainty_ns
    batch: int = 20
    retries: int = 1

    def __post_init__(self) -> None:
        if (
            not 0 < self.position_ns <= self.liquid_ns <= self.other_ns
            or not 1 <= self.batch <= 20
            or not 0 <= self.retries <= 3
        ):
            raise ValueError("invalid polling policy")
        TemporalPolicy(
            max_observation_age_ns=self.max_observation_age_ns,
            max_observation_skew_ns=self.max_observation_skew_ns,
            max_quote_change_age_ns=self.max_quote_change_age_ns,
            max_quote_change_skew_ns=self.max_quote_change_skew_ns,
            max_provider_event_lag_ns=self.max_provider_event_lag_ns,
            max_clock_discontinuity_ns=self.max_clock_discontinuity_ns,
            max_clock_uncertainty_ns=self.max_clock_uncertainty_ns,
        )


@dataclass(frozen=True, slots=True)
class Coverage:
    requested: tuple[str, ...]
    received: tuple[str, ...]
    usable: tuple[str, ...]
    failure: Failure | None
    attempts: int
    processing_ns: int
    backlog: int
    ages_ns: tuple[int, ...]
    stock_ages_ns: tuple[int, ...]
    service_ns: int
    returned: int
    outcomes: tuple[str, ...]
    skews_ns: tuple[int, ...]
    observation_ages_ns: tuple[int, ...] = ()
    quote_change_ages_ns: tuple[int, ...] = ()
    observation_skews_ns: tuple[int, ...] = ()
    quote_change_skews_ns: tuple[int, ...] = ()
    event_time_baseline: tuple[str, ...] = ()

    @property
    def missing(self) -> tuple[str, ...]:
        return tuple(s for s in self.requested if s not in self.received)


@dataclass(frozen=True, slots=True)
class Admission:
    limit: int
    slot_ns: int
    sustainable: bool


DEFAULT_POLICY = Policy()


class Poller:
    def __init__(
        self,
        broker: ReadOnlyMarketDataBroker,
        budgets: Budgets,
        state: MarketState,
        policy: Policy = DEFAULT_POLICY,
    ):
        self.broker, self.budgets, self.state, self.policy = broker, budgets, state, policy
        self.clock = budgets.clock
        self.blocked = lambda symbol: False
        self.scheduler = PollScheduler(state.capacity)
        self.history: deque[Coverage] = deque(maxlen=640)
        self.contracts: dict[str, OptionContract] = {}
        self.failed: set[str] = set()
        self.position: str | None = None
        self.revision = 0
        self.poll_epoch = 0
        self._busy = False
        self.transport_failure: Failure | None = None
        self._service: deque[int] = deque(maxlen=32)
        self.continuity = ContinuityGuard(policy.max_clock_discontinuity_ns)
        self.on_clock_fault: Callable[[], None] | None = None

    def admission(self, requested: int, position: bool) -> Admission:
        """Worst-case liquid demand, reserve a seat per batch and one spare
        dispatch per cycle when possible. Never admit a second batch on
        best-effort configurations whose cadence cannot be sustained.
        """
        p = self.policy
        slot = max(self.budgets.spacing_ns, max(self._service, default=0))
        cycles = min(p.liquid_ns, p.max_observation_age_ns) // slot
        sustainable = cycles > 0 and (not position or slot <= p.position_ns)
        if not sustainable:
            return Admission(min(requested, 1 if position else p.batch), slot, False)
        if p.batch == 1 and position:
            return Admission(1, slot, True)
        slots = max(1, cycles - 1)
        limit = slots * max(1, p.batch - 1) + int(position)
        return Admission(min(requested, limit), slot, True)

    def _candidate(self, c: OptionContract, now: int) -> Candidate:
        p = self.policy
        mono = self.clock.monotonic_ns()
        if self.position == c.instrument_id:
            return Candidate(c.option_symbol, Priority.POSITION, p.position_ns)
        stock = self.state.latest(
            c.underlying, now, p.max_observation_age_ns, now_mono_ns=mono
        )
        opt = self.state.latest(
            c.instrument_id, now, p.max_observation_age_ns, now_mono_ns=mono
        )
        near = stock and abs(c.strike - stock.quote.bid) * 20 <= stock.quote.bid
        deep = (
            opt
            and min(opt.quote.bid_size, opt.quote.ask_size) >= 5
            and (opt.quote.ask - opt.quote.bid) * 10 <= opt.quote.ask
        )
        if near or deep:
            return Candidate(c.option_symbol, Priority.LIQUID, p.liquid_ns)
        return Candidate(c.option_symbol, Priority.OTHER, p.other_ns)

    def replace(
        self,
        contracts: tuple[OptionContract, ...],
        position: str | None = None,
        *,
        bump_revision: bool = True,
    ) -> None:
        new = {c.option_symbol: c for c in contracts}
        if len(new) != len(contracts) or len(new) > self.state.capacity:
            raise ValueError("invalid polling universe")
        if position and not any(c.instrument_id == position for c in contracts):
            raise ValueError("position missing from shortlist")
        if new != self.contracts or position != self.position:
            self.poll_epoch += 1
            if bump_revision:
                self.revision += 1
        self.contracts, self.position = new, position
        self.failed.intersection_update(new)
        self.adapt()

    def revoke(self) -> None:
        """Fence delayed batches even when a later discovery returns the same IDs."""
        self.revision += 1
        self.poll_epoch += 1
        for contract in self.contracts.values():
            self.state.suppress(contract.instrument_id)
        self.scheduler.replace(())

    def adapt(self) -> None:
        now = self.clock.utc_now_ns()
        self.scheduler.replace(tuple(self._candidate(c, now) for c in self.contracts.values()))

    def _sample(self) -> ClockSample | None:
        sample = ClockSample(self.clock.utc_now_ns(), self.clock.monotonic_ns())
        if not self.continuity.observe(sample):
            if self.on_clock_fault:
                self.on_clock_fault()
            return None
        return sample

    def pair(
        self,
        c: OptionContract,
        now: int,
        *,
        require_event_time_baseline: bool = False,
        now_mono_ns: int | None = None,
    ) -> tuple[Observation, Observation] | None:
        if self.blocked(c.underlying):
            return None
        p = self.policy
        mono = self.clock.monotonic_ns() if now_mono_ns is None else now_mono_ns
        pair = self.state.synchronized(
            c.underlying,
            c.instrument_id,
            now_ns=now,
            max_observation_age_ns=p.max_observation_age_ns,
            max_observation_skew_ns=p.max_observation_skew_ns,
            require_event_time_baseline=require_event_time_baseline,
            max_quote_change_age_ns=p.max_quote_change_age_ns,
            max_quote_change_skew_ns=p.max_quote_change_skew_ns,
            now_mono_ns=mono,
        )

        if pair and not self.state.synthetic:
            terms = c.equity_terms
            stamps = (
                pair[0].quote.timestamp_ns,
                pair[1].quote.timestamp_ns,
                pair[0].retrieval_ns,
                pair[1].retrieval_ns,
            )
            if (
                not terms
                or now < terms.effective_ns
                or now >= c.decision_end_ns
                or pair[0].provider_id != terms.underlying_id
                or pair[0].session != "RTH"
                or not same_session(now, *stamps)
            ):
                return None
        return pair

    async def step(self) -> Coverage | None:
        if self._busy:
            raise ProviderError(Failure.OVERLOAD)
        self._busy = True
        try:
            return await self._step()
        finally:
            self._busy = False

    async def _step(self) -> Coverage | None:
        symbols = self.scheduler.due(self.clock.monotonic_ns(), batch_size=self.policy.batch)
        if not symbols:
            return None
        tag = self.state.generation, self.poll_epoch

        def current() -> bool:
            return tag == (self.state.generation, self.poll_epoch)

        dispatch = None
        request: ClockSample | None = None

        async def send() -> tuple[OptionQuote, ...]:
            if not current():
                raise ProviderError(Failure.OBSOLETE)
            nonlocal symbols, dispatch, request
            if attempts == 1:
                symbols = self.scheduler.due(
                    self.clock.monotonic_ns(), batch_size=self.policy.batch
                )
                if not symbols:
                    raise ProviderError(Failure.OBSOLETE)
                self.scheduler.mark_attempt(symbols, self.clock.monotonic_ns())
            # Stamp after quota wait: actual attempt start, not scheduling intent.
            dispatch = self.clock.monotonic_ns()
            request = self._sample()
            if request is None:
                raise ProviderError(Failure.UNAVAILABLE)
            return await self.broker.get_option_snapshots(symbols)

        rows: tuple[OptionQuote, ...] = ()
        failure = None
        for attempts in range(1, self.policy.retries + 2):
            try:
                rows = await self.budgets.call(Endpoint.OPTIONS, send)
                break
            except IncompleteSnapshotBatchError as exc:
                rows = exc.quotes
                failure = Failure.INCOMPLETE
                break
            except ProviderError as exc:
                if current() and exc.kind != Failure.OBSOLETE:
                    self.transport_failure = exc.kind
                    self.failed.update(symbols)
                    for symbol in symbols:
                        self.state.suppress(self.contracts[symbol].instrument_id)
                if (
                    attempts <= self.policy.retries
                    and current()
                    and exc.kind in (Failure.TIMEOUT, Failure.NETWORK, Failure.UNAVAILABLE)
                ):
                    await self.budgets.sleep(0.1 * 2 ** (attempts - 1))
                    continue
                failure = exc.kind
                break
        start = self.clock.monotonic_ns()
        receipt = self._sample()
        if receipt is None:
            failure = Failure.UNAVAILABLE
        now = receipt.utc_ns if receipt else self.clock.utc_now_ns()
        received: list[str] = []
        usable: list[str] = []
        event_time: list[str] = []
        ages = []
        stock_ages = []
        outcomes = []
        skews = []
        observation_ages: list[int] = []
        quote_change_ages: list[int] = []
        observation_skews: list[int] = []
        quote_change_skews: list[int] = []
        if not current() or failure == Failure.OBSOLETE:
            failure = Failure.OBSOLETE
        elif (
            receipt is None
            or request is None
            or not paired_elapsed_ok(
                request,
                receipt,
                max_discontinuity_ns=self.policy.max_clock_discontinuity_ns,
            )
        ):
            failure = Failure.UNAVAILABLE
            if self.on_clock_fault:
                self.on_clock_fault()
        else:
            for row in rows:
                if (
                    not isinstance(row, OptionQuote)
                    or row.symbol not in symbols
                    or row.symbol in received
                    or row.instrument_id != self.contracts[row.symbol].instrument_id
                ):
                    failure = Failure.MALFORMED
                    break
                received.append(row.symbol)
                ages.append(now - row.timestamp_ns)
                quote_change_ages.append(now - row.timestamp_ns)
                observation_ages.append(now - request.utc_ns)
            if failure != Failure.MALFORMED:
                for row in rows:
                    c = self.contracts[row.symbol]
                    source = "synthetic" if self.state.synthetic else "webull.http"
                    outcome = self.state.put_quote(
                        c.instrument_id,
                        Observation(
                            row,
                            receipt.utc_ns,
                            source,
                            available_ns=self.clock.utc_now_ns(),
                            requested_ns=request.utc_ns,
                            provider_valid_as_of_ns=None,
                            requested_mono_ns=request.mono_ns,
                            received_mono_ns=receipt.mono_ns,
                        ),
                        max_provider_event_lag_ns=self.policy.max_provider_event_lag_ns,
                        max_clock_uncertainty_ns=self.policy.max_clock_uncertainty_ns,
                    )
                    outcomes.append(outcome.value)
                    stock = self.state.latest(
                        c.underlying,
                        now,
                        self.policy.max_observation_age_ns,
                        now_mono_ns=receipt.mono_ns,
                    )
                    if stock:
                        skews.append(abs(stock.quote.timestamp_ns - row.timestamp_ns))
                        quote_change_skews.append(
                            quote_change_skew_ns(stock.quote.timestamp_ns, row.timestamp_ns)
                        )
                        observation_skews.append(
                            observation_skew_ns(
                                stock.requested_ns,
                                stock.received_ns,
                                request.utc_ns,
                                receipt.utc_ns,
                            )
                        )
                    if outcome in (Update.ACCEPTED, Update.DUPLICATE, Update.REOBSERVED):
                        instant = self.clock.utc_now_ns()
                        mono = self.clock.monotonic_ns()
                        observed = self.pair(
                            c,
                            instant,
                            require_event_time_baseline=False,
                            now_mono_ns=mono,
                        )
                        baseline = self.pair(
                            c,
                            instant,
                            require_event_time_baseline=True,
                            now_mono_ns=mono,
                        )
                        if observed:
                            usable.append(row.symbol)
                            stock_ages.append(instant - observed[0].quote.timestamp_ns)
                        if baseline:
                            event_time.append(row.symbol)
                        if not observed:
                            if not stock or self.blocked(c.underlying):
                                outcomes.append("no_stock")
                            elif (
                                stock
                                and observation_skew_ns(
                                    stock.requested_ns,
                                    stock.received_ns,
                                    request.utc_ns,
                                    receipt.utc_ns,
                                )
                                > self.policy.max_observation_skew_ns
                            ):
                                outcomes.append("observation_skew")
                            else:
                                outcomes.append("unavailable")
                        elif not baseline:
                            outcomes.append("not_event_time_baseline")
                    else:
                        self.state.suppress(c.instrument_id)
            for symbol in symbols:
                if symbol not in received or failure == Failure.MALFORMED:
                    self.state.suppress(self.contracts[symbol].instrument_id)
                if symbol in usable:
                    self.failed.discard(symbol)
                else:
                    self.failed.add(symbol)
                    failure = failure or Failure.INCOMPLETE
            self.transport_failure = None if failure in (None, Failure.INCOMPLETE) else failure
            self.adapt()
        end = self.clock.monotonic_ns()
        service = 0 if dispatch is None else end - dispatch
        if dispatch is not None and failure in (None, Failure.INCOMPLETE):
            self._service.append(service)
        report = Coverage(
            symbols,
            tuple(received),
            tuple(usable),
            failure,
            attempts,
            end - start,
            self.scheduler.backlog(end),
            tuple(ages),
            tuple(stock_ages),
            service,
            len(rows),
            tuple(outcomes),
            tuple(skews),
            observation_ages_ns=tuple(observation_ages),
            quote_change_ages_ns=tuple(quote_change_ages),
            observation_skews_ns=tuple(observation_skews),
            quote_change_skews_ns=tuple(quote_change_skews),
            event_time_baseline=tuple(event_time),
        )
        self.history.append(report)
        return report
