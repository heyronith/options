"""One outstanding option batch. Backlog is the bounded set of due symbols."""

from collections import deque
from dataclasses import dataclass

from optionsbeta.broker.base import ReadOnlyMarketDataBroker
from optionsbeta.broker.webull_read_only import IncompleteSnapshotBatchError
from optionsbeta.core.schemas import OptionContract, OptionQuote

from .rate_limit import SECOND, Budgets, Endpoint
from .scheduler import Candidate, PollScheduler, Priority
from .sdk import Failure, ProviderError
from .sessions import in_session
from .state import MarketState, Observation, Update
from .temporal import TemporalPolicy, observation_skew_ns, quote_change_skew_ns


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
    batch: int = 20
    retries: int = 1

    def __post_init__(self) -> None:
        if (
            not 0 < self.position_ns <= self.liquid_ns <= self.other_ns
            or not 1 <= self.batch <= 20
            or not 0 <= self.retries <= 3
        ):
            raise ValueError("invalid polling policy")
        # Validate temporal budgets via shared policy object.
        TemporalPolicy(
            max_observation_age_ns=self.max_observation_age_ns,
            max_observation_skew_ns=self.max_observation_skew_ns,
            max_quote_change_age_ns=self.max_quote_change_age_ns,
            max_quote_change_skew_ns=self.max_quote_change_skew_ns,
            max_provider_event_lag_ns=self.max_provider_event_lag_ns,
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
    market_fresh: tuple[str, ...] = ()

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
        self._busy = False
        self.transport_failure: Failure | None = None
        self._service: deque[int] = deque(maxlen=32)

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
        # A one-symbol request cannot share a slot with an active position.
        if p.batch == 1 and position:
            return Admission(1, slot, True)
        slots = max(1, cycles - 1)
        limit = slots * max(1, p.batch - 1) + int(position)
        return Admission(min(requested, limit), slot, True)

    def _candidate(self, c: OptionContract, now: int) -> Candidate:
        p = self.policy
        if self.position == c.instrument_id:
            return Candidate(c.option_symbol, Priority.POSITION, p.position_ns)
        stock = self.state.latest(c.underlying, now, p.max_observation_age_ns)
        opt = self.state.latest(c.instrument_id, now, p.max_observation_age_ns)
        # Sampling heuristics only. A narrow spread with displayed depth or
        # proximity to spot warrants a higher update frequency.
        near = stock and abs(c.strike - stock.quote.bid) * 20 <= stock.quote.bid
        deep = (
            opt
            and min(opt.quote.bid_size, opt.quote.ask_size) >= 5
            and (opt.quote.ask - opt.quote.bid) * 10 <= opt.quote.ask
        )
        if near or deep:
            return Candidate(c.option_symbol, Priority.LIQUID, p.liquid_ns)
        return Candidate(c.option_symbol, Priority.OTHER, p.other_ns)

    def replace(self, contracts: tuple[OptionContract, ...], position: str | None = None) -> None:
        new = {c.option_symbol: c for c in contracts}
        if len(new) != len(contracts) or len(new) > self.state.capacity:
            raise ValueError("invalid polling universe")
        if position and not any(c.instrument_id == position for c in contracts):
            raise ValueError("position missing from shortlist")
        if new != self.contracts or position != self.position:
            self.revision += 1
        self.contracts, self.position = new, position
        self.failed.intersection_update(new)
        self.adapt()

    def revoke(self) -> None:
        """Fence delayed batches even when a later discovery returns the same IDs."""
        self.revision += 1
        for contract in self.contracts.values():
            self.state.suppress(contract.instrument_id)
        self.scheduler.replace(())

    def adapt(self) -> None:
        now = self.clock.utc_now_ns()
        self.scheduler.replace(tuple(self._candidate(c, now) for c in self.contracts.values()))

    def pair(
        self,
        c: OptionContract,
        now: int,
        *,
        require_market_fresh: bool = True,
    ) -> tuple[Observation, Observation] | None:
        if self.blocked(c.underlying):
            return None
        p = self.policy
        pair = self.state.synchronized(
            c.underlying,
            c.instrument_id,
            now_ns=now,
            max_observation_age_ns=p.max_observation_age_ns,
            max_observation_skew_ns=p.max_observation_skew_ns,
            require_market_fresh=require_market_fresh,
            max_quote_change_age_ns=p.max_quote_change_age_ns,
            max_quote_change_skew_ns=p.max_quote_change_skew_ns,
        )

        if pair and not self.state.synthetic:
            terms = c.equity_terms
            if (
                not terms
                or now < terms.effective_ns
                or pair[0].provider_id != terms.underlying_id
                or pair[0].session != "RTH"
                or not in_session(now)
                or not all(in_session(x.quote.timestamp_ns) for x in pair)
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
        tag = self.state.generation, self.revision

        def current() -> bool:
            return tag == (self.state.generation, self.revision)

        dispatch = None
        request_ns = None

        async def send() -> tuple[OptionQuote, ...]:
            if not current():
                raise ProviderError(Failure.OBSOLETE)
            # Budget waits may change priorities. Reselect before the first attempt.
            nonlocal symbols, dispatch, request_ns
            if attempts == 1:
                symbols = self.scheduler.due(
                    self.clock.monotonic_ns(), batch_size=self.policy.batch
                )
                if not symbols:
                    raise ProviderError(Failure.OBSOLETE)
                self.scheduler.mark_attempt(symbols, self.clock.monotonic_ns())
            # Stamp after quota wait: actual attempt start, not scheduling intent.
            dispatch = self.clock.monotonic_ns()
            request_ns = self.clock.utc_now_ns()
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
                    # No healthy window between a failed call and a delayed retry.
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
        start, now = self.clock.monotonic_ns(), self.clock.utc_now_ns()
        received: list[str] = []
        usable: list[str] = []
        market_fresh: list[str] = []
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
                if request_ns is not None:
                    observation_ages.append(now - request_ns)
            if failure != Failure.MALFORMED:
                for row in rows:
                    c = self.contracts[row.symbol]
                    source = "synthetic" if self.state.synthetic else "webull.http"
                    receipt = now
                    available = self.clock.utc_now_ns()
                    outcome = self.state.put_quote(
                        c.instrument_id,
                        Observation(
                            row,
                            receipt,
                            source,
                            available_ns=available,
                            requested_ns=request_ns,
                            provider_valid_as_of_ns=None,
                        ),
                        max_provider_event_lag_ns=self.policy.max_provider_event_lag_ns,
                    )
                    outcomes.append(outcome.value)
                    stock = self.state.latest(
                        c.underlying, now, self.policy.max_observation_age_ns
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
                                request_ns,
                                receipt,
                            )
                        )
                    if outcome in (Update.ACCEPTED, Update.DUPLICATE, Update.REOBSERVED):
                        instant = self.clock.utc_now_ns()
                        observed = self.pair(c, instant, require_market_fresh=False)
                        fresh = self.pair(c, instant, require_market_fresh=True)
                        if observed:
                            usable.append(row.symbol)
                            stock_ages.append(instant - observed[0].quote.timestamp_ns)
                        if fresh:
                            market_fresh.append(row.symbol)
                        if not observed:
                            if not stock or self.blocked(c.underlying):
                                outcomes.append("no_stock")
                            elif (
                                stock
                                and observation_skew_ns(
                                    stock.requested_ns,
                                    stock.received_ns,
                                    request_ns,
                                    receipt,
                                )
                                > self.policy.max_observation_skew_ns
                            ):
                                outcomes.append("observation_skew")
                            else:
                                outcomes.append("unavailable")
                        elif not fresh:
                            outcomes.append("not_market_fresh")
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
            market_fresh=tuple(market_fresh),
        )
        self.history.append(report)
        return report
