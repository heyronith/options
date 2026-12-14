"""One outstanding option batch. Backlog is the bounded set of due symbols."""

from collections import deque
from dataclasses import dataclass

from optionsbeta.broker.base import ReadOnlyMarketDataBroker
from optionsbeta.broker.webull_read_only import IncompleteSnapshotBatchError
from optionsbeta.core.schemas import OptionContract, OptionQuote

from .rate_limit import SECOND, Budgets, Endpoint
from .scheduler import Candidate, PollScheduler, Priority
from .sdk import Failure, ProviderError
from .state import MarketState, Observation, Update


@dataclass(frozen=True, slots=True)
class Policy:
    position_ns: int = SECOND // 2
    liquid_ns: int = SECOND
    other_ns: int = 3 * SECOND // 2
    max_age_ns: int = 2 * SECOND
    max_skew_ns: int = SECOND
    batch: int = 20
    retries: int = 1

    def __post_init__(self) -> None:
        if (
            not 0 < self.position_ns <= self.liquid_ns <= self.other_ns
            or not 1 <= self.batch <= 20
            or not 0 <= self.retries <= 3
            or self.max_age_ns <= 0
            or self.max_skew_ns < 0
        ):
            raise ValueError("invalid polling policy")


@dataclass(frozen=True, slots=True)
class Coverage:
    requested: tuple[str, ...]
    received: tuple[str, ...]
    usable: tuple[str, ...]
    failure: Failure | None
    attempts: int
    processing_ns: int
    backlog: int

    @property
    def missing(self) -> tuple[str, ...]:
        return tuple(s for s in self.requested if s not in self.received)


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
        self.scheduler = PollScheduler(state.capacity)
        self.history: deque[Coverage] = deque(maxlen=256)
        self.contracts: dict[str, OptionContract] = {}
        self.failed: set[str] = set()
        self.position: str | None = None
        self.revision = 0
        self._busy = False

    def _candidate(self, c: OptionContract, now: int) -> Candidate:
        p = self.policy
        if self.position == c.instrument_id:
            return Candidate(c.option_symbol, Priority.POSITION, p.position_ns)
        stock = self.state.latest(c.underlying, now, p.max_age_ns)
        opt = self.state.latest(c.instrument_id, now, p.max_age_ns)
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

    def adapt(self) -> None:
        now = self.clock.utc_now_ns()
        self.scheduler.replace(tuple(self._candidate(c, now) for c in self.contracts.values()))

    def pair(self, c: OptionContract, now: int) -> tuple[Observation, Observation] | None:
        return self.state.synchronized(
            c.underlying,
            c.instrument_id,
            now_ns=now,
            max_age_ns=self.policy.max_age_ns,
            max_skew_ns=self.policy.max_skew_ns,
        )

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

        async def send() -> tuple[OptionQuote, ...]:
            if not current():
                raise ProviderError(Failure.OBSOLETE)
            # Budget waits may change priorities. Reselect before the first attempt.
            nonlocal symbols
            if attempts == 1:
                symbols = self.scheduler.due(
                    self.clock.monotonic_ns(), batch_size=self.policy.batch
                )
                if not symbols:
                    raise ProviderError(Failure.OBSOLETE)
                self.scheduler.mark_attempt(symbols, self.clock.monotonic_ns())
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
            if failure != Failure.MALFORMED:
                for row in rows:
                    c = self.contracts[row.symbol]
                    source = "synthetic" if self.state.synthetic else "webull.http"
                    outcome = self.state.put_quote(
                        c.instrument_id,
                        Observation(row, now, source),
                        max_age_ns=self.policy.max_age_ns,
                    )
                    if outcome in (Update.ACCEPTED, Update.DUPLICATE):
                        if self.pair(c, now):
                            usable.append(row.symbol)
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
            self.adapt()
        end = self.clock.monotonic_ns()
        report = Coverage(
            symbols,
            tuple(received),
            tuple(usable),
            failure,
            attempts,
            end - start,
            self.scheduler.backlog(end),
        )
        self.history.append(report)
        return report
