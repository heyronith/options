"""One stock and a frozen five-contract research pilot. Never routed to execution."""

import asyncio
from collections import Counter
from dataclasses import replace
from decimal import Decimal

from optionsbeta.broker.webull_read_only import IncompleteSnapshotBatchError

from .diagnostics import distribution
from .rate_limit import Endpoint
from .runtime import MarketRuntime
from .sdk import Failure, ProviderError
from .sessions import in_session


def equity(engine: MarketRuntime, stock: str):
    if not engine.stream.ready or engine.stream.blocked(stock):
        return None
    now = engine.clock.utc_now_ns()
    item = engine.state.latest(
        stock,
        now,
        engine.poller.policy.max_observation_age_ns,
        now_mono_ns=engine.clock.monotonic_ns(),
    )
    if item and (
        engine.state.synthetic or (item.session == "RTH" and in_session(item.quote.timestamp_ns))
    ):
        return item
    return None


async def await_stock(engine: MarketRuntime, stock: str):
    try:
        async with asyncio.timeout(5):
            while True:
                engine.changed.clear()
                book = equity(engine, stock)
                if book:
                    return book
                await engine.changed.wait()
    except TimeoutError:
        raise ProviderError(Failure.INCOMPLETE) from None


async def screen(engine: MarketRuntime, stock: str, result: dict) -> bool:
    """Rank by two-sided depth and relative spread. Never rank on quote age."""
    clock = engine.clock
    universe = await engine.discovery.refresh(clock.utc_now_ns())
    result["metadata_qualified"] = len(universe.contracts)
    spot = await await_stock(engine, stock)
    candidates = universe.shortlist({stock: spot.quote.bid}, 10)
    if not candidates or any(
        not c.equity_terms
        or c.equity_terms.underlying_id != spot.provider_id
        or c.decision_end_ns <= clock.utc_now_ns()
        for c in candidates
    ):
        raise ProviderError(Failure.UNSUPPORTED)
    contracts = {c.option_symbol: c for c in candidates}
    scores = {s: [] for s in contracts}
    ages = []
    counts = Counter()
    generation = engine.stream.generation
    for i in range(3):
        if i:
            await engine.budgets.sleep(0.5)
        try:
            rows = await engine.budgets.call(
                Endpoint.OPTIONS,
                lambda: engine.poller.broker.get_option_snapshots(tuple(contracts)),
            )
        except IncompleteSnapshotBatchError as exc:
            rows = exc.quotes
            counts["partial"] += 1
        if generation != engine.stream.generation or not engine.stream.ready:
            raise ProviderError(Failure.OBSOLETE)
        now = clock.utc_now_ns()
        for q in rows:
            if q.symbol not in contracts or q.instrument_id != contracts[q.symbol].instrument_id:
                raise ProviderError(Failure.MALFORMED)
            ages.append(now - q.timestamp_ns)
            uncertainty = engine.poller.policy.max_clock_uncertainty_ns
            if q.timestamp_ns > now + uncertainty or (
                q.last_trade_timestamp_ns or 0
            ) > now + uncertainty:
                counts["future"] += 1
            elif not all((q.bid, q.ask, q.bid_size, q.ask_size)):
                counts["incomplete"] += 1
            else:
                spread = (q.ask - q.bid) / q.ask
                depth = min(q.bid_size, q.ask_size)
                if spread <= Decimal(".10") and depth >= 5:
                    scores[q.symbol].append((spread, -depth))
                else:
                    counts["wide_or_thin"] += 1
    eligible = [s for s in scores if len(scores[s]) >= 2]
    eligible.sort(key=lambda s: (-len(scores[s]), sorted(scores[s])[1], s))
    result["screen"] = dict(
        pool=len(candidates),
        requested=3 * len(candidates),
        returned=len(ages),
        liquid=len(eligible),
        exclusions=dict(counts),
        age_ns=distribution(ages),
    )
    if len(eligible) < 5:
        return False
    await await_stock(engine, stock)
    if generation != engine.stream.generation:
        raise ProviderError(Failure.OBSOLETE)
    engine.universe = replace(universe, contracts=tuple(contracts[s] for s in eligible[:5]))
    engine._select()
    engine._poll.set()
    return True


async def prepare(engine: MarketRuntime, stock: str, result: dict) -> bool:
    if not engine.staged or engine.shortlist != 5:
        raise ValueError("expected a fixed, staged pilot")
    fresh = []
    connected = []
    candles = []
    for _ in range(35):
        await engine.budgets.sleep(1)
        connected.append(engine.stream.connected)
        fresh.append(equity(engine, stock) is not None)
        candles.append(len(engine.candles(stock)))
    result["equity_only"] = dict(
        samples=35,
        connected=sum(connected),
        fresh=sum(fresh),
        post_warmup_fresh=sum(fresh[5:]),
        post_warmup_samples=30,
        candle_samples=sum(map(bool, candles)),
        tail=distribution(candles),
        generation=engine.stream.generation,
        diagnostics=engine.stream.journal.report(),
    )
    if not any(fresh[5:]):
        result["stage_failure"] = "equity_unavailable"
        return False
    try:
        if not await screen(engine, stock, result):
            result["stage_failure"] = "insufficient_liquidity_or_stock"
            return False
    except ProviderError as exc:
        result["stage_failure"] = exc.kind.value
        return False
    return True
