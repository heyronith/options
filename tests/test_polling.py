"""Synthetic books and a monotonic virtual network."""

import asyncio
from decimal import Decimal

import pytest
from conftest import contract, synthetic

from optionsbeta.broker.webull_read_only import IncompleteSnapshotBatchError
from optionsbeta.core.clock import ReplayClock
from optionsbeta.market_data.polling import Policy, Poller
from optionsbeta.market_data.rate_limit import SECOND, WINDOW, Budgets, Endpoint
from optionsbeta.market_data.sdk import Failure, ProviderError
from optionsbeta.market_data.state import MarketState, Observation


class Time(ReplayClock):
    def advance(self, ns=1):
        self.advance_to(self.utc_now_ns() + ns)

    async def sleep(self, seconds):
        self.advance(round(seconds * SECOND))


def test_shared_limits_429_cooldown_and_headroom():
    async def run():
        t = Time(1)
        b = Budgets(t, headroom=Decimal("0.8"), sleep=t.sleep)

        async def read():
            return 1

        for _ in range(6):
            await b.call(Endpoint.OPTIONS, read)
        assert t.monotonic_ns() == WINDOW + 50 * SECOND
        await b.call(Endpoint.STOCKS, read)
        await b.call(Endpoint.OPTIONS, read)
        assert t.monotonic_ns() == WINDOW * 2

        async def throttle():
            raise ProviderError(Failure.THROTTLED)

        with pytest.raises(ProviderError, match="throttled"):
            await b.call(Endpoint.OPTIONS, throttle)
        await b.call(Endpoint.STOCKS, read)
        assert t.monotonic_ns() == WINDOW * 2 + 10 * SECOND
        await b.call(Endpoint.OPTIONS, read)
        assert b.history[-1].wait_ns == WINDOW

    asyncio.run(run())


class Broker:
    def __init__(self, t):
        self.calls, self.t = [], t
        self.mode = "normal"

    async def get_option_snapshots(self, symbols):
        self.calls.append(symbols)
        now = self.t.utc_now_ns()
        self.state.put_quote(
            "SIM", Observation(synthetic(timestamp_ns=now), now, "synthetic"), max_provider_event_lag_ns=SECOND
        )
        self.t.advance(7)
        if self.mode == "timeout":
            raise TimeoutError
        rows = tuple(synthetic(s, now, s) for s in symbols)
        if self.mode == "partial":
            raise IncompleteSnapshotBatchError(symbols, rows[:1])
        if self.mode == "duplicate":
            return rows + rows
        if self.mode == "stale":
            # Quiet books: reuse last quote_change so wall-clock age exceeds the
            # market-fresh baseline without inventing a newer source event.
            rows = []
            for symbol in symbols:
                key = next(
                    c.instrument_id
                    for c in self.state._contracts.values()
                    if c.option_symbol == symbol
                )
                item = self.state.latest(key, now, 10 * SECOND)
                stamp = item.quote.timestamp_ns if item else now - 3 * SECOND
                rows.append(synthetic(symbol, stamp, symbol))
            return tuple(rows)
        if self.mode == "gap":
            self.state.invalidate()
        return rows


async def setup(names, **kw):
    t = Time(1)
    budgets = Budgets(t, environment="production", sleep=t.sleep)
    await budgets.warmup()
    broker = Broker(t)
    state = broker.state = MarketState(max_instruments=50, candles_per_instrument=1, synthetic=True)
    contracts = tuple(contract(s, s, strike="1" if s == "L" else "100") for s in names)
    state.replace(("SIM",), contracts)
    now = t.utc_now_ns()
    state.put_quote(
        "SIM", Observation(synthetic(timestamp_ns=now), now, "synthetic"), max_provider_event_lag_ns=20
    )
    poller = Poller(broker, budgets, state, Policy(position_ns=1, liquid_ns=2, other_ns=3, **kw))
    poller.replace(contracts, names[0])
    return poller, broker, t


def test_position_priority_fairness_and_coverage_under_overload():
    async def run():
        p, broker, t = await setup("PLO", batch=1)
        for _ in range(12):
            report = await p.step()
            assert report.usable == report.requested and report.backlog >= 2
            assert p.budgets.history[-1].latency_ns == 7
        assert set(broker.calls) == {("P",), ("L",), ("O",)}
        assert broker.calls.count(("P",)) >= 9
        p, broker, t = await setup([f"SIM{i}" for i in range(35)])
        assert len((await p.step()).usable) == 20
        assert len(set((await p.step()).usable) - set(broker.calls[0])) == 15

    asyncio.run(run())


def test_partial_missing_conflict_stale_and_timeout():
    async def run():
        p, broker, t = await setup("PL")
        assert (await p.step()).failure is None
        broker.mode = "partial"
        report = await p.step()
        assert report.missing == ("L",) and report.usable == ("P",)
        assert p.state.latest("L", t.utc_now_ns(), SECOND) is None
        broker.mode = "duplicate"
        assert (await p.step()).failure == Failure.MALFORMED
        broker.mode = "stale"
        # Age wall clock past the market-fresh quote-change budget, then reobserve.
        t.advance(3 * SECOND)
        stale = await p.step()
        assert stale.usable and not stale.event_time_baseline
        broker.mode = "timeout"
        report = await p.step()
        assert report.attempts == 2 and report.failure == Failure.TIMEOUT
        assert p.failed == {"P", "L"}
        broker.mode = "normal"
        assert (await p.step()).failure is None and not p.failed
        broker.mode = "gap"
        obsolete = await p.step()
        assert obsolete.failure == Failure.OBSOLETE and obsolete.returned == 2
        assert not obsolete.received and not obsolete.usable
        assert p.state.latest("P", t.utc_now_ns(), SECOND) is None

    asyncio.run(run())


def test_replace_during_request_and_busy_backpressure():
    async def run():
        p, broker, t = await setup("PL")
        begin, finish = asyncio.Event(), asyncio.Event()
        original = broker.get_option_snapshots

        async def stalled(symbols):
            begin.set()
            await finish.wait()
            return await original(symbols)

        broker.get_option_snapshots = stalled
        task = asyncio.create_task(p.step())
        await begin.wait()
        with pytest.raises(ProviderError, match="overload"):
            await p.step()
        p.replace((p.contracts["L"],))
        finish.set()
        assert (await task).failure == Failure.OBSOLETE
        assert (await p.step()).usable == ("L",)

    asyncio.run(asyncio.wait_for(run(), 2))


def test_transient_failure_blocks_books_during_retry_backoff():
    async def run():
        poller, broker, clock = await setup("P")
        assert (await poller.step()).usable == ("P",)
        broker.mode = "timeout"

        async def retry_wait(delay):
            if delay != 0.1:
                await clock.sleep(delay)
                return
            assert poller.failed == {"P"}
            assert poller.state.latest("P", clock.utc_now_ns(), SECOND) is None
            await clock.sleep(delay)
            broker.mode = "normal"

        poller.budgets.sleep = retry_wait
        report = await poller.step()
        assert report.attempts == 2 and report.usable == ("P",) and not poller.failed

    asyncio.run(run())


def test_revoked_discovery_fences_late_batch_even_with_same_contracts():
    async def run():
        p, broker, t = await setup("PL")
        original = broker.get_option_snapshots

        async def stale(symbols):
            p.revoke()
            p.replace(tuple(p.contracts.values()), "P")
            return await original(symbols)

        broker.get_option_snapshots = stale
        assert (await p.step()).failure == Failure.OBSOLETE
        assert not p.state.latest("P", t.utc_now_ns(), SECOND)
        broker.get_option_snapshots = original
        assert (await p.step()).usable == ("P", "L")

    asyncio.run(run())


def test_auxiliary_change_does_not_refresh_or_reinstate_omitted_book():
    async def run():
        p, broker, t = await setup("P")
        stamp = t.utc_now_ns()

        async def snapshots(symbols):
            now = t.utc_now_ns()
            broker.state.put_quote(
                "SIM", Observation(synthetic(timestamp_ns=now), now, "synthetic"), max_provider_event_lag_ns=SECOND
            )
            if broker.mode == "omit":
                return ()
            return (
                synthetic(
                    "P",
                    stamp,
                    "P",
                    last_trade_timestamp_ns=now,
                    last="1" if now == stamp else "1.5",
                    volume=now - stamp,
                    implied_volatility=".3" if now == stamp else ".4",
                ),
            )

        broker.get_option_snapshots = snapshots
        assert (await p.step()).usable == ("P",)
        first = p.state.latest(
            "P", t.utc_now_ns(), SECOND, now_mono_ns=t.monotonic_ns()
        )
        assert first is not None and first.quote.timestamp_ns == stamp
        t.advance(1)
        assert (await p.step()).usable == ("P",)
        # Identical BBO on a new HTTP request is a reobservation, not a new quote-change.
        second = p.state.latest(
            "P", t.utc_now_ns(), SECOND, now_mono_ns=t.monotonic_ns()
        )
        assert second is not None and second is not first
        assert second.quote.timestamp_ns == first.quote.timestamp_ns == stamp
        assert second.requested_ns is not None and second.requested_ns > (first.requested_ns or 0)
        broker.mode = "omit"
        t.advance(1)
        assert (await p.step()).missing == ("P",)
        broker.mode = "normal"
        t.advance(1)
        assert not (await p.step()).usable
        stamp = t.utc_now_ns() + SECOND // 4
        t.advance(1)
        assert (await p.step()).usable == ("P",)

    asyncio.run(run())
