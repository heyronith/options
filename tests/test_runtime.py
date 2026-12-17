"""End-to-end synthetic books, paged chains, recovery and lifecycle failures."""

import asyncio

import pytest
from conftest import contract, synthetic
from test_candles import MINUTE, OPEN, group
from test_discovery import NOW, page
from test_polling import Time

from optionsbeta.config import UniverseConfig
from optionsbeta.market_data.rate_limit import SECOND, Budgets
from optionsbeta.market_data.runtime import MarketRuntime, Status
from optionsbeta.market_data.state import Observation
from optionsbeta.market_data.stream_lifecycle import StreamStatus


class Feed:
    def __init__(self):
        self.t = Time(NOW)
        self.inbox = asyncio.Queue(maxsize=4)
        self.acks = asyncio.Queue(maxsize=4)
        self.subscriptions = self.closed = 0
        self.http_closed = False
        self.symbol = "SIM-OPT"
        self.poll_entered = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()
        self.omit = False
        self.recovery_failure = False
        self.pages = 0

    async def connect(self):
        self.inbox = asyncio.Queue(maxsize=4)

    async def subscribe(self, symbols):
        self.subscriptions += 1
        self.acks.put_nowait(self.subscriptions)

    async def receive(self):
        value = await self.inbox.get()
        if isinstance(value, Exception):
            raise value
        return value

    def push(self):
        now = self.t.utc_now_ns()
        self.inbox.put_nowait(Observation(synthetic(timestamp_ns=now), now, "synthetic", "stock"))

    async def stocks(self, symbols, category):
        if self.recovery_failure:
            return []
        return [dict(symbol="SIM", price="1", instrument_id="stock")]

    async def depth(self, symbol, category):
        return dict(
            symbol="SIM",
            instrument_id="stock",
            quote_time=str(self.t.utc_now_ns() // 1_000_000),
            bids=[dict(price="1", size="1")],
            asks=[dict(price="2", size="1")],
        )

    async def contracts(self, request):
        self.pages += 1
        if request.pagination_key:
            return page(contract(self.symbol, self.symbol).model_dump())
        return page(contract("FAR", "FAR", strike=200).model_dump(), token="next", terminal=False)

    async def get_option_snapshots(self, symbols):
        self.poll_entered.set()
        now = self.t.utc_now_ns()
        await self.release.wait()
        if self.omit:
            return ()
        return tuple(synthetic(s, now, s) for s in symbols)

    async def close(self):
        self.closed += 1


class HTTP:
    def __init__(self, feed):
        self.feed = feed
        self.contracts, self.depth, self.stocks = feed.contracts, feed.depth, feed.stocks

    async def stock_bars(self, symbol, category):
        return group(symbol, (self.feed.t.utc_now_ns() - OPEN) // MINUTE)

    async def close(self):
        self.feed.http_closed = True


def runtime(feed):
    b = Budgets(feed.t, environment="production", sleep=feed.t.sleep)
    return MarketRuntime(
        UniverseConfig(tickers=("SIM",)),
        {"SIM": "US_STOCK"},
        b,
        HTTP(feed),
        feed,
        feed,
        synthetic=True,
        shortlist=1,
    )


async def until(engine, predicate):
    while not predicate():
        engine.changed.clear()
        await engine.changed.wait()


def test_replay_recovery_shortlist_refresh_and_shutdown():
    async def run():
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        assert engine.stream.lifecycle.status == StreamStatus.WARMING
        assert engine.status == Status.STARTING
        feed.push()
        await until(engine, lambda: engine.status == Status.READY)
        now = feed.t.utc_now_ns()
        snapshot = engine.snapshot(feed.symbol, now)
        assert snapshot and snapshot.synthetic and snapshot.option.quote.symbol == feed.symbol
        assert engine.snapshot(feed.symbol, now - 1) is None
        assert engine.snapshot(feed.symbol, now + 1) is None
        assert feed.pages == 2
        await until(engine, lambda: engine.candles("SIM"))
        assert len(engine.candles("SIM")) == 31
        feed.t.advance(4 * SECOND)
        assert engine.status == Status.DEGRADED
        assert engine.snapshot(feed.symbol, now) is None
        feed.inbox.put_nowait(ConnectionError())
        assert await feed.acks.get() == 2
        assert engine.status != Status.READY
        assert engine.stream.lifecycle.gap.end_ns is None
        assert not engine.candles("SIM") and not engine.bar_coverage
        assert engine.state.latest(feed.symbol, now, SECOND) is None
        feed.push()
        await until(engine, lambda: engine.status == Status.READY)
        assert engine.stream.gaps[-1].end_ns == feed.t.utc_now_ns()
        engine.monitor("FAR")
        await until(engine, lambda: engine.snapshot("FAR", feed.t.utc_now_ns()))
        assert engine.poller.position == "FAR"
        engine.monitor(None)
        feed.symbol = "NEW"
        engine.refresh()
        await until(engine, lambda: engine.snapshot("NEW", feed.t.utc_now_ns()))
        assert engine.snapshot("SIM-OPT", feed.t.utc_now_ns()) is None
        engine.stop()
        await task
        assert feed.http_closed and feed.closed == 2 and engine.status == Status.STOPPED
        assert asyncio.all_tasks() == {asyncio.current_task()}
        return snapshot

    assert asyncio.run(asyncio.wait_for(run(), 3)) == asyncio.run(asyncio.wait_for(run(), 3))


def test_in_flight_poll_never_repopulates_recovered_state():
    async def run():
        feed = Feed()
        feed.release.clear()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        await feed.acks.get()
        feed.push()
        await feed.poll_entered.wait()
        feed.inbox.put_nowait(ConnectionError())
        await feed.acks.get()
        feed.push()
        feed.release.set()
        await until(engine, lambda: len(engine.poller.history) > 0)
        assert engine.poller.history[0].failure == "obsolete"
        assert engine.status != Status.READY
        feed.t.advance(3 * SECOND)
        feed.push()
        await until(engine, lambda: engine.status == Status.READY)
        assert (
            engine.snapshot(feed.symbol, feed.t.utc_now_ns()).option.received_ns
            == feed.t.utc_now_ns()
        )
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert engine.status == Status.STOPPED and feed.http_closed

    asyncio.run(asyncio.wait_for(run(), 3))


def test_failed_recovery_and_unexpected_shutdown():
    async def run():
        feed = Feed()
        engine = runtime(feed)
        feed.recovery_failure = True
        resume = asyncio.Event()
        engine.stream.sleep = lambda delay: resume.wait()
        task = asyncio.create_task(engine.run())
        await feed.acks.get()
        assert engine.stream.failure == "malformed" and engine.status == Status.DEGRADED
        feed.recovery_failure = False
        resume.set()
        await feed.acks.get()
        feed.inbox.put_nowait(RuntimeError("synthetic crash"))
        with pytest.raises(ExceptionGroup):
            await task
        assert engine.status == Status.FAILED and feed.http_closed
        assert engine.stream.lifecycle.status == StreamStatus.DISCONNECTED

    asyncio.run(asyncio.wait_for(run(), 3))


def test_sdk_requests_to_decision_view_through_concrete_adapters():
    """Synthetic HTTP and SDK message input. No socket, account or provider data."""

    from test_discovery import synthetic_row
    from test_mqtt import Fake, message

    from optionsbeta.market_data.sdk import WebullHTTP

    async def run():
        clock = Time(NOW)
        budgets = Budgets(clock, environment="production", sleep=clock.sleep)
        row = synthetic_row()
        symbol = row["symbol"]

        class Response:
            status_code = 200

            def __init__(self, body):
                self.body = body

            def json(self, **kwargs):
                return self.body

            def close(self):
                pass

        class HTTPClient:
            def get_response(self, request):
                name = request.get_action_name()
                ms = clock.utc_now_ns() // 1_000_000
                if name.endswith("/contracts/list"):
                    return Response({"data": [row]})
                if name.endswith("/stocks/snapshots/list"):
                    return Response([dict(symbol="AAPL", price="1", instrument_id="stock")])
                if name.endswith("/depths/list"):
                    return Response(
                        dict(
                            symbol="AAPL",
                            instrument_id="stock",
                            quote_time=str(ms),
                            bids=[dict(price="1", size="2")],
                            asks=[dict(price="2", size="3")],
                        )
                    )
                if name.endswith("/stocks/bars/list"):
                    return Response(dict(result=group("AAPL", 31)))
                assert name.endswith("/options/snapshots/list")
                return Response(
                    [
                        dict(
                            instrument_id="id",
                            symbol=symbol,
                            quote_time=ms,
                            bid="1",
                            ask="2",
                            bid_size="2",
                            ask_size="3",
                        )
                    ]
                )

        class StreamClient(Fake):
            def subscribe(self, *args):
                super().subscribe(*args)
                book = message(str(clock.utc_now_ns() // 1_000_000))
                book.basic.symbol = "AAPL"
                book.basic.trading_session = "RTH"
                self.on_quotes_message(self, "quote", book)

        service = MarketRuntime.webull(
            UniverseConfig(tickers=("AAPL",)),
            {"AAPL": "US_STOCK"},
            budgets,
            WebullHTTP(HTTPClient()),
            StreamClient,
        )
        task = asyncio.create_task(service.run())
        try:
            await until(service, lambda: service.status == Status.READY)
            view = service.snapshot(symbol, clock.utc_now_ns())
            assert view.stock.source == "webull.mqtt" and view.option.source == "webull.http"
            assert view.option.quote.instrument_id == view.contract.instrument_id
            await until(service, lambda: service.candles("AAPL"))
            assert service.candles("AAPL")[-1].source == "webull.m1.rth"
            assert len(budgets.history) == 6
        finally:
            service.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


def test_empty_batch_revokes_readiness_until_new_synchronized_book():
    async def run():
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        try:
            await feed.acks.get()
            feed.push()
            await until(engine, lambda: engine.status == Status.READY)
            feed.omit = True
            feed.t.advance(2 * SECOND)
            feed.push()
            await until(engine, lambda: bool(engine.poller.failed))
            assert engine.status == Status.DEGRADED
            assert engine.snapshot(feed.symbol, feed.t.utc_now_ns()) is None
            assert engine.poller.history[-1].missing == (feed.symbol,)
            feed.omit = False
            feed.t.advance(2 * SECOND)
            feed.push()
            await until(engine, lambda: engine.status == Status.READY)
            view = engine.snapshot(feed.symbol, feed.t.utc_now_ns())
            assert view.option.quote.timestamp_ns == feed.t.utc_now_ns()
        finally:
            engine.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


def test_observational_view_shares_transport_guards_and_splits_event_time():
    """Observation-only views use the same health fence; quiet books stay non-decision."""
    from optionsbeta.market_data.sdk import Failure

    async def run():
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        try:
            await feed.acks.get()
            feed.push()
            await until(engine, lambda: engine.status == Status.READY)
            sample = engine.measure()
            assert sample.clock_ok and sample.event_time and sample.observational
            assert len(sample.event_time) <= len(sample.observational)
            decision = engine.snapshot(feed.symbol)
            observed = sample.observational[0]
            assert decision is not None and not decision.event_time_baseline
            assert observed.option.quote.timestamp_ns == decision.option.quote.timestamp_ns
            # Quiet option: quote-change baseline fails; candidate observational still decides.
            quiet = feed.t.utc_now_ns()

            async def quiet_books(symbols):
                return tuple(synthetic(s, quiet, s) for s in symbols)

            feed.get_option_snapshots = quiet_books
            feed.t.advance(3 * SECOND)
            feed.push()
            await until(
                engine,
                lambda: (s := engine.measure()).clock_ok
                and s.observational
                and not s.event_time,
            )
            assert engine.status == Status.READY
            assert engine.snapshot(feed.symbol) is not None
            assert engine.strict_event_time_view(feed.symbol) is None
            assert engine.transport_status == Status.READY
            # Revoked transport fences both modes at the same atomic cutoff.
            engine.poller.transport_failure = Failure.NETWORK
            assert engine.transport_status == Status.DEGRADED
            fenced = engine.measure()
            assert fenced.clock_ok and not fenced.observational and not fenced.event_time
        finally:
            engine.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


class AdvancingClock:
    """Advances UTC and mono together on every utc read (masks equality gates)."""

    def __init__(self, start_utc_ns: int):
        self._utc = start_utc_ns
        self._mono = 0

    def utc_now_ns(self) -> int:
        self._utc += 1
        self._mono += 1
        return self._utc

    def monotonic_ns(self) -> int:
        return self._mono

    def advance(self, ns: int = 1) -> None:
        self._utc += ns
        self._mono += ns

    async def sleep(self, seconds: float) -> None:
        self.advance(round(seconds * SECOND))


class JumpClock(AdvancingClock):
    """Allows UTC to move independently of mono for discontinuity regressions."""

    def jump_utc(self, delta_ns: int) -> None:
        self._utc += delta_ns


def test_measure_survives_advancing_clock_where_external_cutoff_fails():
    """SystemClock-like progress must not zero diagnostic coverage via equality gates."""

    async def run():
        clock = AdvancingClock(NOW)
        feed = Feed()
        feed.t = clock
        budgets = Budgets(clock, environment="production", sleep=clock.sleep)
        engine = MarketRuntime(
            UniverseConfig(tickers=("SIM",)),
            {"SIM": "US_STOCK"},
            budgets,
            HTTP(feed),
            feed,
            feed,
            synthetic=True,
            shortlist=1,
        )
        task = asyncio.create_task(engine.run())
        try:
            await feed.acks.get()
            feed.push()
            await until(engine, lambda: engine.measure().event_time)
            captured = clock.utc_now_ns()
            assert engine.snapshot(feed.symbol, captured) is None
            assert engine.observational_view(feed.symbol, captured) is None
            sample = engine.measure()
            assert sample.clock_ok
            assert sample.observational and sample.event_time
            assert {v.cutoff_ns for v in (*sample.observational, *sample.event_time)} == {
                sample.cutoff_ns
            }
            assert len(sample.event_time) <= len(sample.observational)
        finally:
            engine.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


def test_queued_receipt_before_owner_sample_is_not_clock_reversal():
    """Older MQTT receipt processed after a later HTTP/owner sample must not invalidate."""

    async def run():
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        try:
            await feed.acks.get()
            feed.push()
            await until(engine, lambda: engine.status == Status.READY)
            from optionsbeta.market_data.temporal import ClockSample

            breaks = engine.poller.continuity.breaks
            # Owner-loop sample moves ahead of a queued receipt stamp.
            feed.t.advance(50)
            assert engine.poller.continuity.observe(
                ClockSample(feed.t.utc_now_ns(), feed.t.monotonic_ns())
            )
            earlier = feed.t.utc_now_ns() - 40
            earlier_mono = feed.t.monotonic_ns() - 40
            queued = Observation(
                synthetic(timestamp_ns=earlier),
                earlier,
                "synthetic",
                "stock",
                received_mono_ns=earlier_mono,
            )
            assert engine._consume(queued) is True
            assert engine.poller.continuity.breaks == breaks
            assert engine.measure().event_time
        finally:
            engine.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


def test_wall_clock_jump_faults_fences_views_and_requires_reconnect():
    """Discontinuity must not resurrect pre-fault books without stream recovery."""

    async def run():
        clock = JumpClock(NOW)
        feed = Feed()
        feed.t = clock
        reconnects = []

        def reconnect():
            reconnects.append(1)
            feed.inbox.put_nowait(ConnectionError())

        feed.reconnect = reconnect
        budgets = Budgets(clock, environment="production", sleep=clock.sleep)
        engine = MarketRuntime(
            UniverseConfig(tickers=("SIM",)),
            {"SIM": "US_STOCK"},
            budgets,
            HTTP(feed),
            feed,
            feed,
            synthetic=True,
            shortlist=1,
        )
        task = asyncio.create_task(engine.run())
        try:
            await feed.acks.get()
            feed.push()
            await until(engine, lambda: engine.measure().event_time)
            generation = engine.state.generation
            clock.jump_utc(-(SECOND))
            sample = engine.measure()
            assert not sample.clock_ok
            assert not sample.observational and not sample.event_time
            assert engine.poller.transport_failure is not None
            assert reconnects
            assert engine.state.generation > generation
            # Pre-fault book must not become a decision view without recovery.
            clock.advance(SECOND)
            assert not engine.measure().event_time
        finally:
            engine.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


def test_current_only_views_do_not_backdate_recovery_or_membership():
    from optionsbeta.market_data.sdk import Failure

    async def run():
        feed = Feed()
        engine = MarketRuntime(
            UniverseConfig(tickers=("SIM",)),
            {"SIM": "US_STOCK"},
            Budgets(feed.t, environment="production", sleep=feed.t.sleep),
            HTTP(feed),
            feed,
            feed,
            synthetic=True,
        )
        task = asyncio.create_task(engine.run())
        try:
            await feed.acks.get()
            first = feed.t.utc_now_ns()
            feed.push()
            feed.t.advance(100)
            await until(engine, lambda: engine.status == Status.READY)
            current = engine.snapshot("FAR")
            assert (
                current.stock.received_ns == first < current.stock.available_ns == current.cutoff_ns
            )
            assert engine.state.latest("SIM", first, SECOND) is None
            assert engine.snapshot("FAR", first) is None
            assert engine.snapshot("FAR", current.cutoff_ns) == current
            engine.state.suppress(feed.symbol)
            assert engine.snapshot(feed.symbol) is None and engine.snapshot("FAR")
            engine.poller.transport_failure = Failure.NETWORK
            assert engine.status == Status.DEGRADED and engine.snapshot("FAR") is None
            feed.t.advance(1)
            engine.poller.transport_failure = None
            assert engine.snapshot("FAR", current.cutoff_ns) is None
            assert engine.snapshot("FAR")
            engine.monitor("FAR")
            assert engine.snapshot("FAR").revision > current.revision
            feed.symbol = "NEW"
            engine.refresh()
            await until(engine, lambda: engine.snapshot("NEW"))
            assert engine.snapshot("NEW", current.cutoff_ns) is None
            assert engine.snapshot("FAR").generation > current.generation
            feed.inbox.put_nowait(ConnectionError())
            await feed.acks.get()
            assert not engine.snapshot("FAR")
            feed.t.advance(SECOND)
            feed.push()
            await until(engine, lambda: engine.snapshot("FAR"))
            assert engine.snapshot("FAR").stream_generation > current.stream_generation
            assert not engine.snapshot("FAR", current.cutoff_ns)
        finally:
            engine.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


@pytest.mark.parametrize("liquid_count", [36, 100])
def test_default_scale_multiple_windows_mixed_liquidity_and_throttle(liquid_count):
    """Virtual 100-contract universe, paced requests and synthetic transport latency."""
    from collections import Counter

    from optionsbeta.market_data.discovery import Universe
    from optionsbeta.market_data.rate_limit import WINDOW, Endpoint
    from optionsbeta.market_data.sdk import Failure, ProviderError

    async def run():
        feed = Feed()
        t = feed.t
        start = []

        class Network:
            latency = 80_000_000

            async def get_option_snapshots(self, symbols):
                start.append(t.monotonic_ns())
                sent = t.utc_now_ns()
                t.advance(self.latency)
                fresh()
                if len(start) == 245:
                    raise ProviderError(Failure.THROTTLED)
                if len(start) == 15:
                    symbols = symbols[1:]
                return tuple(synthetic(s, sent, s) for s in symbols)

        network = Network()
        b = Budgets(t, environment="production", sleep=t.sleep)
        engine = MarketRuntime(
            UniverseConfig(tickers=("SIM",)),
            {"SIM": "US_STOCK"},
            b,
            HTTP(feed),
            feed,
            network,
            synthetic=True,
        )
        await b.warmup()

        def fresh():
            n = t.utc_now_ns()
            engine._consume(Observation(synthetic(timestamp_ns=n), n, "synthetic", "stock"))

        stream = engine.stream.lifecycle
        stream.connected()
        stream.acknowledged()
        stream.snapshot_received()
        fresh()
        stream.recovered(t.utc_now_ns())
        engine._phase = Status.STARTING
        rows = tuple(
            contract(str(i), str(i), strike="1" if i < liquid_count else "100") for i in range(100)
        )
        engine.universe = Universe(rows, 0, 0, 1, True)
        engine._select()
        assert engine.admission.limit == 57 and engine.excluded_capacity == 43
        engine.monitor("99")
        assert engine.admission.limit == 58 and engine.excluded_capacity == 42
        hits = Counter()
        position = []
        for i in range(530):
            delay = engine.poller.scheduler.delay_ns(t.monotonic_ns())
            t.advance(delay)
            fresh()
            report = await engine.poller.step()
            assert 0 < len(report.requested) <= 20
            if "99" in report.requested:
                position.append(start[-1])
            if i == 244:
                assert report.failure == Failure.THROTTLED
                assert not engine.snapshot("99") and engine.status == Status.DEGRADED
                continue
            assert engine.status == Status.READY
            if report.missing:
                assert i == 14 and len(report.missing) == 1
                assert not engine.snapshot(report.missing[0])
            assert report.received == report.usable
            assert set(report.ages_ns) == {network.latency}
            assert report.service_ns == network.latency
            assert report.stock_ages_ns == (0,) * len(report.usable)
            hits.update(report.usable)
        assert set(hits) == set(engine.poller.contracts)
        assert hits["99"] > max(n for key, n in hits.items() if key != "99")
        assert min(hits.values()) > 50
        if liquid_count == 36:
            assert hits["0"] > hits["40"]
        else:
            assert all(abs(n - hits["0"]) <= 2 for key, n in hits.items() if key != "99")
        assert (
            max(y - x for x, y in zip(position, position[1:], strict=False) if y - x < WINDOW)
            <= SECOND
        )
        assert start[245] - start[244] >= WINDOW
        assert all(y - x >= SECOND // 4 for x, y in zip(start, start[1:], strict=False))
        assert all(y - x >= WINDOW for x, y in zip(start, start[240:], strict=False))
        assert b.limits[Endpoint.OPTIONS].capacity == 240
        assert len(b.history) == 530 and len(engine.poller.history) == 530
        network.latency = 400_000_000
        t.advance(SECOND)
        await engine.poller.step()
        engine._select()
        assert engine.admission.limit == 20 and engine.poller.position == "99"
        network.latency = 600_000_000
        t.advance(SECOND)
        await engine.poller.step()
        engine._select()
        assert not engine.admission.sustainable and engine.status == Status.DEGRADED
        assert tuple(engine.poller.contracts) == ("99",)

    asyncio.run(run())


def _frozen_engine(*contracts):
    from optionsbeta.market_data.discovery import Universe

    feed = Feed()
    b = Budgets(feed.t, environment="production", sleep=feed.t.sleep)
    engine = MarketRuntime(
        UniverseConfig(tickers=("SIM",)),
        {"SIM": "US_STOCK"},
        b,
        HTTP(feed),
        feed,
        feed,
        synthetic=True,
        shortlist=5,
    )
    engine.universe = Universe(contracts=contracts, rejected=0, duplicates=0, pages=1, synthetic=True)
    engine._known = {c.instrument_id: c for c in contracts}
    return engine


def test_bind_frozen_shortlist_pins_exact_membership_and_select_never_widens():
    from optionsbeta.market_data.discovery import Universe
    from optionsbeta.market_data.sdk import ProviderError

    near = contract("NEAR", "NEAR")
    far = contract("FAR", "FAR", strike=200)
    farther = contract("FARTHER", "FARTHER", strike=300)
    engine = _frozen_engine(near, far, farther)
    with pytest.raises(ValueError):
        engine.bind_frozen_shortlist((contract("GHOST", "GHOST"),))
    assert engine._frozen_bound is False
    engine.bind_frozen_shortlist((far, farther))
    assert engine._frozen_bound is True
    assert set(engine.poller.contracts) == {"FAR", "FARTHER"}
    assert set(engine.state._contracts) == {"FAR", "FARTHER"}
    revision = engine.poller.revision
    # Dynamic ATM selection would pick NEAR; frozen membership must not change.
    engine._complete_books = lambda now: True
    engine._select()
    assert set(engine.poller.contracts) == {"FAR", "FARTHER"}
    assert engine.poller.revision == revision
    with pytest.raises(ValueError, match="frozen"):
        engine.monitor("NEAR")
    engine.monitor("FARTHER")
    assert engine.poller.position == "FARTHER"
    assert tuple(engine.poller.contracts) == ("FARTHER", "FAR")
    with pytest.raises(ValueError, match="already bound"):
        engine.bind_frozen_shortlist((near,))
    # A refreshed universe missing a frozen ID fails closed rather than substituting.
    engine.universe = Universe(contracts=(near, far), rejected=0, duplicates=0, pages=1, synthetic=True)
    with pytest.raises(ProviderError):
        engine._select()
    assert set(engine.poller.contracts) == {"FAR", "FARTHER"}


def test_bind_frozen_shortlist_rejects_changed_terms_and_duplicates():
    near = contract("NEAR", "NEAR")
    engine = _frozen_engine(near)
    with pytest.raises(ValueError):
        engine.bind_frozen_shortlist((near, near))
    with pytest.raises(ValueError):
        engine.bind_frozen_shortlist((near.model_copy(update={"strike": 101}),))
    with pytest.raises(ValueError):
        engine.bind_frozen_shortlist(())
    engine.bind_frozen_shortlist((near,))
    assert tuple(engine.poller.contracts) == ("NEAR",)
