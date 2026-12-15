"""Offline integrated exercise with synthetic quotes and a controlled virtual clock."""

import asyncio
import json
from datetime import date

from test_runtime import HTTP, Feed, until

from optionsbeta.config import UniverseConfig
from optionsbeta.market_data.probe import probe
from optionsbeta.market_data.rate_limit import WINDOW, Budgets
from optionsbeta.market_data.runtime import MarketRuntime, Status
from optionsbeta.market_data.sessions import SECOND, instant
from optionsbeta.market_data.validation import (
    distribution,
    exercise,
    peak_window,
    session_window,
)


def test_guard_before_credentials_and_quantiles(monkeypatch):
    close = instant(date(2026, 12, 24), 13)
    assert not session_window(close)
    assert session_window(close - 601 * SECOND) and not session_window(close - 600 * SECOND)
    assert not session_window(instant(date(2026, 12, 25), 11))

    def reject(key):
        raise AssertionError("attempted credential read")

    monkeypatch.setattr("optionsbeta.market_data.probe.SystemClock.utc_now_ns", lambda self: close)
    assert probe(
        authorized=True, regular=True, environment="production", stock="AAPL", getenv=reject
    ) == {"status": "outside_validation_window"}
    assert peak_window([0, 1, WINDOW, WINDOW + 1, 2 * WINDOW]) == 2
    assert distribution([]) == {"n": 0}
    assert distribution(list(range(100, 0, -1))) == {
        "n": 100,
        "p50": 50,
        "p95": 95,
        "p99": 99,
        "max": 100,
    }


def test_controller_drives_two_live_generations_of_synthetic_runtime():
    async def run():
        class Stream(Feed):
            healthy = True

            async def subscribe(self, symbols):
                self.healthy = True
                await super().subscribe(symbols)

            def reconnect(self):
                self.healthy = False
                self.inbox.put_nowait(ConnectionError())

        feed = Stream()
        t = feed.t
        b = Budgets(t, environment="production", sleep=t.sleep)
        await b.warmup()
        engine = MarketRuntime(
            UniverseConfig(tickers=("SIM",)),
            {"SIM": "US_STOCK"},
            b,
            HTTP(feed),
            feed,
            feed,
            synthetic=True,
        )
        samples = 0

        async def tick(delay):
            nonlocal samples
            assert delay == 1
            if samples in (0, 65):
                await feed.acks.get()
            t.advance(SECOND)
            feed.push()
            samples += 1
            await until(
                engine,
                lambda: (
                    engine.status == Status.READY
                    and engine.snapshot("FAR")
                    and engine.snapshot("FAR").stock.received_ns == t.utc_now_ns()
                ),
            )

        b.sleep = tick
        report = await exercise(engine, feed.reconnect)
        assert report["status"] == "exercise_observed"
        assert report["gap_blocked"] and report["recovered"] and report["generations"] == 2
        assert report["multi_symbol_batches"] > 2 and report["requests"] > 50
        assert report["usable"] == report["received"] == report["requested"]
        assert report["sample_count"] == 130 and report["paced"]
        assert report["latency_ns"]["n"] == report["requests"]
        assert engine.status == Status.STOPPED and feed.closed == 2
        assert "SIM-OPT" not in json.dumps(report)

    asyncio.run(asyncio.wait_for(run(), 3))
