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
        assert report["reconnect_to_first_pair_ns"] == 2 * SECOND
        assert report["reconnect_to_first_observed_pair_ns"] == 2 * SECOND
        assert report["first_65"]["with_pairs"] == report["last_65"]["with_pairs"] == 65
        assert report["observational_first_65"]["with_pairs"] == 65
        assert report["observational_overall"]["with_pairs"] == report["overall"]["with_pairs"]
        assert report["overall"]["longest_available_samples"] == 130
        assert report["overall"]["candle_samples"] > 0
        assert report["received_fraction"] == report["usable_fraction"] == 1
        assert report["event_time_baseline_is_heuristic"] is True
        assert report["provider_valid_as_of"] == "unavailable"
        assert "post_warmup_excluding_recovery" in report
        assert "observational_post_warmup_excluding_recovery" in report
        assert "observational_post_warmup_common_recovery_window" in report
        assert report["recovery_slots_excluded"] == report["observational_recovery_slots_excluded"]
        assert "source_change_accepted" in report and "unchanged_reobservations" in report
        assert report["sample_count"] == 130 and report["paced"]
        assert report["latency_ns"]["n"] == report["requests"]
        assert engine.status == Status.STOPPED and feed.closed == 2
        assert "SIM-OPT" not in json.dumps(report)

    asyncio.run(asyncio.wait_for(run(), 3))


def test_sparse_coverage_distinguishes_admission_from_temporal_availability():
    from optionsbeta.market_data.validation import coverage

    result = coverage([0, 0, 1, 0, 2, 2], [0, 0, 2, 2, 2, 2], [0, 1, 1, 0, 2, 3])
    assert result["available_fraction"] == 0.5
    assert result["synchronized_fraction"] == 5 / 8
    assert result["longest_empty_samples"] == result["longest_available_samples"] == 2
    assert result["candle_samples"] == 4
    assert coverage([0], [0], [0])["synchronized_fraction"] is None


def test_staged_pilot_equity_first_fixed_liquidity_and_obsolete_screen():
    from decimal import Decimal

    from conftest import synthetic
    from test_discovery import NOW, synthetic_row
    from test_polling import Time

    from optionsbeta.core.schemas import OptionContract
    from optionsbeta.market_data.discovery import Universe
    from optionsbeta.market_data.pilot import prepare
    from optionsbeta.market_data.state import Observation
    from optionsbeta.market_data.webull_contracts import documented_row

    async def run(mode):
        feed = Feed()
        t = Time(NOW)
        b = Budgets(t, environment="production", sleep=t.sleep)
        await b.warmup()
        e = MarketRuntime(
            UniverseConfig(tickers=("SIM",)),
            {"SIM": "US_STOCK"},
            b,
            HTTP(feed),
            feed,
            feed,
            synthetic=True,
            staged=True,
            shortlist=5,
        )
        lifecycle = e.stream.lifecycle
        lifecycle.connected()
        lifecycle.acknowledged()
        lifecycle.snapshot_received()
        lifecycle.recovered(t.utc_now_ns())

        def update():
            now = t.utc_now_ns()
            e._consume(Observation(synthetic(timestamp_ns=now), now, "synthetic", "stock"))

        update()
        start = t.monotonic_ns()
        terms = OptionContract.model_validate(documented_row(synthetic_row(), NOW))
        universe = tuple(
            terms.model_copy(
                update=dict(
                    underlying="SIM",
                    strike=Decimal(i + 1),
                    deliverable="100 shares SIM",
                    instrument_id=str(i),
                    option_symbol=str(i),
                )
            )
            for i in range(12)
        )

        async def discover(now):
            assert t.monotonic_ns() - start == 35 * SECOND
            return Universe(universe, 0, 0, 1, True)

        e.discovery.refresh = discover

        async def tick(delay):
            await t.sleep(delay)
            update()

        b.sleep = tick

        async def quotes(symbols):
            assert len(symbols) == 10 and not e.poller.contracts
            if mode == "gap":
                e.stream.generation += 1
            return tuple(
                synthetic(
                    s,
                    t.utc_now_ns() - 3 * SECOND,
                    s,
                    bid=".99",
                    ask="1",
                    bid_size=1 if mode == "thin" else 10 + int(s),
                    ask_size=20,
                )
                for s in symbols
            )

        feed.get_option_snapshots = quotes
        result = {}
        ok = await prepare(e, "SIM", result)
        assert result["equity_only"]["fresh"] == 35
        if mode == "ok":
            assert ok and result["screen"]["liquid"] == 10
            assert set(e.poller.contracts) == set("56789")
            assert all(e.state.latest(s, t.utc_now_ns(), 10 * SECOND) is None for s in "56789")
        else:
            assert not ok and not e.poller.contracts
            assert result["stage_failure"] == (
                "obsolete" if mode == "gap" else "insufficient_liquidity_or_stock"
            )

    for mode in ("ok", "thin", "gap"):
        asyncio.run(run(mode))


def test_approved_pilot_gates_include_boundaries_and_reject_missing_data():
    from optionsbeta.market_data.validation import pilot_gates, strict_diagnostic_gates

    assert not any(pilot_gates({}).values())
    steady = dict(
        samples=120, admitted_count=600, with_pairs=114, pair_count=480, candle_samples=114
    )
    r = dict(
        observational_post_warmup_excluding_recovery=steady,
        post_warmup_excluding_recovery=steady,
        sample_count=130,
        recovered=True,
        gap_blocked=True,
        reconnect_to_first_observed_pair_ns=20 * SECOND,
        reconnect_to_first_pair_ns=20 * SECOND,
        forced_reconnect=True,
        generations=2,
        gaps=1,
        overflows=0,
        paced=True,
        remaining_slots_at_peak=0,
        failures={},
    )
    assert all(pilot_gates(r).values())
    assert all(strict_diagnostic_gates(r).values())
    for key in ("with_pairs", "pair_count", "candle_samples"):
        assert not all(
            pilot_gates(
                dict(
                    r,
                    observational_post_warmup_excluding_recovery=steady | {key: steady[key] - 1},
                )
            ).values()
        )
    for change in (
        dict(generations=3),
        dict(gap_blocked=False),
        dict(sample_count=129),
        dict(reconnect_to_first_observed_pair_ns=20 * SECOND + 1),
        dict(reconnect_to_first_observed_pair_ns=None),
        dict(failures={"throttled": 1}),
        dict(paced=False),
    ):
        assert not all(pilot_gates(r | change).values())
