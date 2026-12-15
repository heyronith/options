"""Synthetic message replay, isolated quality gates and redacted diagnostic checks."""

import asyncio
import json
from dataclasses import replace

import pytest
from conftest import synthetic
from test_mqtt import message
from test_runtime import Feed, runtime, until

from optionsbeta.market_data.diagnostics import Journal, RejectedBook
from optionsbeta.market_data.mqtt import _Bridge
from optionsbeta.market_data.rate_limit import SECOND
from optionsbeta.market_data.runtime import Status
from optionsbeta.market_data.state import Observation


def test_decoded_defects_are_local_but_losses_and_unknown_identity_are_fatal():
    async def run():
        log = Journal()
        g = log.begin(1, 1)
        b = _Bridge(8, lambda: 10_000_000, lambda: 0, g)
        for reason in ("one_sided", "zero_size", "size_format", "crossed", "future"):
            # now=10ms; future must exceed 150ms clock-uncertainty bound → 161ms.
            q = message(
                "161" if reason == "future" else "10",
                ask=".5" if reason == "crossed" else "2",
                size={"zero_size": "0", "size_format": "bad"}.get(reason, "1"),
            )
            if reason == "one_sided":
                q.asks.clear()
            b.message(None, "quote", q)
            invalid = await b.wait()
            assert isinstance(invalid, RejectedBook) and invalid.reason == reason
            assert not b.failure and b.pending_bad["SIM"] is invalid
        b.message(None, "notice", {"type": "1001", "drop": "3", "content": "sensitive"})
        assert b.failure and g.counts["reported_drops"] == 3
        other = _Bridge(8, lambda: 10_000_000, lambda: 0, g)
        q = message()
        q.basic.instrument_id = ""
        other.message(None, "quote", q)
        assert other.failure and g.counts["missing_identity"] == 1
        for i in range(2, 30):
            log.begin(i, i).hit("stale")
        with pytest.raises(ValueError):
            log.current.hit("sensitive")
        report = log.report()
        assert len(report["generations"]) == 16 and report["counts"]["stale"] == 28
        assert "sensitive" not in json.dumps(report)

    asyncio.run(asyncio.wait_for(run(), 2))


def test_instrument_suppression_without_reconnect_and_identity_gap():
    async def run():
        f = Feed()
        e = runtime(f)
        task = asyncio.create_task(e.run())
        try:
            await f.acks.get()
            f.push()
            await until(e, lambda: e.status == Status.READY)
            now = f.t.utc_now_ns()
            generation = e.state.generation
            for issue in ("one_sided", "stale", "future", "receipt_clock", "conflict"):
                now = f.t.utc_now_ns()
                item = Observation(
                    synthetic(timestamp_ns=now, bid="1.1"), now, "synthetic", "stock"
                )
                if issue == "one_sided":
                    item = RejectedBook("SIM", "stock", now, now, issue)
                if issue == "stale":
                    item = replace(item, quote=synthetic(timestamp_ns=now - 3 * SECOND))
                if issue == "future":
                    item = replace(
                        item, quote=synthetic(timestamp_ns=now + 150_000_001)
                    )
                if issue == "receipt_clock":
                    item = Observation(synthetic(timestamp_ns=now), now + 1, "synthetic", "stock")
                f.inbox.put_nowait(item)
                await until(e, lambda: e.snapshot(f.symbol) is None)
                assert e.stream.ready and e.stream.connected and e.state.generation == generation
                assert e.candles("SIM")
                f.push()
                # Advance past any future-suppression stamp (uncertainty bound + epsilon).
                f.t.advance(SECOND)
                f.push()
                await until(e, lambda: e.snapshot(f.symbol))
                assert e.snapshot(f.symbol).stock.quote.timestamp_ns == f.t.utc_now_ns()
            assert f.subscriptions == 1
            f.inbox.put_nowait(
                Observation(synthetic(timestamp_ns=now), now, "synthetic", "private")
            )
            assert await f.acks.get() == 2
            assert e.state.generation > generation and not e.snapshot(f.symbol)
            d = e.stream.journal.report()
            assert "private" not in json.dumps(d)
            assert d["counts"]["identity_mismatch"] == 1
            assert d["counts"]["quality_recovered"] == 5
            assert d["generations"][0]["failure_stage"] == "consume"
        finally:
            e.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


def test_queued_before_snapshot_and_conflict_require_newer_book():
    async def run():
        f = Feed()
        e = runtime(f)
        task = asyncio.create_task(e.run())
        try:
            await f.acks.get()
            n = f.t.utc_now_ns()
            for stamp in (n - 1, n):
                f.inbox.put_nowait(
                    Observation(synthetic(timestamp_ns=stamp, bid=".9"), n, "synthetic", "stock")
                )
            await until(e, lambda: "SIM" in e._bad)
            assert e.stream.connected and not e.stream.ready
            f.push()
            f.t.advance()
            f.push()
            await until(e, lambda: e.snapshot(f.symbol))
            assert e.stream.generation == 1
            counts = e.stream.journal.report()["counts"]
            assert counts["before_snapshot"] == 1 and counts["snapshot_conflict"] == 1
        finally:
            e.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))


def test_loss_is_local_to_one_underlying_and_its_dependent_pairs():
    from conftest import contract

    from optionsbeta.market_data.state import MarketState

    s = MarketState(max_instruments=4, candles_per_instrument=1, synthetic=True)
    s.replace(("AAA", "BBB"), (contract("OA", "A", "AAA"), contract("OB", "B", "BBB")))
    for q, key in (
        (synthetic("AAA"), "AAA"),
        (synthetic("BBB"), "BBB"),
        (synthetic("OA", 100, "A"), "A"),
        (synthetic("OB", 100, "B"), "B"),
    ):
        s.put_quote(key, Observation(q, 100, "synthetic"), max_provider_event_lag_ns=20)
    s.suppress("AAA", through_ns=102)

    def pair(stock, key):
        return s.synchronized(
            stock,
            key,
            now_ns=104,
            max_observation_age_ns=20,
            max_observation_skew_ns=10,
        )

    assert not pair("AAA", "A") and pair("BBB", "B")
    for stamp in (101, 102, 103):
        s.put_quote("AAA", Observation(synthetic("AAA", stamp), stamp, "synthetic"), max_provider_event_lag_ns=20)
        assert bool(pair("AAA", "A")) == (stamp > 102)
        assert pair("BBB", "B")


def test_bounded_depth_retry_without_second_subscription():
    async def run():
        feed = Feed()
        engine = runtime(feed)
        calls = 0

        async def depth(*args):
            nonlocal calls
            calls += 1
            result = await feed.depth(*args)
            if calls <= 2:
                result["asks"] = []
            return result

        engine.queries.depth = depth
        task = asyncio.create_task(engine.run())
        try:
            await feed.acks.get()
            feed.push()
            await until(engine, lambda: engine.snapshot(feed.symbol))
            counts = engine.stream.journal.report()["counts"]
            assert counts["depth_one_sided"] == counts["depth_retry"] == 2
            assert feed.subscriptions == 1
        finally:
            engine.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 3))
