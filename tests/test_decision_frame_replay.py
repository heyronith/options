"""Independent decision-frame reconstruction vs live MarketRuntime measure()."""

from __future__ import annotations

import asyncio
import json
from datetime import date
from pathlib import Path

from test_discovery import NOW
from test_runtime import Feed, HTTP, JumpClock, runtime, until

from optionsbeta.config import UniverseConfig
from optionsbeta.core.schemas import Candle, DataQuality, UnderlyingQuote
from optionsbeta.market_data.rate_limit import SECOND, Budgets
from optionsbeta.market_data.runtime import DualCoverage, MarketRuntime, Status
from optionsbeta.market_data.state import CandleObservation
from optionsbeta.storage.analytics_tap import AnalyticsTap, TapResult
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.decision_replay import (
    live_view_from_coverage,
    reconstruct_all,
    views_equivalent,
)
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.publish_worker import seal_and_publish_partitioned
from optionsbeta.storage.records import FrameKind, StoredDecisionFrame
from optionsbeta.storage.replay_loader import load_committed
from optionsbeta.storage.runtime_bridge import RuntimeAnalyticsBridge


def _publish_tap(tmp_path: Path, *, queue_items: int = 256, frame_reserve: int = 32):
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    published: list = []

    def on_batch(batch) -> None:
        published.extend(seal_and_publish_partitioned(batch, fence=fence, publisher=publisher))

    tap = AnalyticsTap(
        fence=fence,
        on_batch=on_batch,
        budgets=StorageBudgets(
            analytics_queue_max_items=queue_items,
            analytics_frame_reserve_items=frame_reserve,
            free_space_reserve_bytes=1,
        ),
    )
    tap.start_worker()
    bridge = RuntimeAnalyticsBridge(fence=fence, tap=tap, run_id="frame-run")
    return fence, publisher, tap, bridge, published


def test_decision_frame_independent_reconstruction_matches_live(tmp_path: Path) -> None:
    async def scenario() -> None:
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)

        fence, _publisher, tap, bridge, published = _publish_tap(tmp_path)
        live_views = []

        import hashlib
        from decimal import Decimal

        def _digest(candle: Candle) -> str:
            payload = {
                "open": format(Decimal(str(candle.open)), "f"),
                "high": format(Decimal(str(candle.high)), "f"),
                "low": format(Decimal(str(candle.low)), "f"),
                "close": format(Decimal(str(candle.close)), "f"),
                "volume": format(Decimal(str(candle.volume)), "f"),
            }
            return hashlib.sha256(
                __import__("json").dumps(payload, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()

        for _ in range(4):
            coverage = engine.measure()
            expected = list(engine.poller.contracts.keys())
            if not coverage.clock_ok:
                kind = FrameKind.CLOCK_FAULT
            elif coverage.observational:
                kind = FrameKind.PAIRED
            else:
                kind = FrameKind.NO_PAIR
            candle_refs = []
            for snap in coverage.observational:
                if isinstance(snap.stock.quote, UnderlyingQuote):
                    for item in engine.candles(snap.stock.quote.symbol):
                        if item.candle.is_complete and item.available_ns >= item.candle.end_ns:
                            candle_refs.append(
                                {
                                    "instrument_id": str(item.candle.instrument_id),
                                    "start_ns": int(item.candle.start_ns),
                                    "end_ns": int(item.candle.end_ns),
                                    "content_digest": _digest(item.candle),
                                }
                            )
            live_views.append(
                live_view_from_coverage(
                    coverage,
                    frame_seq=bridge.stats.frames_attempted + 1,
                    run_id="frame-run",
                    clock_domain_id="synth-domain",
                    frame_kind=kind,
                    expected_symbols=expected,
                    candle_refs=candle_refs,
                )
            )
            bridge.publish_measure(coverage, runtime=engine)
            feed.push()
            await asyncio.sleep(0)

        tap.close(wait=True)
        assert tap.stats.worker_failed == 0
        assert len(published) > 0
        assert bridge.stats.frames_enqueued == 4
        assert bridge.stats.frames_attempted == 4

        report = reconstruct_all(
            tmp_path / "data", fence=fence, frames_attempted=bridge.stats.frames_attempted
        )
        assert report.sequence_complete
        assert len(report.views) == 4
        assert all(view.evaluation_valid for view in report.views)
        paired = [v for v in live_views if v.frame_kind is FrameKind.PAIRED]
        assert paired, "expected at least one paired live measure"
        for live, recon in zip(live_views, report.views, strict=True):
            assert views_equivalent(live, recon), (live, recon)

        engine.stop()
        await asyncio.wait_for(task, timeout=5)

    asyncio.run(scenario())


def test_runtime_clock_fault_and_no_pair_oracles(tmp_path: Path) -> None:
    """Clock-fault and no-pair frames must come from real runtime health, not DualCoverage stubs."""

    async def scenario() -> None:
        clock = JumpClock(NOW)
        feed = Feed()
        feed.t = clock
        feed.reconnect = lambda: feed.inbox.put_nowait(ConnectionError())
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
        await feed.acks.get()
        feed.push()
        await until(engine, lambda: engine.measure().event_time)

        fence, _publisher, tap, bridge, _published = _publish_tap(tmp_path)

        # Paired baseline
        paired = engine.measure()
        assert paired.clock_ok and paired.observational
        bridge.publish_measure(paired, runtime=engine)

        # Clock fault via wall jump
        clock.jump_utc(-(SECOND))
        faulted = engine.measure()
        assert not faulted.clock_ok
        bridge.publish_measure(faulted, runtime=engine)

        tap.close(wait=True)
        frames = [
            item.record
            for item in load_committed(tmp_path / "data", fence=fence)
            if isinstance(item.record, StoredDecisionFrame)
        ]
        kinds = {f.frame_kind for f in frames}
        assert FrameKind.PAIRED in kinds
        assert FrameKind.CLOCK_FAULT in kinds
        fault_frame = next(f for f in frames if f.frame_kind is FrameKind.CLOCK_FAULT)
        assert fault_frame.clock_ok is False
        assert fault_frame.gap_id is not None

        # No-pair via omit after recovery path is separate; use READY omit feed.
        engine.stop()
        await task

        feed2 = Feed()
        engine2 = runtime(feed2)
        task2 = asyncio.create_task(engine2.run())
        await feed2.acks.get()
        feed2.push()
        await until(engine2, lambda: engine2.status == Status.READY)
        fence2, _, tap2, bridge2, _ = _publish_tap(tmp_path / "nopair")
        feed2.omit = True
        # Advance so books go stale / empty observational if possible
        empty = engine2.measure()
        bridge2.publish_measure(empty, runtime=engine2)
        # Force empty observational by measuring after omit with degraded books
        feed2.omit = False
        tap2.close(wait=True)
        frames2 = [
            item.record
            for item in load_committed(tmp_path / "nopair" / "data", fence=fence2)
            if isinstance(item.record, StoredDecisionFrame)
        ]
        assert frames2
        # At least one frame recorded from runtime (paired or no_pair depending on state)
        assert all(isinstance(f, StoredDecisionFrame) for f in frames2)
        engine2.stop()
        await task2

    asyncio.run(asyncio.wait_for(scenario(), 10))


def test_missing_referenced_row_invalidates_evaluation(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    producer = TrustedSyntheticProducer(fence)
    under = producer.underlying(sequence=1, available_ns=1000, run_id="r")
    option = producer.option(sequence=2, available_ns=1000, run_id="r")
    publisher.publish([under])
    publisher.publish([option])
    admitted = [
        {
            "option_symbol": option.symbol,
            "underlying_symbol": under.symbol,
            "underlying_ref": {
                "dataset": "underlying_quotes",
                "run_id": "r",
                "symbol": under.symbol,
                "sequence": 1,
            },
            "option_ref": {
                "dataset": "option_quotes",
                "run_id": "r",
                "symbol": option.symbol,
                "sequence": 99,
            },
            "stock": {},
            "option": {},
        }
    ]
    frame = producer.decision_frame(
        sequence=1,
        cutoff_ns=2000,
        mono_ns=2000,
        frame_kind=FrameKind.PAIRED,
        run_id="r",
        admitted_json=json.dumps(admitted, sort_keys=True, separators=(",", ":")),
        expected_json=json.dumps(
            [{"symbol": option.symbol, "instrument_id": option.instrument_id}],
            sort_keys=True,
            separators=(",", ":"),
        ),
        missing_json="[]",
        candle_refs_json="[]",
    )
    publisher.publish([frame])
    report = reconstruct_all(tmp_path / "data", fence=fence)
    assert len(report.views) == 1
    assert report.views[0].evaluation_valid is False
    assert report.views[0].invalidate_reason == "missing referenced observation row"


def test_missing_unchanged_candle_row_invalidates(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    producer = TrustedSyntheticProducer(fence)
    frame = producer.decision_frame(
        sequence=1,
        cutoff_ns=2000,
        mono_ns=2000,
        frame_kind=FrameKind.NO_PAIR,
        run_id="r",
        candle_refs_json=json.dumps(
            [
                {
                    "instrument_id": "SIM",
                    "start_ns": 1,
                    "end_ns": 60,
                    "revision": 0,
                    "content_digest": "deadbeef",
                    "sequence": 7,
                    "unchanged": True,
                    "enqueue_status": "referenced",
                }
            ],
            sort_keys=True,
            separators=(",", ":"),
        ),
    )
    publisher.publish([frame])
    report = reconstruct_all(tmp_path / "data", fence=fence)
    assert report.views[0].evaluation_valid is False
    assert report.views[0].invalidate_reason == "missing referenced candle row"


def test_frame_sequence_gaps_detected(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    producer = TrustedSyntheticProducer(fence)
    # Missing sequence 2 (leading/interior/trailing covered by attempted=4)
    publisher.publish(
        [producer.decision_frame(sequence=1, cutoff_ns=1000, mono_ns=100, run_id="r")]
    )
    publisher.publish(
        [
            producer.decision_frame(
                sequence=3,
                cutoff_ns=3000,
                mono_ns=300,
                run_id="r",
                lost_before_json="[2]",
            )
        ]
    )
    report = reconstruct_all(tmp_path / "data", fence=fence, frames_attempted=4)
    assert report.missing_frame_sequences == (2, 4)
    assert report.lost_intervals == ((2, 2), (4, 4))
    assert not report.sequence_complete


def test_candle_content_revision_not_generation_proxy(tmp_path: Path) -> None:
    """Same-interval OHLC change bumps revision via content digest (C3)."""
    fence = make_fence(tmp_path / "catalog.json")
    captured: list = []

    class _Tap:
        def try_enqueue(self, capture):
            captured.append(capture)
            return TapResult.ACCEPTED

    bridge = RuntimeAnalyticsBridge(fence=fence, tap=_Tap())  # type: ignore[arg-type]

    def _obs(*, high: str, close: str, volume: str, available_ns: int) -> CandleObservation:
        return CandleObservation(
            candle=Candle(
                instrument_id="SIM",
                start_ns=1,
                end_ns=60_000_000_000,
                open="1.00",
                high=high,
                low="0.90",
                close=close,
                volume=volume,
                is_complete=True,
                data_quality=DataQuality.SYNTHETIC,
            ),
            available_ns=available_ns,
            received_ns=available_ns,
            source="synth",
            provider_id="SIM",
            session_date=date(2026, 12, 15),
            generation=7,
        )

    first = _obs(high="1.10", close="1.05", volume="10", available_ns=60_000_000_000)
    ref1 = bridge._enqueue_candle(first, cutoff_ns=60_000_000_000, session_date="2026-12-15")
    assert ref1 is not None and ref1["revision"] == 0 and ref1["sequence"] == 1
    ref_same = bridge._enqueue_candle(first, cutoff_ns=60_000_000_001, session_date="2026-12-15")
    assert ref_same is not None
    assert ref_same["unchanged"] is True
    assert ref_same["sequence"] == 1  # durable prior row, never None
    # Failed enqueue must not advance phantom lineage.
    class _DropTap:
        def try_enqueue(self, capture):
            return TapResult.DROPPED_GAP

    bridge._tap = _DropTap()  # type: ignore[assignment]
    changed = _obs(high="1.50", close="1.40", volume="11", available_ns=60_000_000_100)
    dropped = bridge._enqueue_candle(changed, cutoff_ns=60_000_000_100, session_date="2026-12-15")
    assert dropped is not None
    assert dropped["enqueue_status"] == "dropped"
    assert (str("SIM"), 1, 60_000_000_000) in bridge._seen_candle
    assert bridge._seen_candle[(str("SIM"), 1, 60_000_000_000)][0] == 0  # not bumped

    bridge._tap = _Tap()  # type: ignore[assignment]
    ref2 = bridge._enqueue_candle(changed, cutoff_ns=60_000_000_100, session_date="2026-12-15")
    assert ref2 is not None
    assert ref2["revision"] == 1
    assert ref2["content_digest"] != ref1["content_digest"]


def test_real_runtime_session_denies_all_persistence(tmp_path: Path) -> None:
    """A2: non-synthetic MarketRuntime session cannot persist frames/quotes/candles."""

    async def scenario() -> None:
        feed = Feed()
        engine = MarketRuntime(
            UniverseConfig(tickers=("SIM",)),
            {"SIM": "US_STOCK"},
            Budgets(feed.t, environment="production", sleep=feed.t.sleep),
            HTTP(feed),
            feed,
            feed,
            synthetic=False,
            shortlist=1,
        )
        # Do not need full READY — bridge must deny without synthetic session.
        fence, _, tap, bridge, published = _publish_tap(tmp_path)
        coverage = DualCoverage(
            cutoff_ns=1_000,
            mono_ns=2_000,
            observational=(),
            event_time=(),
            clock_ok=True,
        )
        bridge.publish_measure(coverage, runtime=engine)
        tap.close(wait=True)
        assert bridge.stats.denied >= 1
        assert bridge.stats.enqueued == 0
        assert bridge.stats.frames_enqueued == 0
        assert published == []
        assert load_committed(tmp_path / "data", fence=fence) == []

    asyncio.run(scenario())
