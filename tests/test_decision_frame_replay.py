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


def _candle_content_digest(candle: Candle) -> str:
    import hashlib
    from decimal import Decimal

    payload = {
        "open": format(Decimal(str(candle.open)), "f"),
        "high": format(Decimal(str(candle.high)), "f"),
        "low": format(Decimal(str(candle.low)), "f"),
        "close": format(Decimal(str(candle.close)), "f"),
        "volume": format(Decimal(str(candle.volume)), "f"),
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _live_candle_refs(engine: MarketRuntime, coverage: DualCoverage) -> list[dict]:
    refs: list[dict] = []
    for snap in coverage.observational:
        if not isinstance(snap.stock.quote, UnderlyingQuote):
            continue
        for item in engine.candles(snap.stock.quote.symbol):
            if item.candle.is_complete and item.available_ns >= item.candle.end_ns:
                refs.append(
                    {
                        "instrument_id": str(item.candle.instrument_id),
                        "start_ns": int(item.candle.start_ns),
                        "end_ns": int(item.candle.end_ns),
                        "content_digest": _candle_content_digest(item.candle),
                    }
                )
    return refs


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

        for _ in range(4):
            coverage = engine.measure()
            expected = list(engine.poller.contracts.keys())
            if not coverage.clock_ok:
                kind = FrameKind.CLOCK_FAULT
            elif coverage.observational:
                kind = FrameKind.PAIRED
            else:
                kind = FrameKind.NO_PAIR
            live_views.append(
                live_view_from_coverage(
                    coverage,
                    frame_seq=bridge.stats.frames_attempted + 1,
                    run_id="frame-run",
                    clock_domain_id="synth-domain",
                    frame_kind=kind,
                    expected_symbols=expected,
                    candle_refs=_live_candle_refs(engine, coverage),
                )
            )
            bridge.publish_measure(coverage, runtime=engine)
            feed.push()
            await asyncio.sleep(0)

        bridge.close_run(runtime=engine, cutoff_ns=live_views[-1].cutoff_ns + 1)
        tap.close(wait=True)
        assert tap.stats.worker_failed == 0, tap.stats.failure_summary()
        assert len(published) > 0
        assert bridge.stats.frames_attempted == 4

        report = reconstruct_all(tmp_path / "data", fence=fence)
        assert report.termination == "closed"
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


def test_runtime_clock_fault_no_pair_and_reconnect_equivalence(tmp_path: Path) -> None:
    """Force actual runtime transitions; assert independent reconstruction equivalence."""

    async def scenario() -> None:
        # --- clock fault ---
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

        fence, _, tap, bridge, published = _publish_tap(tmp_path)
        paired = engine.measure()
        assert paired.clock_ok and paired.observational
        live_paired = live_view_from_coverage(
            paired,
            frame_seq=1,
            run_id="frame-run",
            clock_domain_id="synth-domain",
            frame_kind=FrameKind.PAIRED,
            expected_symbols=list(engine.poller.contracts.keys()),
        )
        bridge.publish_measure(paired, runtime=engine)

        clock.jump_utc(-(SECOND))
        faulted = engine.measure()
        assert not faulted.clock_ok
        live_fault = live_view_from_coverage(
            faulted,
            frame_seq=2,
            run_id="frame-run",
            clock_domain_id="synth-domain",
            frame_kind=FrameKind.CLOCK_FAULT,
            expected_symbols=list(engine.poller.contracts.keys()),
            gap_id=f"clock-fault-{faulted.cutoff_ns}",
        )
        bridge.publish_measure(faulted, runtime=engine)
        bridge.close_run(runtime=engine, cutoff_ns=faulted.cutoff_ns + 1)
        tap.close(wait=True)
        report = reconstruct_all(tmp_path / "data", fence=fence)
        assert report.termination == "closed"
        by_kind = {v.frame_kind: v for v in report.views}
        assert FrameKind.PAIRED in by_kind and FrameKind.CLOCK_FAULT in by_kind
        assert views_equivalent(live_fault, by_kind[FrameKind.CLOCK_FAULT])
        engine.stop()
        await task

        # --- no-pair via omit (empty observational after revoke) ---
        feed2 = Feed()
        engine2 = runtime(feed2)
        task2 = asyncio.create_task(engine2.run())
        await feed2.acks.get()
        feed2.push()
        await until(engine2, lambda: engine2.status == Status.READY)
        fence2, _, tap2, bridge2, _ = _publish_tap(tmp_path / "nopair")
        feed2.omit = True
        feed2.t.advance(2 * SECOND)
        feed2.push()
        await until(engine2, lambda: bool(engine2.poller.failed))
        empty = engine2.measure()
        assert empty.clock_ok and not empty.observational
        live_empty = live_view_from_coverage(
            empty,
            frame_seq=1,
            run_id="frame-run",
            clock_domain_id="synth-domain",
            frame_kind=FrameKind.NO_PAIR,
            expected_symbols=list(engine2.poller.contracts.keys()),
        )
        bridge2.publish_measure(empty, runtime=engine2)
        bridge2.close_run(runtime=engine2, cutoff_ns=empty.cutoff_ns + 1)
        tap2.close(wait=True)
        report2 = reconstruct_all(tmp_path / "nopair" / "data", fence=fence2)
        assert report2.views
        assert report2.views[0].frame_kind is FrameKind.NO_PAIR
        assert views_equivalent(live_empty, report2.views[0])
        engine2.stop()
        await task2

        # --- reconnect after ConnectionError recovery ---
        feed3 = Feed()
        engine3 = runtime(feed3)
        task3 = asyncio.create_task(engine3.run())
        await feed3.acks.get()
        feed3.push()
        await until(engine3, lambda: engine3.status == Status.READY)
        fence3, _, tap3, bridge3, _ = _publish_tap(tmp_path / "reconnect")
        first = engine3.measure()
        assert first.observational
        gen0 = first.observational[0].stream_generation
        live_first = live_view_from_coverage(
            first,
            frame_seq=1,
            run_id="frame-run",
            clock_domain_id="synth-domain",
            frame_kind=FrameKind.PAIRED,
            expected_symbols=list(engine3.poller.contracts.keys()),
        )
        bridge3.publish_measure(first, runtime=engine3)
        feed3.inbox.put_nowait(ConnectionError())
        await feed3.acks.get()
        assert engine3.status != Status.READY
        # Advance past recovery depth stamp so MQTT clears _recovered (equal-stamp
        # synthetic vs depth content otherwise conflicts and READY never returns).
        feed3.t.advance(SECOND)
        feed3.push()
        await until(engine3, lambda: engine3.status == Status.READY)
        await until(engine3, lambda: bool(engine3.candles("SIM")))
        second = engine3.measure()
        assert second.observational
        gen1 = second.observational[0].stream_generation
        assert gen1 != gen0, "reconnect must advance stream generation"
        live_second = live_view_from_coverage(
            second,
            frame_seq=2,
            run_id="frame-run",
            clock_domain_id="synth-domain",
            frame_kind=FrameKind.RECONNECT,
            expected_symbols=list(engine3.poller.contracts.keys()),
            candle_refs=_live_candle_refs(engine3, second),
            gap_id=f"reconnect-{gen0}-to-{gen1}@{second.cutoff_ns}",
        )
        bridge3.publish_measure(second, runtime=engine3)
        assert bridge3.stats.frames_attempted >= 2
        bridge3.close_run(runtime=engine3, cutoff_ns=second.cutoff_ns + 1)
        tap3.close(wait=True)
        report3 = reconstruct_all(tmp_path / "reconnect" / "data", fence=fence3)
        recon_reconnect = next(v for v in report3.views if v.frame_kind is FrameKind.RECONNECT)
        assert views_equivalent(live_second, recon_reconnect)
        engine3.stop()
        await task3

    asyncio.run(asyncio.wait_for(scenario(), 30))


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


def test_run_watermark_detects_trailing_loss_without_caller_attempted(tmp_path: Path) -> None:
    """Durable close_run watermark makes trailing drops visible offline (no in-memory count)."""
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    producer = TrustedSyntheticProducer(fence)
    publisher.publish(
        [
            producer.decision_frame(
                sequence=1,
                cutoff_ns=1000,
                mono_ns=100,
                run_id="r",
                attempted_so_far=1,
            )
        ]
    )
    # Measure frames 2–3 dropped under pressure; only the run watermark remains.
    publisher.publish(
        [
            producer.decision_frame(
                sequence=4,
                cutoff_ns=4000,
                mono_ns=400,
                run_id="r",
                frame_kind=FrameKind.NO_PAIR,
                attempted_so_far=3,
                run_closed=True,
                lost_before_json="[[2,3]]",
            )
        ]
    )
    report = reconstruct_all(tmp_path / "data", fence=fence)
    assert report.termination == "incomplete"
    assert report.missing_frame_sequences == (2, 3)
    assert report.lost_intervals == ((2, 3),)
    assert not report.sequence_complete
    assert len(report.views) == 1


def test_ambiguous_multi_run_reconstruction_rejected(tmp_path: Path) -> None:
    """Unclosed run A must not be masked by closed run B via a flat termination flag."""
    import pytest

    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    producer = TrustedSyntheticProducer(fence)
    publisher.publish(
        [
            producer.decision_frame(
                sequence=1,
                cutoff_ns=1000,
                mono_ns=100,
                run_id="A",
                attempted_so_far=1,
            )
        ]
    )
    publisher.publish(
        [
            producer.decision_frame(
                sequence=1,
                cutoff_ns=2000,
                mono_ns=200,
                run_id="B",
                attempted_so_far=1,
            )
        ]
    )
    publisher.publish(
        [
            producer.decision_frame(
                sequence=2,
                cutoff_ns=3000,
                mono_ns=300,
                run_id="B",
                frame_kind=FrameKind.NO_PAIR,
                attempted_so_far=1,
                run_closed=True,
            )
        ]
    )
    with pytest.raises(ValueError, match="ambiguous multi-run/domain"):
        reconstruct_all(tmp_path / "data", fence=fence)

    report_a = reconstruct_all(
        tmp_path / "data", fence=fence, run_id="A", clock_domain_id="synth-domain"
    )
    assert report_a.termination == "unknown"
    assert not report_a.sequence_complete
    assert len(report_a.views) == 1

    report_b = reconstruct_all(
        tmp_path / "data", fence=fence, run_id="B", clock_domain_id="synth-domain"
    )
    assert report_b.termination == "closed"
    assert report_b.sequence_complete
    assert len(report_b.views) == 1


def test_watermark_all_measure_frames_dropped(tmp_path: Path) -> None:
    """All-dropped measures with only a watermark remain incomplete offline."""
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    producer = TrustedSyntheticProducer(fence)
    publisher.publish(
        [
            producer.decision_frame(
                sequence=4,
                cutoff_ns=4000,
                mono_ns=400,
                run_id="r",
                frame_kind=FrameKind.NO_PAIR,
                attempted_so_far=3,
                run_closed=True,
                lost_before_json="[[1,3]]",
            )
        ]
    )
    report = reconstruct_all(tmp_path / "data", fence=fence)
    assert report.termination == "incomplete"
    assert report.missing_frame_sequences == (1, 2, 3)
    assert report.lost_intervals == ((1, 3),)
    assert report.views == ()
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

    class _SynthRuntime:
        class state:
            synthetic = True

    rt = _SynthRuntime()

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
    ref1 = bridge._enqueue_candle(
        first, cutoff_ns=60_000_000_000, session_date="2026-12-15", runtime=rt  # type: ignore[arg-type]
    )
    assert ref1 is not None and ref1["revision"] == 0 and ref1["sequence"] == 1
    ref_same = bridge._enqueue_candle(
        first, cutoff_ns=60_000_000_001, session_date="2026-12-15", runtime=rt  # type: ignore[arg-type]
    )
    assert ref_same is not None
    assert ref_same["unchanged"] is True
    assert ref_same["sequence"] == 1  # durable prior row, never None

    class _DropTap:
        def try_enqueue(self, capture):
            return TapResult.DROPPED_GAP

    bridge._tap = _DropTap()  # type: ignore[assignment]
    changed = _obs(high="1.50", close="1.40", volume="11", available_ns=60_000_000_100)
    dropped = bridge._enqueue_candle(
        changed, cutoff_ns=60_000_000_100, session_date="2026-12-15", runtime=rt  # type: ignore[arg-type]
    )
    assert dropped is not None
    assert dropped["enqueue_status"] == "dropped"
    assert (str("SIM"), 1, 60_000_000_000) in bridge._seen_candle
    assert bridge._seen_candle[(str("SIM"), 1, 60_000_000_000)][0] == 0  # not bumped

    bridge._tap = _Tap()  # type: ignore[assignment]
    ref2 = bridge._enqueue_candle(
        changed, cutoff_ns=60_000_000_100, session_date="2026-12-15", runtime=rt  # type: ignore[arg-type]
    )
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
