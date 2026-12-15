"""Independent decision-frame reconstruction vs live MarketRuntime measure()."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from test_runtime import Feed, runtime, until

from optionsbeta.market_data.runtime import Status
from optionsbeta.storage.analytics_tap import AnalyticsTap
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


def test_decision_frame_independent_reconstruction_matches_live(tmp_path: Path) -> None:
    async def scenario() -> None:
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)

        fence = make_fence(tmp_path / "catalog.json")
        publisher = LocalParquetPublisher(
            tmp_path / "data",
            fence=fence,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
        )
        published: list = []

        def on_batch(batch) -> None:
            sealed = seal_and_publish_partitioned(batch, fence=fence, publisher=publisher)
            published.extend(sealed)

        tap = AnalyticsTap(
            fence=fence,
            on_batch=on_batch,
            budgets=StorageBudgets(analytics_queue_max_items=256, free_space_reserve_bytes=1),
        )
        tap.start_worker()
        bridge = RuntimeAnalyticsBridge(fence=fence, tap=tap, run_id="frame-run")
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
                    frame_seq=bridge.stats.frames_enqueued + 1,
                    run_id="frame-run",
                    clock_domain_id="synth-domain",
                    frame_kind=kind,
                    expected_symbols=expected,
                )
            )
            bridge.publish_measure(coverage, runtime=engine)
            feed.push()
            await asyncio.sleep(0)

        tap.close(wait=True)
        assert tap.stats.worker_failed == 0
        assert len(published) > 0

        assert bridge.stats.frames_enqueued == 4
        assert bridge.stats.samples == 4
        frames = [
            item.record
            for item in load_committed(tmp_path / "data", fence=fence)
            if isinstance(item.record, StoredDecisionFrame)
        ]
        assert len(frames) == 4
        # Recorded frame order, not UTC-only.
        assert [f.sequence for f in sorted(frames, key=lambda f: f.sequence)] == [1, 2, 3, 4]

        reconstructed = reconstruct_all(tmp_path / "data", fence=fence)
        assert len(reconstructed) == 4
        assert all(view.evaluation_valid for view in reconstructed)

        paired = [v for v in live_views if v.frame_kind is FrameKind.PAIRED]
        assert paired, "expected at least one paired live measure"
        for live, recon in zip(live_views, reconstructed, strict=True):
            assert views_equivalent(live, recon), (live, recon)

        engine.stop()
        await asyncio.wait_for(task, timeout=5)

    asyncio.run(scenario())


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
                "sequence": 99,  # missing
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
    reconstructed = reconstruct_all(tmp_path / "data", fence=fence)
    assert len(reconstructed) == 1
    assert reconstructed[0].evaluation_valid is False
    assert reconstructed[0].invalidate_reason == "missing referenced observation row"


def test_frame_order_prefers_sequence_not_cutoff_alone(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    producer = TrustedSyntheticProducer(fence)
    # Intentionally inverted cutoffs vs sequence (clock discontinuity simulation).
    f1 = producer.decision_frame(
        sequence=1, cutoff_ns=5000, mono_ns=100, frame_kind=FrameKind.NO_PAIR, run_id="r"
    )
    f2 = producer.decision_frame(
        sequence=2, cutoff_ns=1000, mono_ns=200, frame_kind=FrameKind.NO_PAIR, run_id="r"
    )
    publisher.publish([f1])
    publisher.publish([f2])
    reconstructed = reconstruct_all(tmp_path / "data", fence=fence)
    assert [v.frame_seq for v in reconstructed] == [1, 2]
    assert [v.cutoff_ns for v in reconstructed] == [5000, 1000]


def test_candle_content_revision_not_generation_proxy(tmp_path: Path) -> None:
    """Same-interval OHLC change bumps revision via content digest (C3)."""
    from datetime import date

    from optionsbeta.core.schemas import Candle, DataQuality
    from optionsbeta.market_data.state import CandleObservation
    from optionsbeta.storage.analytics_tap import TapResult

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
    assert ref1 is not None
    assert ref1["revision"] == 0
    # Unchanged content at same generation — skip durable rewrite.
    ref_same = bridge._enqueue_candle(first, cutoff_ns=60_000_000_001, session_date="2026-12-15")
    assert ref_same is not None
    assert ref_same["unchanged"] is True
    changed = _obs(high="1.50", close="1.40", volume="11", available_ns=60_000_000_100)
    ref2 = bridge._enqueue_candle(changed, cutoff_ns=60_000_000_100, session_date="2026-12-15")
    assert ref2 is not None
    assert ref2["revision"] == 1
    assert ref2["content_digest"] != ref1["content_digest"]


def test_clock_fault_frame_persisted(tmp_path: Path) -> None:
    from optionsbeta.market_data.runtime import DualCoverage

    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    published = []

    def on_batch(batch) -> None:
        published.extend(seal_and_publish_partitioned(batch, fence=fence, publisher=publisher))

    tap = AnalyticsTap(
        fence=fence,
        on_batch=on_batch,
        budgets=StorageBudgets(analytics_queue_max_items=32, free_space_reserve_bytes=1),
    )
    tap.start_worker()
    bridge = RuntimeAnalyticsBridge(fence=fence, tap=tap)
    coverage = DualCoverage(
        cutoff_ns=1_000,
        mono_ns=2_000,
        observational=(),
        event_time=(),
        clock_ok=False,
    )
    bridge.publish_measure(coverage)
    tap.close(wait=True)
    assert bridge.stats.frames_enqueued == 1
    assert bridge.stats.clock_faults == 1
    frames = [
        item.record
        for item in load_committed(tmp_path / "data", fence=fence)
        if isinstance(item.record, StoredDecisionFrame)
    ]
    assert len(frames) == 1
    assert frames[0].frame_kind is FrameKind.CLOCK_FAULT
    assert frames[0].clock_ok is False
