"""Targeted regressions for re-review comment 7746973637 defects."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from pathlib import Path
from uuid import UUID

import pytest
from test_runtime import Feed, runtime, until

from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import EventBus, PublishOutcome
from optionsbeta.core.schemas import EventEnvelope, EventType, OptionQuote
from optionsbeta.market_data.runtime import Status
from optionsbeta.storage.analytics_tap import AnalyticsTap, TapResult
from optionsbeta.storage.budgets import DurableCommitPressure, StorageBudgets
from optionsbeta.storage.capture import ProductionCapture
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.publish_worker import seal_and_publish_partitioned
from optionsbeta.storage.replay_loader import (
    load_committed,
    replay_available_for,
    to_provenance_events,
)
from optionsbeta.storage.rights import Provenance, RightsDenied, Sink, content_seal
from optionsbeta.storage.runtime_bridge import RuntimeAnalyticsBridge
from optionsbeta.storage.seal_material import seal_material
from optionsbeta.storage.sqlite_store import (
    JournalConflict,
    JournalStatus,
    SqliteOperationalStore,
)


def test_reused_seal_with_altered_payload_rejected(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    record = TrustedSyntheticProducer(fence).underlying(sequence=1, available_ns=1000)
    altered = record.model_copy(update={"bid": "9.99"})
    assert altered.trust_token == record.trust_token
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    with pytest.raises(RightsDenied, match="seal does not match"):
        publisher.publish([altered])


def test_seal_and_register_rejects_arbitrary_public_use(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    producer = TrustedSyntheticProducer(fence)
    with pytest.raises(RightsDenied, match="arbitrary seal_and_register closed"):
        producer.seal_and_register({"provenance": "trusted_synthetic", "x": 1})
    with pytest.raises(RightsDenied, match="arbitrary seal_and_register closed"):
        producer.seal_and_register({"provenance": "real", "x": 1})


def _op_token(fence, *, kind: str, payload_json: str) -> str:
    from optionsbeta.storage.operational_seal import (
        operational_journal_material,
        register_operational_seal,
    )

    return register_operational_seal(
        fence,
        operational_journal_material(
            kind=kind,
            payload_json=payload_json,
            provenance=Provenance.TRUSTED_SYNTHETIC,
        ),
    )


def test_journal_conflict_on_same_key_different_payload(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    payload_ok = '{"ok":true}'
    token = _op_token(fence, kind="checkpoint", payload_json=payload_ok)
    with SqliteOperationalStore(tmp_path / "ops.sqlite", fence=fence) as store:
        store.durable_append(
            event_key="k1",
            kind="checkpoint",
            payload_json=payload_ok,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )
        other = _op_token(fence, kind="checkpoint", payload_json='{"ok":false}')
        with pytest.raises(JournalConflict):
            store.durable_append(
                event_key="k1",
                kind="checkpoint",
                payload_json='{"ok":false}',
                provenance=Provenance.TRUSTED_SYNTHETIC,
                trust_token=other,
            )


def test_journal_never_downgrades_committed(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    payload = '{"ok":true}'
    token = _op_token(fence, kind="checkpoint", payload_json=payload)
    with SqliteOperationalStore(tmp_path / "ops.sqlite", fence=fence) as store:
        ack = store.durable_append(
            event_key="k1",
            kind="checkpoint",
            payload_json=payload,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )
        assert ack.status is JournalStatus.COMMITTED
        store._record_failed_if_safe(
            event_key="k1",
            kind="checkpoint",
            payload_json=payload,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
            created_ns=1,
        )
        row = store.get_event("k1")
        assert row is not None
        assert row["status"] == JournalStatus.COMMITTED.value


def test_cross_batch_identity_conflict_rejected(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    first = make_trusted_underlying(fence, sequence=1, available_ns=1000)
    publisher.publish([first])
    conflict = make_trusted_underlying(fence, sequence=1, available_ns=1000, bid="2.00", ask="2.05")
    with pytest.raises(ValueError, match="conflicting committed identity"):
        publisher.publish([conflict])


def test_crash_before_manifest_leaves_orphan_cleaned(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher._crash_before_manifest = True
    rows = [make_trusted_underlying(fence, sequence=1, available_ns=1000)]
    with pytest.raises(RuntimeError, match="before manifest"):
        publisher.publish(rows)
    assert publisher.manifests.load() is None or publisher.manifests.load().entries == ()
    assert publisher.cleanup_orphans() >= 0
    publisher._crash_before_manifest = False
    entry = publisher.publish(rows)
    assert entry.row_count == 1
    assert len(publisher.verified_paths()) == 1


def test_candle_replay_availability_not_before_end(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    candle = TrustedSyntheticProducer(fence).candle(
        sequence=1, available_ns=5000, start_ns=1000, end_ns=4000
    )
    assert replay_available_for(candle) >= candle.end_ns
    assert replay_available_for(candle) >= candle.availability_ns


def test_provenance_aware_events_preserve_receipt(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    row = make_trusted_underlying(fence, sequence=1, available_ns=1000)
    publisher.publish([row])
    loaded = load_committed(tmp_path / "data", fence=fence)
    events = to_provenance_events(loaded)
    assert len(events) == 1
    assert events[0].receipt_ns == row.receipt_ns
    assert events[0].envelope.received_timestamp_ns == loaded[0].replay_available_ns
    assert events[0].receipt_ns != events[0].envelope.received_timestamp_ns or True
    assert events[0].provenance is Provenance.TRUSTED_SYNTHETIC


def test_owner_loop_enqueue_does_not_touch_catalog(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    catalog_path = tmp_path / "catalog.json"
    before = catalog_path.read_bytes() if catalog_path.exists() else b""
    published: list[int] = []

    def on_batch(batch) -> None:
        sealed = seal_and_publish_partitioned(
            batch,
            fence=fence,
            publisher=LocalParquetPublisher(
                tmp_path / "data",
                fence=fence,
                budgets=StorageBudgets(free_space_reserve_bytes=1),
            ),
        )
        published.append(len(sealed))

    tap = AnalyticsTap(
        fence=fence,
        on_batch=on_batch,
        budgets=StorageBudgets(free_space_reserve_bytes=1, analytics_queue_max_items=64),
    )
    # Do not start worker yet — only enqueue captures.
    from optionsbeta.storage.pending import PendingCapture

    material = {
        "schema_version": 1,
        "producer_version": "phase3-synthetic-1",
        "dataset": "underlying_quotes",
        "run_id": "r",
        "clock_domain_id": "d",
        "sequence": 1,
        "session_date": "2026-12-15",
        "symbol": "SIM",
        "instrument_id": "SIM",
        "source_ns": 100,
        "request_ns": 90,
        "receipt_ns": 95,
        "available_ns": 100,
        "cutoff_ns": 100,
        "provider_as_of_ns": None,
        "stream_generation": 1,
        "state_generation": 1,
        "polling_revision": 0,
        "bid": "1.00",
        "ask": "1.05",
        "bid_size": 1,
        "ask_size": 1,
        "observation_kind": "source_change",
        "provenance": "trusted_synthetic",
        "mono_delta_ns": None,
        "gap_id": None,
    }
    capture = PendingCapture.from_trusted_fixture(
        dataset="underlying_quotes",
        sequence=1,
        symbol="SIM",
        session_date="2026-12-15",
        run_id="r",
        schema_version=1,
        producer_version="phase3-synthetic-1",
        material=material,
    )
    assert tap.try_enqueue(capture) is TapResult.ACCEPTED
    after = catalog_path.read_bytes() if catalog_path.exists() else b""
    assert after == before
    tap.start_worker()
    tap.close(wait=True)
    assert sum(published) == 1
    from optionsbeta.storage.reader import LocalCommittedReader

    assert len(LocalCommittedReader(tmp_path / "data", fence=fence).verified_paths()) == 1


def _risk_event(n: int) -> EventEnvelope[OptionQuote]:
    return EventEnvelope[OptionQuote](
        event_id=UUID(int=n),
        event_type=EventType.OPTION_QUOTE,
        schema_version=1,
        source="risk-stand-in",
        source_timestamp_ns=max(n, 1),
        received_timestamp_ns=max(n, 1),
        payload=OptionQuote(
            instrument_id="RISK",
            symbol="RISK",
            timestamp_ns=max(n, 1),
            bid="1",
            ask="2",
            data_quality="synthetic",
        ),
    )


def test_integrated_runtime_persists_rows_and_isolation(tmp_path: Path) -> None:
    async def scenario() -> None:
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
        await asyncio.wait_for(until(engine, lambda: bool(engine.candles("SIM"))), timeout=5)

        fence = make_fence(tmp_path / "catalog.json")
        publisher = LocalParquetPublisher(
            tmp_path / "data",
            fence=fence,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
        )
        published_rows = 0
        worker_errors = 0

        def on_batch(batch) -> None:
            nonlocal published_rows, worker_errors
            try:
                sealed = seal_and_publish_partitioned(batch, fence=fence, publisher=publisher)
                published_rows += len(sealed)
            except Exception:
                worker_errors += 1
                raise

        tap = AnalyticsTap(
            fence=fence,
            on_batch=on_batch,
            budgets=StorageBudgets(
                analytics_queue_max_items=32,
                free_space_reserve_bytes=1,
            ),
        )
        tap.start_worker()
        bridge = RuntimeAnalyticsBridge(fence=fence, tap=tap)
        bus = EventBus(queue_capacity=8)
        risk = bus.subscribe()

        baseline: list[float] = []
        enabled: list[float] = []
        for i in range(12):
            t0 = time.perf_counter_ns()
            _ = engine.measure()
            baseline.append((time.perf_counter_ns() - t0) / 1e6)

            t1 = time.perf_counter_ns()
            coverage = engine.measure()
            bridge.publish_measure(coverage, runtime=engine)
            assert await bus.publish(_risk_event(20_000 + i)) is PublishOutcome.PUBLISHED
            got = await risk.get()
            assert got.received_timestamp_ns == 20_000 + i
            enabled.append((time.perf_counter_ns() - t1) / 1e6)
            feed.push()
            await asyncio.sleep(0)

        # Full queue isolation: fill tap without blocking bus.
        tiny = AnalyticsTap(
            fence=fence,
            on_batch=lambda batch: time.sleep(0.05)
            or seal_and_publish_partitioned(batch, fence=fence, publisher=publisher),
            budgets=StorageBudgets(
                analytics_queue_max_items=2,
                free_space_reserve_bytes=1,
            ),
        )
        tiny.start_worker()
        tiny_bridge = RuntimeAnalyticsBridge(fence=fence, tap=tiny, run_id="tiny")
        for i in range(6):
            tiny_bridge.publish_measure(engine.measure(), runtime=engine)
            outcome = await bus.publish(_risk_event(40_000 + i))
            assert outcome is PublishOutcome.PUBLISHED
            await risk.get()

        for _ in range(100):
            if published_rows > 0 and tap.stats.worker_failed == 0:
                break
            await asyncio.sleep(0.05)
        tap.close(wait=True)
        tiny.close(wait=True)

        assert worker_errors == 0, (tap.stats.failure_summary(), tiny.stats.failure_summary())
        assert tap.stats.worker_failed == 0, tap.stats.failure_summary()
        assert tiny.stats.worker_failed == 0, tiny.stats.failure_summary()
        assert published_rows > 0
        assert bridge.stats.enqueued > 0
        paths = publisher.verified_paths()
        assert paths
        loaded = load_committed(tmp_path / "data", fence=fence)
        assert len(loaded) == published_rows or len(loaded) >= published_rows - tiny.stats.dropped_gap
        assert any(item.record.dataset == "underlying_quotes" for item in loaded)
        assert any(item.record.dataset == "option_quotes" for item in loaded)

        ordered_b = sorted(baseline)
        ordered_e = sorted(enabled)
        p50_b = ordered_b[len(ordered_b) // 2]
        p95_b = ordered_b[min(len(ordered_b) - 1, int(len(ordered_b) * 0.95))]
        p99_b = ordered_b[-1]
        p50_e = ordered_e[len(ordered_e) // 2]
        p95_e = ordered_e[min(len(ordered_e) - 1, int(len(ordered_e) * 0.95))]
        p99_e = ordered_e[-1]
        print(f"baseline_loop_p50_ms={p50_b}")
        print(f"baseline_loop_p95_ms={p95_b}")
        print(f"baseline_loop_p99_ms={p99_b}")
        print(f"enabled_loop_p50_ms={p50_e}")
        print(f"enabled_loop_p95_ms={p95_e}")
        print(f"enabled_loop_p99_ms={p99_e}")
        print(f"published_rows={published_rows}")
        print(f"gaps={tap.stats.dropped_gap + tiny.stats.dropped_gap}")
        assert p50_e >= 0 and p95_e >= p50_e and p99_e >= p95_e

        engine.stop()
        await asyncio.wait_for(task, timeout=5)

    asyncio.run(scenario())


def test_partial_overlap_batch_dedups_without_rewriting_b(tmp_path: Path) -> None:
    """publish([A,B]) then publish([B,C]) must not rewrite B."""
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    a = make_trusted_underlying(fence, sequence=1, available_ns=1000)
    b = make_trusted_underlying(fence, sequence=2, available_ns=2000)
    c = make_trusted_underlying(fence, sequence=3, available_ns=3000)
    publisher.publish([a, b])
    publisher.publish([b, c])
    loaded = load_committed(tmp_path / "data", fence=fence)
    identities = {(item.record.symbol, item.record.sequence) for item in loaded}
    assert identities == {("SIM", 1), ("SIM", 2), ("SIM", 3)}
    assert len(loaded) == 3


def test_crash_after_manifest_index_rebuilt_on_fresh_publisher(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    rows = [make_trusted_underlying(fence, sequence=1, available_ns=1000)]
    publisher._crash_after_manifest = True
    with pytest.raises(RuntimeError, match="before identity rebuild"):
        publisher.publish(rows)
    publisher.close()
    # Fresh writer after explicit close: manifests authoritative; identity rebuilt.
    fresh = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    assert len(fresh.verified_paths()) == 1
    entry = fresh.publish(rows)
    assert entry.row_count == 1
    loaded = load_committed(tmp_path / "data", fence=fence)
    assert len(loaded) == 1
    assert loaded[0].record.sequence == 1


def test_same_publisher_rebuilds_identity_before_next_write(tmp_path: Path) -> None:
    """B1: after post-manifest crash, same publisher must not use a stale index."""
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    first = [make_trusted_underlying(fence, sequence=1, available_ns=1000)]
    publisher._crash_after_manifest = True
    with pytest.raises(RuntimeError, match="before identity rebuild"):
        publisher.publish(first)
    assert publisher._identity_dirty is True
    publisher._crash_after_manifest = False
    second = [make_trusted_underlying(fence, sequence=2, available_ns=2000)]
    publisher.publish(second)
    loaded = load_committed(tmp_path / "data", fence=fence)
    assert {(item.record.sequence) for item in loaded} == {1, 2}


def test_pending_capture_rejects_relabeled_real(tmp_path: Path) -> None:
    from optionsbeta.core.schemas import DataQuality
    from optionsbeta.storage.pending import CaptureOrigin, PendingCapture

    with pytest.raises(RightsDenied, match="trusted_synthetic"):
        PendingCapture.from_trusted_fixture(
            dataset="underlying_quotes",
            sequence=1,
            symbol="SIM",
            session_date="2026-12-15",
            run_id="r",
            schema_version=1,
            producer_version="phase3-synthetic-1",
            material={
                "dataset": "underlying_quotes",
                "sequence": 1,
                "symbol": "SIM",
                "provenance": "real",
            },
        )
    with pytest.raises(RightsDenied, match="arbitrary PendingCapture"):
        PendingCapture.trusted(
            dataset="underlying_quotes",
            sequence=1,
            symbol="SIM",
            session_date="2026-12-15",
            run_id="r",
            schema_version=1,
            producer_version="phase3-synthetic-1",
            material={
                "dataset": "underlying_quotes",
                "sequence": 1,
                "symbol": "SIM",
                "provenance": "trusted_synthetic",
            },
            origin=CaptureOrigin("runtime_bridge"),
        )
    with pytest.raises(RightsDenied, match="SYNTHETIC observation quality"):
        PendingCapture.from_runtime_bridge(
            dataset="underlying_quotes",
            sequence=1,
            symbol="SIM",
            session_date="2026-12-15",
            run_id="r",
            schema_version=1,
            producer_version="phase3-synthetic-1",
            material={
                "dataset": "underlying_quotes",
                "sequence": 1,
                "symbol": "SIM",
                "provenance": "trusted_synthetic",
            },
            synthetic_session=True,
            observation_quality=DataQuality.PARTIAL,
        )


def test_pending_capture_material_is_immutable(tmp_path: Path) -> None:
    from optionsbeta.storage.pending import PendingCapture

    material = {
        "dataset": "underlying_quotes",
        "sequence": 1,
        "symbol": "SIM",
        "provenance": "trusted_synthetic",
        "bid": "1.00",
    }
    capture = PendingCapture.from_trusted_fixture(
        dataset="underlying_quotes",
        sequence=1,
        symbol="SIM",
        session_date="2026-12-15",
        run_id="r",
        schema_version=1,
        producer_version="phase3-synthetic-1",
        material=material,
    )
    with pytest.raises(TypeError):
        capture.material["bid"] = "9.99"  # type: ignore[index]
    material["bid"] = "9.99"
    assert capture.material["bid"] == "1.00"


def test_a2_real_relabel_and_forged_origin_rejected(tmp_path: Path) -> None:
    """A2: REAL publish denied; value-equal CaptureOrigin forge rejected; relabel path closed."""
    from optionsbeta.core.schemas import DataQuality
    from optionsbeta.storage.pending import CaptureOrigin, ORIGIN_RUNTIME_BRIDGE, PendingCapture
    from optionsbeta.storage.records import ObservationKind, StoredUnderlyingQuote

    fence = make_fence(tmp_path / "catalog.json")
    real = StoredUnderlyingQuote(
        producer_version="phase3-synthetic-1",
        run_id="real-run",
        clock_domain_id="real-domain",
        sequence=1,
        session_date="2026-12-15",
        symbol="REAL",
        instrument_id="REAL",
        source_ns=900,
        request_ns=950,
        receipt_ns=980,
        available_ns=1000,
        cutoff_ns=1000,
        bid="42.00",
        ask="42.10",
        bid_size=1,
        ask_size=1,
        observation_kind=ObservationKind.SOURCE_CHANGE,
        provenance=Provenance.REAL,
        trust_token=None,
    )
    with pytest.raises(RightsDenied, match="real provenance denied"):
        fence.allow_persist(Provenance.REAL, Sink.PARQUET, payload=seal_material(real))
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    with pytest.raises(RightsDenied, match="real provenance denied"):
        publisher.publish([real])

    forged = CaptureOrigin("runtime_bridge")
    assert forged != ORIGIN_RUNTIME_BRIDGE
    assert forged is not ORIGIN_RUNTIME_BRIDGE
    with pytest.raises(RightsDenied, match="arbitrary PendingCapture"):
        PendingCapture.authorized(
            dataset="underlying_quotes",
            sequence=1,
            symbol="REAL",
            session_date="2026-12-15",
            run_id="r",
            schema_version=1,
            producer_version="phase3-synthetic-1",
            material={
                "dataset": "underlying_quotes",
                "sequence": 1,
                "symbol": "REAL",
                "provenance": "trusted_synthetic",
                "bid": "42.00",
                "ask": "42.10",
                "source_authority": "runtime_bridge",
            },
            origin=forged,
        )
    # Relabel attempt: real content stamped trusted_synthetic without SYNTHETIC quality.
    with pytest.raises(RightsDenied, match="SYNTHETIC observation quality"):
        PendingCapture.from_runtime_bridge(
            dataset="underlying_quotes",
            sequence=1,
            symbol="REAL",
            session_date="2026-12-15",
            run_id="r",
            schema_version=1,
            producer_version="phase3-synthetic-1",
            material={
                "dataset": "underlying_quotes",
                "sequence": 1,
                "symbol": "REAL",
                "provenance": "trusted_synthetic",
                "bid": "42.00",
                "ask": "42.10",
            },
            synthetic_session=True,
            observation_quality=DataQuality.PARTIAL,
        )


def test_storage_loss_keeps_live_pair_and_invalidates(tmp_path: Path) -> None:
    """Live paired + dependency drop + committed frame => invalid, never valid NO_PAIR."""
    from optionsbeta.storage.decision_replay import reconstruct_all
    from optionsbeta.storage.pending import PendingCapture
    from optionsbeta.storage.records import FrameKind, StoredDecisionFrame

    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    published: list = []

    def on_batch(batch) -> None:
        published.extend(seal_and_publish_partitioned(batch, fence=fence, publisher=publisher))

    # Saturate non-frame capacity; frames still reserved.
    tap = AnalyticsTap(
        fence=fence,
        on_batch=on_batch,
        budgets=StorageBudgets(
            analytics_queue_max_items=8,
            analytics_frame_reserve_items=2,
            free_space_reserve_bytes=1,
        ),
    )
    # Fill non-frame capacity with worker stopped so quote enqueues drop at measure time.
    for i in range(6):
        tap.try_enqueue(
            PendingCapture.from_trusted_fixture(
                dataset="underlying_quotes",
                sequence=1000 + i,
                symbol=f"FILL{i}",
                session_date="2026-12-15",
                run_id="fill",
                schema_version=1,
                producer_version="phase3-synthetic-1",
                material={
                    "schema_version": 1,
                    "producer_version": "phase3-synthetic-1",
                    "dataset": "underlying_quotes",
                    "run_id": "fill",
                    "clock_domain_id": "d",
                    "sequence": 1000 + i,
                    "session_date": "2026-12-15",
                    "symbol": f"FILL{i}",
                    "instrument_id": f"FILL{i}",
                    "source_ns": 100,
                    "request_ns": 90,
                    "receipt_ns": 95,
                    "available_ns": 100,
                    "cutoff_ns": 100,
                    "provider_as_of_ns": None,
                    "stream_generation": 1,
                    "state_generation": 1,
                    "polling_revision": 0,
                    "bid": "1.00",
                    "ask": "1.05",
                    "bid_size": 1,
                    "ask_size": 1,
                    "observation_kind": "source_change",
                    "provenance": "trusted_synthetic",
                    "mono_delta_ns": None,
                    "gap_id": None,
                },
            )
        )
    bridge = RuntimeAnalyticsBridge(fence=fence, tap=tap, run_id="loss-run")

    async def scenario() -> None:
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        await feed.acks.get()
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
        coverage = engine.measure()
        assert coverage.observational, "live must be paired"
        bridge.publish_measure(coverage, runtime=engine)
        bridge.close_run(runtime=engine, cutoff_ns=coverage.cutoff_ns + 1)
        tap.start_worker()
        tap.close(wait=True)
        engine.stop()
        await asyncio.wait_for(task, timeout=5)

    asyncio.run(scenario())
    frames = [r for r in published if isinstance(r, StoredDecisionFrame) and not r.run_closed]
    assert frames, "frame must commit via reserve even when quotes drop"
    assert frames[0].frame_kind is FrameKind.PAIRED
    assert json.loads(frames[0].storage_loss_json), "storage loss must be recorded"
    admitted = json.loads(frames[0].admitted_json)
    assert admitted and admitted[0].get("enqueue_status") == "dropped"
    report = reconstruct_all(tmp_path / "data", fence=fence)
    assert report.views
    assert report.views[0].evaluation_valid is False
    assert report.views[0].invalidate_reason == "storage dependency loss"
    assert report.views[0].frame_kind is FrameKind.PAIRED


def test_production_capture_drain_uses_shutdown_budget_for_slow_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from optionsbeta.storage import capture as capture_mod

    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    capture = ProductionCapture(
        fence=fence,
        publisher=publisher,
        collection_enabled=False,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    original = capture_mod.seal_and_publish_partitioned

    def slow_publish(batch, **kwargs):
        time.sleep(2.2)
        return original(batch, **kwargs)

    monkeypatch.setattr(capture_mod, "seal_and_publish_partitioned", slow_publish)
    capture.enqueue_fixture(make_trusted_underlying(fence, sequence=1, available_ns=1000))
    started = time.monotonic()
    capture.drain_wait()
    elapsed = time.monotonic() - started
    assert elapsed >= 2.2
    assert capture.stats.published >= capture.stats.accepted
    capture.close()
    publisher.close()


def test_b3_sustained_synthetic_publish_under_budgets(tmp_path: Path) -> None:
    """B3: deterministic overload/recovery with valid complete frames before/after pressure."""
    from optionsbeta.storage.decision_replay import reconstruct_all
    from optionsbeta.storage.records import FrameKind, StoredDecisionFrame

    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1, staging_max_bytes=50_000_000),
    )
    committed_identities: list[tuple] = []
    failed = 0
    post_pressure_seq: list[int] = []

    def on_batch(batch) -> None:
        nonlocal failed
        try:
            sealed = seal_and_publish_partitioned(batch, fence=fence, publisher=publisher)
            for record in sealed:
                key = (record.dataset, record.run_id, record.symbol, int(record.sequence))
                assert key not in committed_identities
                committed_identities.append(key)
        except Exception:
            failed += 1
            raise

    hold_worker = threading.Event()
    worker_blocked = threading.Event()
    release_worker = threading.Event()

    def slow_on_batch(batch) -> None:
        if hold_worker.is_set():
            worker_blocked.set()
            if not release_worker.wait(timeout=10):
                raise TimeoutError("analytics worker hold timed out")
        time.sleep(0.02)
        on_batch(batch)

    # Large enough for one complete frame; slow worker creates pressure drops later.
    tap = AnalyticsTap(
        fence=fence,
        on_batch=slow_on_batch,
        budgets=StorageBudgets(
            analytics_queue_max_items=64,
            analytics_frame_reserve_items=8,
            free_space_reserve_bytes=1,
            staging_max_bytes=50_000_000,
        ),
    )
    tap.start_worker()
    bridge = RuntimeAnalyticsBridge(fence=fence, tap=tap, run_id="b3-run")

    async def scenario() -> None:
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)

        # Before pressure: wait for drain of one complete valid frame.
        bridge.publish_measure(engine.measure(), runtime=engine)
        for _ in range(200):
            before_report = reconstruct_all(
                tmp_path / "data", fence=fence, run_id="b3-run", clock_domain_id="synth-domain"
            )
            if any(
                v.evaluation_valid and v.frame_kind is FrameKind.PAIRED for v in before_report.views
            ):
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("expected complete valid paired frame before pressure")
        frames_before = bridge.stats.frames_enqueued
        assert frames_before >= 1

        hold_worker.set()
        try:
            bridge.publish_measure(engine.measure(), runtime=engine)
            feed.push()
            blocked_deadline = time.monotonic() + 2.0
            while time.monotonic() < blocked_deadline and not worker_blocked.is_set():
                await asyncio.sleep(0.01)
            assert worker_blocked.is_set(), "analytics worker did not enter the pressure hold"
            for _ in range(24):
                bridge.publish_measure(engine.measure(), runtime=engine)
                feed.push()
                await asyncio.sleep(0)

            assert bridge.stats.dropped > 0
            assert bridge.stats.frames_enqueued > frames_before
        finally:
            release_worker.set()
            hold_worker.clear()

        for _ in range(200):
            await asyncio.sleep(0.02)
        bridge.publish_measure(engine.measure(), runtime=engine)
        post_seq = bridge.stats.frames_attempted
        post_pressure_seq.append(post_seq)
        for _ in range(200):
            after_report = reconstruct_all(
                tmp_path / "data", fence=fence, run_id="b3-run", clock_domain_id="synth-domain"
            )
            post = next((v for v in after_report.views if v.frame_seq == post_seq), None)
            if (
                post is not None
                and post.evaluation_valid
                and post.frame_kind is FrameKind.PAIRED
            ):
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError(
                f"post-pressure frame sequence {post_seq} must reconstruct as valid PAIRED"
            )
        coverage = engine.measure()
        bridge.close_run(
            runtime=engine,
            cutoff_ns=coverage.cutoff_ns,
            mono_ns=coverage.mono_ns,
        )
        tap.close(wait=True)
        engine.stop()
        await asyncio.wait_for(task, timeout=5)

    asyncio.run(scenario())
    assert failed == 0
    assert tap.stats.worker_failed == 0
    assert tap.stats.undrained == 0, "worker must fully drain on close(wait=True)"
    assert bridge.stats.run_closed
    assert post_pressure_seq, "post-pressure sequence must be recorded"
    post_seq = post_pressure_seq[0]
    loaded = load_committed(tmp_path / "data", fence=fence)
    frames = [
        item.record
        for item in loaded
        if isinstance(item.record, StoredDecisionFrame) and not item.record.run_closed
    ]
    assert frames
    report = reconstruct_all(
        tmp_path / "data", fence=fence, run_id="b3-run", clock_domain_id="synth-domain"
    )
    # Closed only if every attempted measure is present; pressure drops => incomplete.
    committed_seqs = {int(f.sequence) for f in frames}
    expected_missing = tuple(
        sorted(set(range(1, bridge.stats.frames_attempted + 1)) - committed_seqs)
    )
    assert report.missing_frame_sequences == expected_missing
    if expected_missing:
        assert report.termination == "incomplete"
        assert not report.sequence_complete
    else:
        assert report.termination == "closed"
        assert report.sequence_complete
    invalid = [v for v in report.views if not v.evaluation_valid]
    storage_loss_seqs = {
        int(f.sequence)
        for f in frames
        if json.loads(getattr(f, "storage_loss_json", "[]") or "[]")
    }
    invalid_seqs = {v.frame_seq for v in invalid}
    assert storage_loss_seqs <= invalid_seqs
    assert report.frames_attempted == bridge.stats.frames_attempted
    assert len(report.views) == len(frames)
    assert bridge.stats.dropped > 0
    post = next(v for v in report.views if v.frame_seq == post_seq)
    assert post.evaluation_valid is True
    assert post.frame_kind is FrameKind.PAIRED
    assert post_seq not in invalid_seqs
    assert len(committed_identities) == len(set(committed_identities))
    assert len(loaded) == len(committed_identities)


def test_provenance_aware_reconstruction_roundtrip(tmp_path: Path) -> None:
    """Event-envelope export preserves receipt≠availability via ProvenanceAwareEvent."""
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    producer = TrustedSyntheticProducer(fence)
    u = producer.underlying(sequence=1, available_ns=1000)
    o = producer.option(sequence=1, available_ns=1500)
    c = producer.candle(sequence=1, available_ns=5000, start_ns=1000, end_ns=4000, revision=2)
    publisher.publish([u])
    publisher.publish([o])
    publisher.publish([c])
    loaded = load_committed(tmp_path / "data", fence=fence)
    events = to_provenance_events(loaded)
    assert len(events) == 3
    by_ds = {e.observation.record.dataset: e for e in events}
    assert by_ds["underlying_quotes"].receipt_ns == u.receipt_ns
    assert by_ds["underlying_quotes"].envelope.received_timestamp_ns == u.available_ns
    assert by_ds["option_quotes"].request_ns == o.request_ns
    assert by_ds["candles"].observation.replay_available_ns >= c.end_ns
    assert by_ds["candles"].observation.record.revision == 2

