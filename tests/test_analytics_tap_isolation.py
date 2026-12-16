from __future__ import annotations

import asyncio
import threading
import time
from pathlib import Path
from uuid import UUID

import pytest

from optionsbeta.core.event_bus import BackpressureError, EventBus, PublishOutcome
from optionsbeta.core.schemas import EventEnvelope, EventType, OptionQuote
from optionsbeta.storage.analytics_tap import AnalyticsTap, TapResult
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher


def _bus_event(event_id: str, received_ns: int) -> EventEnvelope[OptionQuote]:
    quote = OptionQuote(
        instrument_id="RISK-STAND-IN",
        symbol="SIM-C",
        timestamp_ns=received_ns,
        bid="1.00",
        ask="1.10",
        data_quality="synthetic",
    )
    return EventEnvelope[OptionQuote](
        event_id=UUID(event_id),
        event_type=EventType.OPTION_QUOTE,
        schema_version=1,
        source="risk-stand-in",
        source_timestamp_ns=received_ns,
        received_timestamp_ns=received_ns,
        payload=quote,
    )


def test_tap_is_not_event_bus_subscriber(tmp_path: Path) -> None:
    bus = EventBus(queue_capacity=2)
    risk = bus.subscribe()
    fence = make_fence(tmp_path / "catalog.json")
    published: list[int] = []
    tap = AnalyticsTap(fence=fence, on_batch=lambda batch: published.extend(r.sequence for r in batch))

    async def scenario() -> None:
        event = _bus_event("00000000-0000-0000-0000-000000000001", 1000)
        assert await bus.publish(event) is PublishOutcome.PUBLISHED
        assert await risk.get() == event
        await bus.publish(_bus_event("00000000-0000-0000-0000-000000000002", 2000))
        await bus.publish(_bus_event("00000000-0000-0000-0000-000000000003", 3000))
        with pytest.raises(BackpressureError):
            await bus.publish(_bus_event("00000000-0000-0000-0000-000000000004", 4000))
        record = make_trusted_underlying(fence, sequence=1, available_ns=5000)
        assert tap.try_enqueue(record) is TapResult.ACCEPTED

    asyncio.run(scenario())


def test_full_queue_gaps_without_blocking_owner_loop(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    budgets = StorageBudgets(
        analytics_queue_max_items=2,
        analytics_queue_max_bytes=10_000_000,
        free_space_reserve_bytes=1,
    )

    occupied = threading.Event()

    def slow_batch(batch) -> None:
        # Hold the worker so a fast CI runner cannot drain the bounded queue
        # before the owner loop finishes a nonblocking enqueue burst.
        occupied.wait(timeout=5)

    tap = AnalyticsTap(fence=fence, budgets=budgets, on_batch=slow_batch)
    tap.start_worker()
    results = [
        tap.try_enqueue(make_trusted_underlying(fence, sequence=i, available_ns=10_000 + i))
        for i in range(6)
    ]
    assert TapResult.DROPPED_GAP in results
    assert tap.stats.dropped_gap >= 1
    assert len(tap.stats.gap_sequences) <= 256
    occupied.set()
    tap.close(wait=False)
    assert tap.stats.undrained >= 0


def test_worker_crash_accounts_failed_sequences(tmp_path: Path) -> None:
    bus = EventBus(queue_capacity=8)
    risk = bus.subscribe()
    fence = make_fence(tmp_path / "catalog.json")

    def boom(_batch) -> None:
        raise RuntimeError("worker crash")

    tap = AnalyticsTap(fence=fence, on_batch=boom)
    tap.start_worker()

    async def scenario() -> None:
        for i in range(3):
            tap.try_enqueue(make_trusted_underlying(fence, sequence=i, available_ns=1000 + i))
            event = _bus_event(f"00000000-0000-0000-0000-{i+1:012d}", 2000 + i)
            assert await bus.publish(event) is PublishOutcome.PUBLISHED
            assert await risk.get() == event
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline and tap.stats.worker_failed == 0:
            time.sleep(0.01)

    asyncio.run(scenario())
    tap.close(wait=True)
    assert tap.stats.worker_failed >= 1
    assert len(tap.stats.failed_sequences) >= 1
    assert tap.stats.last_worker_failure is not None
    assert tap.stats.last_worker_failure.error_type == "RuntimeError"
    assert "worker crash" in tap.stats.last_worker_failure.message


def test_tap_to_parquet_pipeline(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )

    def publish_batch(batch) -> None:
        publisher.publish(batch)

    tap = AnalyticsTap(fence=fence, on_batch=publish_batch)
    for i in range(3):
        assert (
            tap.try_enqueue(make_trusted_underlying(fence, sequence=i, available_ns=20_000 + i))
            is TapResult.ACCEPTED
        )
    batch = tap.drain_once()
    publish_batch(batch)
    assert len(publisher.verified_paths()) == 1
