from __future__ import annotations

import asyncio
import time
from pathlib import Path
from uuid import UUID

from test_runtime import Feed, runtime, until

from optionsbeta.core.event_bus import EventBus, PublishOutcome
from optionsbeta.core.schemas import EventEnvelope, EventType, OptionQuote
from optionsbeta.market_data.runtime import Status
from optionsbeta.storage.analytics_tap import AnalyticsTap
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.publish_worker import seal_and_publish_partitioned
from optionsbeta.storage.replay_loader import load_committed
from optionsbeta.storage.runtime_bridge import RuntimeAnalyticsBridge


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


def test_market_runtime_bridge_under_bus_and_slow_worker(tmp_path: Path) -> None:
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
        published_rows = 0

        def slow_publish(batch) -> None:
            nonlocal published_rows
            time.sleep(0.005)
            sealed = seal_and_publish_partitioned(batch, fence=fence, publisher=publisher)
            published_rows += len(sealed)

        tap = AnalyticsTap(
            fence=fence,
            on_batch=slow_publish,
            budgets=StorageBudgets(
                analytics_queue_max_items=64,
                free_space_reserve_bytes=1,
            ),
        )
        tap.start_worker()
        bridge = RuntimeAnalyticsBridge(fence=fence, tap=tap)
        bus = EventBus(queue_capacity=8)
        risk = bus.subscribe()

        loop_samples: list[float] = []
        for i in range(8):
            t0 = time.perf_counter_ns()
            coverage = engine.measure()
            bridge.publish_measure(coverage, runtime=engine)
            assert await bus.publish(_risk_event(10_000 + i)) is PublishOutcome.PUBLISHED
            got = await risk.get()
            assert got.received_timestamp_ns == 10_000 + i
            loop_samples.append((time.perf_counter_ns() - t0) / 1e6)
            feed.push()
            await asyncio.sleep(0)

        for _ in range(100):
            if published_rows > 0 and tap.stats.worker_failed == 0:
                break
            await asyncio.sleep(0.05)
        tap.close(wait=True)

        assert bridge.stats.samples == 8
        assert bridge.stats.enqueued > 0
        assert published_rows > 0
        assert tap.stats.worker_failed == 0, tap.stats.failure_summary()
        loaded = load_committed(tmp_path / "data", fence=fence)
        assert len(loaded) == published_rows
        assert publisher.verified_paths()
        ordered = sorted(loop_samples)
        p50 = ordered[len(ordered) // 2]
        p95 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))]
        p99 = ordered[-1]
        print(f"integrated_loop_p50_ms={p50}")
        print(f"integrated_loop_p95_ms={p95}")
        print(f"integrated_loop_p99_ms={p99}")
        print(f"published_rows={published_rows}")
        assert p50 >= 0 and p95 >= p50 and p99 >= p95

        engine.stop()
        await asyncio.wait_for(task, timeout=5)

    asyncio.run(scenario())
