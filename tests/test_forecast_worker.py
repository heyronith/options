"""Worker isolation without local weights. Synthetic only."""

from __future__ import annotations

import time
from pathlib import Path

from forecast_support import synthetic_request

from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import EventBus, PublishOutcome
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap, ForecastTapResult
from optionsbeta.intelligence.forecast_worker import ForecastWorker
from test_storage_runtime_integration import _risk_event

ROOT = Path(__file__).resolve().parents[1]


def test_worker_baselines_do_not_block_owner_enqueue() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    tap = ForecastTap(
        max_items=config.queue_max_items,
        max_bytes=config.queue_max_bytes,
        max_request_bytes=config.max_request_bytes,
    )
    registry = ForecastRegistry()
    request = synthetic_request()
    worker = ForecastWorker(
        config=config,
        tap=tap,
        registry=registry,
        kronos=None,
        chronos=None,
        clock=ReplayClock(request.cutoff_ns),
    )
    worker.start()
    started = time.perf_counter()
    assert tap.try_enqueue(request) is ForecastTapResult.ACCEPTED
    bus = EventBus(queue_capacity=4)
    subscriber = bus.subscribe()

    async def publish() -> None:
        assert await bus.publish(_risk_event(9)) is PublishOutcome.PUBLISHED
        assert (await subscriber.get()).received_timestamp_ns == 9

    import asyncio

    asyncio.run(publish())
    elapsed_ms = (time.perf_counter() - started) * 1000
    deadline = time.time() + 5
    while worker.stats.completed < 1 and time.time() < deadline:
        time.sleep(0.01)
    worker.close()
    items = registry.snapshot()
    assert items
    assert all(item.model_name.startswith("baseline-") for item in items)
    assert {item.horizon_seconds for item in items} == set(config.horizons_seconds)
    assert elapsed_ms < 500
