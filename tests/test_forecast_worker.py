"""Worker isolation without local weights. Synthetic only."""

from __future__ import annotations

import threading
import time
from pathlib import Path

from forecast_support import synthetic_request

from optionsbeta.config import load_config
from optionsbeta.core.schemas import DataQuality
from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import EventBus, PublishOutcome
from optionsbeta.intelligence.errors import ForecastRejected, ForecastUnavailable
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap, ForecastTapResult
from optionsbeta.intelligence.forecast_worker import ForecastWorker
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.intelligence.horizons import build_horizon_grid
from test_storage_runtime_integration import _risk_event

ROOT = Path(__file__).resolve().parents[1]


def _health(request, *, epoch: int = 1, **changes) -> ForecastHealth:
    payload = dict(
        epoch=epoch,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
        shutdown=False,
    )
    payload.update(changes)
    return ForecastHealth(**payload)


def _worker(config, tap, registry, health, clock, *, kronos=None):
    return ForecastWorker(
        config=config,
        tap=tap,
        registry=registry,
        health=health,
        kronos=kronos,
        chronos=None,
        clock=clock,
    )


def test_worker_baselines_do_not_block_owner_enqueue() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    tap = ForecastTap(
        max_items=config.queue_max_items,
        max_bytes=config.queue_max_bytes,
        max_request_bytes=config.max_request_bytes,
    )
    registry = ForecastRegistry()
    request = synthetic_request()
    fence = ForecastHealthFence()
    fence.publish(_health(request))
    clock = ReplayClock(request.cutoff_ns)
    worker = _worker(config, tap, registry, fence, clock)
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
    items = registry.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns)
    assert items
    assert all(item.model_name.startswith("baseline-") for item in items)
    assert {item.horizon_seconds for item in items} == set(config.horizons_seconds)
    assert elapsed_ms < 500
    targets = {item.horizon_seconds: item.target_timestamp_ns for item in items}
    for horizon in config.horizons_seconds:
        grid = build_horizon_grid(
            cutoff_ns=request.cutoff_ns,
            candles=request.candles,
            horizon_seconds=horizon,
            interval_seconds=60,
            expiration_ns=request.option_expiration_ns,
        )
        assert targets[horizon] == grid.target_timestamp_ns
        assert all(
            item.valid_until_ns == grid.target_timestamp_ns
            for item in items
            if item.horizon_seconds == horizon
        )


def test_timeout_latches_until_blocked_engine_finishes_then_recovers() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting.model_copy(
        update={"inference_timeout_ms": 50, "request_max_age_ms": 60_000}
    )
    tap = ForecastTap(max_items=4, max_bytes=1_000_000, max_request_bytes=1_000_000)
    registry = ForecastRegistry()
    request = synthetic_request()
    fence = ForecastHealthFence()
    fence.publish(_health(request))
    started = threading.Event()
    release = threading.Event()

    class Blocked:
        def forecast(self, request, grid, *, generated_ns: int, generated_mono_ns: int):
            started.set()
            release.wait(timeout=2)
            raise ForecastUnavailable("blocked engine finished")

    clock = ReplayClock(request.cutoff_ns)
    worker = _worker(config, tap, registry, fence, clock, kronos=Blocked())
    worker.start()
    assert tap.try_enqueue(request) is ForecastTapResult.ACCEPTED
    assert started.wait(timeout=2)
    deadline = time.time() + 2
    while worker.stats.timed_out < 1 and time.time() < deadline:
        time.sleep(0.01)
    assert worker.stats.timed_out >= 1
    later = request.model_copy(update={"request_id": "synthetic-forecast-2"})
    assert tap.try_enqueue(later) is ForecastTapResult.ACCEPTED
    time.sleep(0.1)
    assert worker.stats.completed == 0
    worker._kronos = None
    release.set()
    deadline = time.time() + 3
    while worker.stats.completed < 1 and time.time() < deadline:
        time.sleep(0.01)
    worker.close()
    assert worker.stats.completed >= 1
    assert registry.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns)


def test_close_does_not_publish_late_blocked_results() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting.model_copy(
        update={"inference_timeout_ms": 5_000, "request_max_age_ms": 60_000}
    )
    tap = ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000)
    registry = ForecastRegistry()
    request = synthetic_request()
    fence = ForecastHealthFence()
    fence.publish(_health(request))
    started = threading.Event()
    release = threading.Event()

    class Blocked:
        def forecast(self, request, grid, *, generated_ns: int, generated_mono_ns: int):
            started.set()
            release.wait(timeout=2)
            raise ForecastUnavailable("closed")

    worker = _worker(config, tap, registry, fence, ReplayClock(request.cutoff_ns), kronos=Blocked())
    worker.start()
    assert tap.try_enqueue(request) is ForecastTapResult.ACCEPTED
    assert started.wait(timeout=2)
    closer = threading.Thread(target=worker.close)
    closer.start()
    time.sleep(0.05)
    release.set()
    closer.join(timeout=8)
    assert registry.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns) == ()


def test_revision_clock_reconnect_and_shutdown_fence_queued_work() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    request = synthetic_request()
    for change in (
        {"epoch": 2, "revision": 2},
        {"epoch": 2, "clock_ok": False},
        {"epoch": 2, "generation": 2, "stream_generation": 2},
        {"epoch": 2, "shutdown": True},
    ):
        tap = ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000)
        registry = ForecastRegistry()
        fence = ForecastHealthFence()
        fence.publish(_health(request))
        worker = _worker(config, tap, registry, fence, ReplayClock(request.cutoff_ns))
        worker.start()
        fence.publish(_health(request, **change))
        assert tap.try_enqueue(request) is ForecastTapResult.ACCEPTED
        deadline = time.time() + 2
        while worker.stats.stale_fenced < 1 and time.time() < deadline:
            time.sleep(0.01)
        worker.close()
        assert worker.stats.stale_fenced >= 1
        assert registry.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns) == ()


def test_model_copy_cannot_bypass_synthetic_and_real_candles_are_denied() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    tap = ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000)
    registry = ForecastRegistry()
    request = synthetic_request()
    fence = ForecastHealthFence()
    fence.publish(_health(request))
    worker = _worker(config, tap, registry, fence, ReplayClock(request.cutoff_ns))
    bypass = request.model_copy(update={"synthetic": False})
    try:
        worker.process_request(bypass)
        raise AssertionError("model_copy bypass was accepted")
    except ForecastRejected:
        pass
    real_candle = request.candles[-1].candle.model_copy(update={"data_quality": DataQuality.COMPLETE_FIELDS})
    real = request.model_copy(
        update={
            "candles": request.candles[:-1]
            + (
                request.candles[-1].model_copy(update={"candle": real_candle}),
            )
        }
    )
    try:
        worker.process_request(real)
        raise AssertionError("real candle quality was accepted")
    except ForecastRejected:
        pass


def test_coalesce_key_includes_contract_and_queue_wait_uses_enqueue_time() -> None:
    tap = ForecastTap(max_items=4, max_bytes=1_000_000, max_request_bytes=1_000_000)
    first = synthetic_request()
    other = first.model_copy(update={"request_id": "other-contract", "contract_id": "OTHER"})
    assert tap.try_enqueue(first) is ForecastTapResult.ACCEPTED
    assert tap.try_enqueue(other) is ForecastTapResult.ACCEPTED
    time.sleep(0.02)
    queued = tap.take(timeout=0.1)
    assert queued is not None
    assert queued.wait_ms >= 15
    second = tap.take(timeout=0.1)
    assert second is not None
    assert {queued.request.contract_id, second.request.contract_id} == {"SIM-OPT", "OTHER"}
