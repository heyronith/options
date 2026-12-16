"""Worker isolation without local weights. Synthetic only."""

from __future__ import annotations

import threading
import time
from decimal import Decimal
from pathlib import Path

import pytest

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
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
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
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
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
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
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
        fence = ForecastHealthFence()
        registry = ForecastRegistry(health=fence)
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
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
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
    other_iv = tuple(
        point.model_copy(update={"instrument_id": "OTHER", "contract_id": "OTHER"})
        for point in first.iv_series
    )
    other_premium = tuple(
        point.model_copy(update={"instrument_id": "OTHER", "contract_id": "OTHER"})
        for point in first.premium_series
    )
    other = first.model_copy(
        update={
            "request_id": "other-contract",
            "contract_id": "OTHER",
            "iv_series": other_iv,
            "premium_series": other_premium,
        }
    )
    assert tap.try_enqueue(first) is ForecastTapResult.ACCEPTED
    assert tap.try_enqueue(other) is ForecastTapResult.ACCEPTED
    time.sleep(0.02)
    queued = tap.take(timeout=0.1)
    assert queued is not None
    assert queued.wait_ms >= 15
    second = tap.take(timeout=0.1)
    assert second is not None
    assert {queued.request.contract_id, second.request.contract_id} == {"SIM-OPT", "OTHER"}


def test_owner_fault_after_successful_publish_hides_results_without_next_job() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    tap = ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000)
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    fence.publish(_health(request))
    worker = _worker(config, tap, registry, fence, ReplayClock(request.cutoff_ns))
    worker.start()
    assert tap.try_enqueue(request) is ForecastTapResult.ACCEPTED
    deadline = time.time() + 5
    while worker.stats.completed < 1 and time.time() < deadline:
        time.sleep(0.01)
    assert worker.stats.completed >= 1
    assert registry.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns)
    fence.publish(_health(request, epoch=2, clock_ok=False))
    assert registry.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns) == ()
    worker.close()
    assert registry.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns) == ()


def test_fault_during_publication_does_not_commit_stale_snapshot() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting.model_copy(
        update={"inference_timeout_ms": 5_000, "request_max_age_ms": 60_000}
    )
    tap = ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000)
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    fence.publish(_health(request))
    started = threading.Event()
    release = threading.Event()
    attempted: list[tuple[object, tuple]] = []

    worker = _worker(config, tap, registry, fence, ReplayClock(request.cutoff_ns))
    original_publish = worker._publish

    def gated_publish(req, forecasts):
        attempted.append((req, forecasts))
        started.set()
        release.wait(timeout=2)
        original_publish(req, forecasts)

    worker._publish = gated_publish  # type: ignore[method-assign]
    worker.start()
    assert tap.try_enqueue(request) is ForecastTapResult.ACCEPTED
    assert started.wait(timeout=2)
    assert attempted
    assert attempted[0][1]
    fence.publish(_health(request, epoch=2, revision=2))
    release.set()
    deadline = time.time() + 3
    while worker.stats.stale_fenced < 1 and worker.stats.completed < 1 and time.time() < deadline:
        time.sleep(0.01)
    worker.close()
    assert attempted
    assert worker.stats.stale_fenced >= 1
    assert registry.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns) == ()


def _contract_request(base, contract_id: str):
    iv = tuple(
        point.model_copy(update={"instrument_id": contract_id, "contract_id": contract_id})
        for point in base.iv_series
    )
    premium = tuple(
        point.model_copy(update={"instrument_id": contract_id, "contract_id": contract_id})
        for point in base.premium_series
    )
    return base.model_copy(
        update={
            "request_id": f"{base.request_id}:{contract_id}",
            "contract_id": contract_id,
            "iv_series": iv,
            "premium_series": premium,
        }
    )


def test_underlying_kronos_pass_is_reused_across_contracts() -> None:
    from optionsbeta.intelligence.baselines import baseline_forecasts
    from optionsbeta.intelligence.forecast_types import TargetKind

    config = load_config(ROOT / "config" / "system.yaml").forecasting
    tap = ForecastTap(max_items=4, max_bytes=1_000_000, max_request_bytes=1_000_000)
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    fence.publish(_health(request))

    class CountingKronos:
        def __init__(self) -> None:
            self.calls = 0

        def forecast_horizons(self, request, grids, *, generated_ns: int, generated_mono_ns: int):
            self.calls += 1
            closes = tuple(item.candle.close for item in request.candles)
            outputs = []
            for grid in grids:
                base = baseline_forecasts(
                    request,
                    grid,
                    target=TargetKind.UNDERLYING_CLOSE,
                    values=closes,
                    generated_ns=generated_ns,
                    generated_mono_ns=generated_mono_ns,
                    instrument_id=request.symbol,
                )[0]
                outputs.append(
                    base.model_copy(
                        update={
                            "model_name": "Kronos-mini",
                            "model_revision": "reuse-test",
                            "forecast_id": f"reuse-{grid.horizon_seconds}-{request.contract_id}",
                        }
                    )
                )
            return tuple(outputs)

    kronos = CountingKronos()
    worker = _worker(config, tap, registry, fence, ReplayClock(request.cutoff_ns), kronos=kronos)
    first = worker.process_request(request)
    second = worker.process_request(_contract_request(request, "SIM-OPT-2"))
    assert kronos.calls == 1
    assert worker.underlying_inferences == 1
    assert worker.underlying_reuses == 1
    original = [item for item in first if item.model_name == "Kronos-mini"]
    reused = [item for item in second if item.model_name == "Kronos-mini"]
    assert [item.predicted_point for item in original] == [item.predicted_point for item in reused]
    assert {item.horizon_seconds for item in original} == set(config.horizons_seconds)
    assert {item.contract_id for item in reused} == {"SIM-OPT-2"}
    assert original[0].input_digest != reused[0].input_digest
    assert original[0].forecast_id != reused[0].forecast_id


def test_same_epoch_conflicting_health_is_rejected() -> None:
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    fence.publish(_health(request))
    with pytest.raises(ForecastRejected, match="same-epoch"):
        fence.publish(_health(request, revision=2))
    assert fence.snapshot() is not None
    assert fence.snapshot().revision == request.revision


def test_relabeled_or_unbound_series_is_denied_on_enqueue() -> None:
    tap = ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000)
    request = synthetic_request()
    relabeled = request.iv_series[-1].model_copy(update={"run_id": "other-run"})
    denied = request.model_copy(update={"iv_series": request.iv_series[:-1] + (relabeled,)})
    assert tap.try_enqueue(denied) is ForecastTapResult.DENIED
    early = request.iv_series[-1].model_copy(update={"available_ns": request.iv_series[-1].timestamp_ns - 1})
    early_request = request.model_copy(update={"iv_series": request.iv_series[:-1] + (early,)})
    assert tap.try_enqueue(early_request) is ForecastTapResult.DENIED


def test_distribution_conflict_rejects_same_identity() -> None:
    from optionsbeta.intelligence.baselines import baseline_forecasts
    from optionsbeta.intelligence.forecast_types import TargetKind
    from optionsbeta.intelligence.horizons import build_horizon_grid

    request = synthetic_request()
    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=60,
        interval_seconds=60,
    )
    forecast = baseline_forecasts(
        request,
        grid,
        target=TargetKind.UNDERLYING_CLOSE,
        values=tuple(item.candle.close for item in request.candles),
        generated_ns=request.cutoff_ns,
        generated_mono_ns=request.mono_ns,
        instrument_id="SIM",
    )[0]
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = _health(request)
    fence.publish(health)
    registry.publish(
        forecast,
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    conflict = forecast.model_copy(update={"predicted_median": Decimal("1")})
    with pytest.raises(ForecastRejected, match="conflicting"):
        registry.publish(
            conflict,
            health=health,
            now_ns=request.cutoff_ns,
            now_mono_ns=request.mono_ns,
            expected_digest=request.input_digest(),
            request=request,
        )


def test_close_join_is_bounded() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting.model_copy(
        update={"inference_timeout_ms": 50}
    )
    tap = ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000)
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    fence.publish(_health(request))
    started = threading.Event()
    release = threading.Event()

    class Blocked:
        def forecast(self, request, grid, *, generated_ns: int, generated_mono_ns: int):
            started.set()
            release.wait(timeout=5)
            raise ForecastUnavailable("closed")

    worker = _worker(config, tap, registry, fence, ReplayClock(request.cutoff_ns), kronos=Blocked())
    worker.start()
    assert tap.try_enqueue(request) is ForecastTapResult.ACCEPTED
    assert started.wait(timeout=2)
    t0 = time.perf_counter()
    worker.close()
    elapsed = time.perf_counter() - t0
    release.set()
    assert elapsed < (config.inference_timeout_ms / 1000 + 2)
    assert worker._thread is not None
    assert not worker._thread.is_alive()

