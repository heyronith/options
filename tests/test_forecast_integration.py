"""Cumulative synthetic runtime → freeze → forecast worker. Local weights gated."""

from __future__ import annotations

import asyncio
import json
import os
import resource
import time
from decimal import Decimal
from pathlib import Path

import pytest
from test_runtime import Feed, runtime, until

from optionsbeta.config import load_config
from optionsbeta.core.event_bus import EventBus, PublishOutcome
from optionsbeta.intelligence.chronos_engine import ChronosEngine
from optionsbeta.intelligence.device import resolve_device
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap, ForecastTapResult
from optionsbeta.intelligence.forecast_types import IvUnit, SeriesPoint, SeriesProvenance
from optionsbeta.intelligence.forecast_worker import ForecastWorker, summarize_ms
from optionsbeta.intelligence.freeze import freeze_runtime_request
from optionsbeta.intelligence.health import ForecastHealthFence, health_from_runtime
from optionsbeta.intelligence.kronos_engine import KronosEngine
from optionsbeta.market_data.runtime import Status
from test_storage_runtime_integration import _risk_event

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download",
)


def _rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes; Linux reports kilobytes.
    if usage > 10**9:
        return usage / (1024 * 1024)
    if usage > 10**7:
        return usage / (1024 * 1024)
    return usage / 1024


def test_cumulative_runtime_forecasts_and_owner_loop_isolation() -> None:
    async def scenario() -> dict:
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
        await asyncio.wait_for(until(engine, lambda: engine.candles("SIM")), timeout=5)
        if len(engine.candles("SIM")) < 32:
            feed.t.advance(60_000_000_000)
            feed.push()
            await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
            # Bar loop waits a wall-clock minute; wake it after the virtual close.
            engine._bars.set()
            await asyncio.wait_for(until(engine, lambda: len(engine.candles("SIM")) >= 32), timeout=5)

        config = load_config(ROOT / "config" / "system.yaml").forecasting.model_copy(
            update={"allow_amount_proxy": True}
        )
        tap = ForecastTap(
            max_items=config.queue_max_items,
            max_bytes=config.queue_max_bytes,
            max_request_bytes=config.max_request_bytes,
        )
        registry = ForecastRegistry()
        fence = ForecastHealthFence()
        kronos = KronosEngine(config, models_root=ROOT)
        chronos = ChronosEngine(config, models_root=ROOT)
        worker = ForecastWorker(
            config=config,
            tap=tap,
            registry=registry,
            health=fence,
            kronos=kronos,
            chronos=chronos,
            clock=feed.t,
        )
        bus = EventBus(queue_capacity=8)
        risk = bus.subscribe()
        loop_samples: list[float] = []
        coverage = engine.measure()
        snapshot = engine.snapshot("SIM")
        if snapshot is None:
            snapshot = engine.snapshot(feed.symbol)
        request = freeze_runtime_request(
            engine,
            coverage,
            run_id="synth-runtime",
            clock_domain="synth-domain",
            symbol="SIM",
            context_bars=min(config.context_bars, len(engine.candles("SIM"))),
            contract_id=None if snapshot is None else snapshot.contract.instrument_id,
            option_expiration_ns=None if snapshot is None else snapshot.contract.decision_end_ns,
        )
        frozen_digest = request.input_digest()
        if snapshot is not None:
            iv = []
            premium = []
            for index, item in enumerate(request.candles):
                stamp = item.candle.end_ns
                iv.append(
                    SeriesPoint(
                        timestamp_ns=stamp,
                        available_ns=item.available_ns,
                        value=Decimal("0.25") + Decimal(index) * Decimal("0.001"),
                        instrument_id=snapshot.contract.instrument_id,
                        contract_id=snapshot.contract.instrument_id,
                        provenance=SeriesProvenance.TRUSTED_SYNTHETIC_FIXTURE,
                    )
                )
                premium.append(
                    SeriesPoint(
                        timestamp_ns=stamp,
                        available_ns=item.available_ns,
                        value=Decimal("1.20") + Decimal(index) * Decimal("0.01"),
                        instrument_id=snapshot.contract.instrument_id,
                        contract_id=snapshot.contract.instrument_id,
                        provenance=SeriesProvenance.TRUSTED_SYNTHETIC_FIXTURE,
                    )
                )
            request = freeze_runtime_request(
                engine,
                coverage,
                run_id="synth-runtime",
                clock_domain="synth-domain",
                symbol="SIM",
                context_bars=min(config.context_bars, len(engine.candles("SIM"))),
                contract_id=snapshot.contract.instrument_id,
                option_expiration_ns=snapshot.contract.decision_end_ns,
                iv_series=tuple(iv),
                premium_series=tuple(premium),
            )
            frozen_digest = request.input_digest()
        fence.publish(
            health_from_runtime(
                engine,
                coverage,
                epoch=1,
                run_id="synth-runtime",
                clock_domain="synth-domain",
            )
        )
        engine.stop()
        await asyncio.wait_for(task, timeout=5)
        worker.start()
        for sample in range(20):
            t0 = time.perf_counter_ns()
            queued = request.model_copy(update={"request_id": f"{request.request_id}:{sample}"})
            assert tap.try_enqueue(queued) is ForecastTapResult.ACCEPTED
            assert await bus.publish(_risk_event(20_001 + sample)) is PublishOutcome.PUBLISHED
            got = await risk.get()
            assert got.received_timestamp_ns == 20_001 + sample
            loop_samples.append((time.perf_counter_ns() - t0) / 1e6)
        deadline = time.time() + 180
        while worker.stats.completed < 1 and time.time() < deadline:
            await asyncio.sleep(0.05)
        produced = registry.snapshot(now_ns=feed.t.utc_now_ns(), now_mono_ns=feed.t.monotonic_ns())
        assert request.input_digest() == frozen_digest
        worker.close()
        return {
            "forecasts": produced,
            "loop_samples": loop_samples,
            "device": resolve_device(config.inference_device),
            "kronos_device": kronos.device,
            "chronos_device": chronos.device,
            "queue_wait_ms": list(worker.stats.queue_wait_ms),
            "inference_ms": list(worker.stats.inference_ms),
            "worker_stats": {
                "completed": worker.stats.completed,
                "rejected": worker.stats.rejected,
                "timed_out": worker.stats.timed_out,
                "failed": worker.stats.failed,
                "stale_fenced": worker.stats.stale_fenced,
            },
        }

    result = asyncio.run(scenario())
    forecasts = result["forecasts"]
    assert forecasts, result["worker_stats"]
    horizons = {item.horizon_seconds for item in forecasts}
    assert horizons == {60, 180, 300, 600, 900}
    models = {item.model_name for item in forecasts}
    assert "Kronos-mini" in models
    assert "chronos-2" in models
    assert "baseline-no-change" in models
    assert all(item.synthetic for item in forecasts)
    assert all(item.calibration_version is None for item in forecasts)
    metrics = {
        "synthetic": True,
        "label": "synthetic engineering benchmark; not predictive accuracy",
        "device": result["device"],
        "kronos_device": result["kronos_device"],
        "chronos_device": result["chronos_device"],
        "forecast_count": len(forecasts),
        "owner_loop_enqueue_and_bus_ms": summarize_ms(result["loop_samples"]),
        "queue_wait_ms": summarize_ms(result["queue_wait_ms"]),
        "worker_inference_ms": summarize_ms(result["inference_ms"]),
        "rss_mb": _rss_mb(),
        "horizons_seconds": [60, 180, 300, 600, 900],
        "worker_stats": result["worker_stats"],
    }
    out = ROOT / "artifacts" / "forecast_phase4_metrics.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(metrics))
