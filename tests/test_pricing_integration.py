"""Cumulative synthetic freeze → forecast → price. Local weights gated."""

from __future__ import annotations

import asyncio
import json
import os
import resource
import time
from decimal import Decimal
from pathlib import Path

import pytest
from pricing_support import american_contract, pricing_config
from test_runtime import Feed, runtime, until

from optionsbeta.config import load_config
from optionsbeta.core.event_bus import EventBus, PublishOutcome
from optionsbeta.intelligence.chronos_engine import ChronosEngine
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap, ForecastTapResult
from optionsbeta.intelligence.forecast_types import trusted_synthetic_fixture_series
from optionsbeta.intelligence.forecast_worker import ForecastWorker, summarize_ms
from optionsbeta.intelligence.freeze import freeze_runtime_request
from optionsbeta.intelligence.health import ForecastHealthFence, health_from_runtime
from optionsbeta.intelligence.kronos_engine import KronosEngine
from optionsbeta.market_data.runtime import Status
from optionsbeta.pricing.scenarios import generate_joint_scenarios
from optionsbeta.pricing.worker import PricingWorker
from test_storage_runtime_integration import _risk_event

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download",
)


def _rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if usage > 10**9:
        return usage / (1024 * 1024)
    if usage > 10**7:
        return usage / (1024 * 1024)
    return usage / 1024


def test_cumulative_freeze_forecast_price_and_owner_loop_isolation() -> None:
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
            engine._bars.set()
            await asyncio.wait_for(until(engine, lambda: len(engine.candles("SIM")) >= 32), timeout=5)

        forecasting = load_config(ROOT / "config" / "system.yaml").forecasting.model_copy(
            update={"allow_amount_proxy": True}
        )
        pricing = pricing_config()
        tap = ForecastTap(
            max_items=forecasting.queue_max_items,
            max_bytes=forecasting.queue_max_bytes,
            max_request_bytes=forecasting.max_request_bytes,
        )
        fence = ForecastHealthFence()
        registry = ForecastRegistry(health=fence)
        kronos = KronosEngine(forecasting, models_root=ROOT)
        chronos = ChronosEngine(forecasting, models_root=ROOT)
        worker = ForecastWorker(
            config=forecasting,
            tap=tap,
            registry=registry,
            health=fence,
            kronos=kronos,
            chronos=chronos,
            clock=feed.t,
        )
        pricing_worker = PricingWorker(
            pricing=pricing,
            forecasting=forecasting,
            registry=registry,
            clock=feed.t,
        )
        bus = EventBus(queue_capacity=8)
        risk = bus.subscribe()
        loop_samples: list[float] = []
        coverage = engine.measure()
        snapshot = engine.snapshot("SIM") or engine.snapshot(feed.symbol)
        request = freeze_runtime_request(
            engine,
            coverage,
            run_id="synth-runtime",
            clock_domain="synth-domain",
            symbol="SIM",
            context_bars=min(forecasting.context_bars, len(engine.candles("SIM"))),
            health_epoch=1,
            contract_id=None if snapshot is None else snapshot.contract.instrument_id,
        )
        if snapshot is not None:
            stamps = [item.candle.end_ns for item in request.candles]
            available = [item.available_ns for item in request.candles]
            iv = trusted_synthetic_fixture_series(
                run_id="synth-runtime",
                contract_id=snapshot.contract.instrument_id,
                timestamps_ns=stamps,
                available_ns=available,
                values=[Decimal("0.25") + Decimal(index) * Decimal("0.001") for index in range(len(stamps))],
            )
            premium = trusted_synthetic_fixture_series(
                run_id="synth-runtime",
                contract_id=snapshot.contract.instrument_id,
                timestamps_ns=stamps,
                available_ns=available,
                values=[Decimal("1.20") + Decimal(index) * Decimal("0.01") for index in range(len(stamps))],
            )
            request = freeze_runtime_request(
                engine,
                coverage,
                run_id="synth-runtime",
                clock_domain="synth-domain",
                symbol="SIM",
                context_bars=min(forecasting.context_bars, len(engine.candles("SIM"))),
                health_epoch=1,
                contract_id=snapshot.contract.instrument_id,
                iv_series=iv,
                premium_series=premium,
            )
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
        pricing_worker.start()
        t0 = time.perf_counter_ns()
        assert tap.try_enqueue(request) is ForecastTapResult.ACCEPTED
        assert await bus.publish(_risk_event(21_001)) is PublishOutcome.PUBLISHED
        got = await risk.get()
        assert got.received_timestamp_ns == 21_001
        loop_samples.append((time.perf_counter_ns() - t0) / 1e6)
        deadline = time.time() + 180
        while worker.stats.completed < 1 and time.time() < deadline:
            await asyncio.sleep(0.05)
        produced = registry.snapshot(now_ns=feed.t.utc_now_ns(), now_mono_ns=feed.t.monotonic_ns())
        assert produced
        contract = snapshot.contract if snapshot is not None else american_contract()
        started = time.perf_counter()
        structural, comparison, scenarios, comparisons = pricing_worker.price_request(
            request,
            contract,
            spot=Decimal("100"),
            iv=Decimal("0.25"),
            kronos=True,
            chronos=True,
        )
        price_ms = (time.perf_counter() - started) * 1000
        worker.close()
        pricing_worker.close()
        return {
            "forecasts": produced,
            "structural": structural,
            "comparison": comparison,
            "scenarios": scenarios,
            "comparisons": comparisons,
            "loop_samples": loop_samples,
            "price_ms": price_ms,
            "worker_stats": {
                "completed": worker.stats.completed,
                "rejected": worker.stats.rejected,
                "stale_fenced": worker.stats.stale_fenced,
                "failed": worker.stats.failed,
            },
            "context_bars": len(request.candles),
        }

    result = asyncio.run(scenario())
    assert result["forecasts"]
    assert result["structural"].valid
    assert result["comparison"] is not None
    assert result["comparison"].engine_role == "european_comparison"
    assert result["scenarios"]
    assert all(item.estimated_future_bid is None for item in result["scenarios"])
    assert result["comparisons"]
    assert all(item.averaged is False for item in result["comparisons"])
    assert all(item.direct_chronos_premium is not None for item in result["comparisons"])
    metrics = {
        "synthetic": True,
        "label": "synthetic freeze-forecast-price; not predictive accuracy or executable premium",
        "forecast_count": len(result["forecasts"]),
        "scenario_count": len(result["scenarios"]),
        "owner_loop_enqueue_and_bus_ms": summarize_ms(result["loop_samples"]),
        "full_batch_price_ms": result["price_ms"],
        "rss_mb": _rss_mb(),
        "context_bars": result["context_bars"],
        "worker_stats": result["worker_stats"],
        "theoretical_price": str(result["structural"].theoretical_price),
    }
    out = ROOT / "artifacts" / "pricing_phase5_metrics.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(metrics))
    _ = generate_joint_scenarios
