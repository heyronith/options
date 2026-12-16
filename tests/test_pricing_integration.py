"""Cumulative synthetic freeze → forecast → queued price. Local weights gated."""

from __future__ import annotations

import asyncio
import json
import os
import resource
import time
from decimal import Decimal
from pathlib import Path

import pytest
from pricing_support import make_pricing_worker, pricing_config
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
from optionsbeta.pricing.types import ObservedPricingInputs
from test_storage_runtime_integration import _risk_event

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download",
)


class SessionClock:
    """Wall-monotonic clock aligned to the frozen decision cutoff and mono."""

    def __init__(self, start_utc_ns: int, start_mono_ns: int) -> None:
        self._utc0 = start_utc_ns
        self._mono0 = start_mono_ns
        self._wall0 = time.monotonic_ns()

    def utc_now_ns(self) -> int:
        return self._utc0 + (time.monotonic_ns() - self._wall0)

    def monotonic_ns(self) -> int:
        return self._mono0 + (time.monotonic_ns() - self._wall0)


def _rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if usage > 10**9:
        return usage / (1024 * 1024)
    if usage > 10**7:
        return usage / (1024 * 1024)
    return usage / 1024


def _observed(snapshot, request) -> ObservedPricingInputs:
    stock = snapshot.stock
    iv = request.iv_series[-1].value if request.iv_series else Decimal("0.25")
    return ObservedPricingInputs(
        cutoff_ns=request.cutoff_ns,
        underlying_id=request.symbol,
        contract_id=snapshot.contract.instrument_id,
        spot=stock.quote.bid,
        spot_timestamp_ns=stock.quote.timestamp_ns,
        spot_available_ns=stock.available_ns or stock.received_ns,
        iv=iv,
        iv_timestamp_ns=request.iv_series[-1].timestamp_ns if request.iv_series else request.cutoff_ns,
        iv_available_ns=request.iv_series[-1].available_ns if request.iv_series else request.cutoff_ns,
        synthetic=True,
    )


def test_cumulative_queued_forecast_price_under_owner_loop() -> None:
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
        coverage = engine.measure()
        snapshot = engine.snapshot("SIM") or engine.snapshot(feed.symbol)
        assert snapshot is not None
        warmup = freeze_runtime_request(
            engine,
            coverage,
            run_id="synth-runtime",
            clock_domain="synth-domain",
            symbol="SIM",
            context_bars=min(forecasting.context_bars, len(engine.candles("SIM"))),
            health_epoch=1,
            contract_id=snapshot.contract.instrument_id,
        )
        warmup_stamps = [item.candle.end_ns for item in warmup.candles]
        warmup_available = [item.available_ns for item in warmup.candles]
        warmup = freeze_runtime_request(
            engine,
            coverage,
            run_id="synth-runtime",
            clock_domain="synth-domain",
            symbol="SIM",
            context_bars=min(forecasting.context_bars, len(engine.candles("SIM"))),
            health_epoch=1,
            contract_id=snapshot.contract.instrument_id,
            iv_series=trusted_synthetic_fixture_series(
                run_id="synth-runtime",
                contract_id=snapshot.contract.instrument_id,
                timestamps_ns=warmup_stamps,
                available_ns=warmup_available,
                values=[Decimal("0.25") + Decimal(index) * Decimal("0.001") for index in range(len(warmup_stamps))],
            ),
            premium_series=trusted_synthetic_fixture_series(
                run_id="synth-runtime",
                contract_id=snapshot.contract.instrument_id,
                timestamps_ns=warmup_stamps,
                available_ns=warmup_available,
                values=[Decimal("1.20") + Decimal(index) * Decimal("0.01") for index in range(len(warmup_stamps))],
            ),
        )
        kronos = KronosEngine(forecasting, models_root=ROOT)
        chronos = ChronosEngine(forecasting, models_root=ROOT)
        ForecastWorker(
            config=forecasting,
            tap=ForecastTap(
                max_items=forecasting.queue_max_items,
                max_bytes=forecasting.queue_max_bytes,
                max_request_bytes=forecasting.max_request_bytes,
            ),
            registry=ForecastRegistry(),
            health=ForecastHealthFence(),
            kronos=kronos,
            chronos=chronos,
            clock=feed.t,
        ).process_request(warmup)
        coverage = engine.measure()
        snapshot = engine.snapshot("SIM") or engine.snapshot(feed.symbol)
        assert snapshot is not None
        clock = SessionClock(coverage.cutoff_ns, coverage.mono_ns)
        fence = ForecastHealthFence()
        registry = ForecastRegistry(health=fence)
        worker = ForecastWorker(
            config=forecasting,
            tap=tap,
            registry=registry,
            health=fence,
            kronos=kronos,
            chronos=chronos,
            clock=clock,
        )
        pricing_worker, published = make_pricing_worker(
            pricing=pricing,
            forecasting=forecasting,
            registry=registry,
            health=fence,
            clock=clock,
        )
        bus = EventBus(queue_capacity=8)
        risk = bus.subscribe()
        loop_samples: list[float] = []
        request = freeze_runtime_request(
            engine,
            coverage,
            run_id="synth-runtime",
            clock_domain="synth-domain",
            symbol="SIM",
            context_bars=min(forecasting.context_bars, len(engine.candles("SIM"))),
            health_epoch=1,
            contract_id=snapshot.contract.instrument_id,
        )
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
        observed = _observed(snapshot, request)
        heartbeat = health_from_runtime(
            engine,
            coverage,
            epoch=1,
            run_id="synth-runtime",
            clock_domain="synth-domain",
        )
        fence.publish(heartbeat)
        worker.start()
        pricing_worker.start()
        t0 = time.perf_counter_ns()
        assert tap.try_enqueue(request) is ForecastTapResult.ACCEPTED
        first = _risk_event(21_001)
        assert await bus.publish(first) is PublishOutcome.PUBLISHED
        got = await risk.get()
        assert got.received_timestamp_ns == 21_001
        risk.acknowledge(got.event_id)
        loop_samples.append((time.perf_counter_ns() - t0) / 1e6)
        deadline = time.time() + 8
        priced = None
        queued_price = False
        heartbeat_count = 0
        while time.time() < deadline:
            fence.publish(heartbeat)
            heartbeat_count += 1
            t1 = time.perf_counter_ns()
            event = _risk_event(21_002 + heartbeat_count)
            assert await bus.publish(event) is PublishOutcome.PUBLISHED
            received = await risk.get()
            risk.acknowledge(received.event_id)
            loop_samples.append((time.perf_counter_ns() - t1) / 1e6)
            produced = registry.snapshot(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
            if produced and not queued_price:
                queued_price = pricing_worker.try_enqueue(
                    request,
                    snapshot.contract,
                    observed=observed,
                )
            live = published.snapshot(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
            if live:
                priced = live[0]
                break
            await asyncio.sleep(0.01)
        runtime_status = engine.status.value
        runtime_alive = not task.done()
        worker.close()
        pricing_worker.close()
        engine.stop()
        try:
            await asyncio.wait_for(task, timeout=5)
        except Exception:
            pass
        return {
            "priced": priced,
            "loop_samples": loop_samples,
            "heartbeat_count": heartbeat_count,
            "queued_price": queued_price,
            "worker_stats": {
                "completed": worker.stats.completed,
                "rejected": worker.stats.rejected,
                "stale_fenced": worker.stats.stale_fenced,
                "failed": worker.stats.failed,
            },
            "pricing_stats": {
                "completed": pricing_worker.stats.completed,
                "rejected": pricing_worker.stats.rejected,
                "stale": pricing_worker.stats.stale,
                "failed": pricing_worker.stats.failed,
                "admission_rejected": pricing_worker.stats.admission_rejected,
                "reasons": list(pricing_worker.stats.rejection_reasons),
                "queue_wait_ms": summarize_ms(list(pricing_worker.stats.queue_wait_ms)),
                "latency_ms": summarize_ms(list(pricing_worker.stats.latency_ms)),
            },
            "context_bars": len(request.candles),
            "forecast_inference_ms": summarize_ms(list(worker.stats.inference_ms)),
            "request_age_ms": (clock.monotonic_ns() - request.mono_ns) / 1_000_000,
            "runtime_status": runtime_status,
            "runtime_alive": runtime_alive,
        }

    result = asyncio.run(scenario())
    assert result["priced"] is not None, result
    assert result["heartbeat_count"] > 1
    assert result["queued_price"]
    batch = result["priced"]
    assert batch.valid
    assert batch.base.valid
    assert batch.base.engine_role == "american_structural"
    assert batch.european_comparison is not None
    assert batch.scenario_prices
    assert len(batch.scenario_prices) == len(batch.scenarios)
    assert all(item.valid and item.theoretical_premium is not None for item in batch.scenario_prices)
    assert all(item.estimated_future_bid is None for item in batch.scenario_prices)
    assert batch.comparisons
    assert all(item.structural_theoretical is not None for item in batch.comparisons)
    assert all(item.averaged is False for item in batch.comparisons)
    assert all(item.comparison_kind == "median_spot_median_iv_scenario_v1" for item in batch.comparisons)
    assert {item.horizon_seconds for item in batch.comparisons} == {60, 180, 300, 600, 900}
    metrics = {
        "synthetic": True,
        "label": "synthetic queued freeze-forecast-price; not predictive accuracy or executable premium",
        "forecast_count": len(batch.forecast_ids),
        "scenario_count": len(batch.scenario_prices),
        "owner_loop_enqueue_and_bus_ms": summarize_ms(result["loop_samples"]),
        "heartbeat_count": result["heartbeat_count"],
        "runtime_status_at_price": result["runtime_status"],
        "full_batch_price_ms": result["pricing_stats"]["latency_ms"],
        "queue_wait_ms": result["pricing_stats"]["queue_wait_ms"],
        "request_age_ms": result["request_age_ms"],
        "rss_mb": _rss_mb(),
        "context_bars": result["context_bars"],
        "worker_stats": result["worker_stats"],
        "pricing_stats": result["pricing_stats"],
        "theoretical_price": str(batch.base.theoretical_price),
        "observed_spot": str(batch.observed.spot),
        "observed_iv": str(batch.observed.iv),
    }
    out = ROOT / "artifacts" / "pricing_phase5_metrics.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(metrics))
