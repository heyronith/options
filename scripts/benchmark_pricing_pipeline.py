#!/usr/bin/env python3
"""Cumulative synthetic forecast+pricing benchmark. Does not download or persist real data."""

from __future__ import annotations

import json
import os
import resource
import sys
import time
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from forecast_support import synthetic_request  # noqa: E402
from pricing_support import american_contract, pricing_config  # noqa: E402

from optionsbeta.config import InferenceDevice, load_config  # noqa: E402
from optionsbeta.intelligence.chronos_engine import ChronosEngine  # noqa: E402
from optionsbeta.intelligence.forecast_registry import ForecastRegistry  # noqa: E402
from optionsbeta.intelligence.forecast_tap import ForecastTap, ForecastTapResult  # noqa: E402
from optionsbeta.intelligence.forecast_worker import ForecastWorker, summarize_ms  # noqa: E402
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence  # noqa: E402
from optionsbeta.intelligence.kronos_engine import KronosEngine  # noqa: E402
from optionsbeta.pricing.worker import PricingWorker  # noqa: E402

CONTEXTS = (32, 256)
CONTRACTS = 8
FRESHNESS_MS = 2000


class SessionClock:
    """Wall-monotonic clock whose UTC starts at the synthetic session cutoff."""

    def __init__(self, start_utc_ns: int) -> None:
        self._start_utc_ns = start_utc_ns
        self._start_mono_ns = time.monotonic_ns()

    def utc_now_ns(self) -> int:
        return self._start_utc_ns + (time.monotonic_ns() - self._start_mono_ns)

    def monotonic_ns(self) -> int:
        return time.monotonic_ns()


def rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if usage > 10**9:
        return usage / (1024 * 1024)
    if usage > 10**7:
        return usage / (1024 * 1024)
    return usage / 1024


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


def _health(request) -> ForecastHealth:
    return ForecastHealth(
        epoch=request.health_epoch,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )


def run_context(context_bars: int) -> dict:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting.model_copy(
        update={
            "context_bars": context_bars,
            "min_context_bars": 32,
            "kronos_device": InferenceDevice.MPS,
            "chronos_device": InferenceDevice.MPS,
        }
    )
    pricing = pricing_config()
    fixture = synthetic_request(count=context_bars)
    clock = SessionClock(fixture.cutoff_ns)
    request = fixture
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence, max_items=2048)
    kronos = KronosEngine(forecasting, models_root=ROOT)
    chronos = ChronosEngine(forecasting, models_root=ROOT)
    tap = ForecastTap(max_items=16, max_bytes=8_388_608, max_request_bytes=1_048_576)
    worker = ForecastWorker(
        config=forecasting,
        tap=tap,
        registry=registry,
        health=fence,
        kronos=kronos,
        chronos=chronos,
        clock=clock,
    )
    pricing_worker = PricingWorker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        clock=clock,
    )
    as_of_mono = clock.monotonic_ns()
    request = request.model_copy(update={"mono_ns": as_of_mono})
    fence.publish(_health(request))
    requests = [request] + [_contract_request(request, f"SIM-OPT-{index}") for index in range(1, CONTRACTS)]
    worker.start()
    started = time.perf_counter()
    owner_samples = []
    for item in requests:
        t0 = time.perf_counter_ns()
        queued = item.model_copy(update={"mono_ns": as_of_mono})
        assert tap.try_enqueue(queued) is ForecastTapResult.ACCEPTED
        owner_samples.append((time.perf_counter_ns() - t0) / 1e6)
    requests = [item.model_copy(update={"mono_ns": as_of_mono}) for item in requests]
    deadline = time.time() + 30
    while (
        worker.stats.completed + worker.stats.stale_fenced + worker.stats.rejected + worker.stats.failed
        < CONTRACTS
        and time.time() < deadline
    ):
        time.sleep(0.02)
    forecast_ms = (time.perf_counter() - started) * 1000
    worker.close()
    price_samples = []
    rejected = 0
    stale = 0
    rejection_reasons: list[str] = []
    scenario_counts = []
    for item in requests:
        t0 = time.perf_counter()
        try:
            structural, comparison, scenarios, comparisons = pricing_worker.price_request(
                item,
                american_contract(instrument_id=item.contract_id, option_symbol=item.contract_id),
                spot=Decimal("100"),
                iv=Decimal("0.25"),
                kronos=True,
                chronos=True,
            )
            price_samples.append((time.perf_counter() - t0) * 1000)
            scenario_counts.append(len(scenarios))
            if comparison is None or not structural.valid or not comparisons:
                rejected += 1
        except Exception as exc:
            rejected += 1
            reason = str(exc)
            rejection_reasons.append(reason)
            if "stale" in reason:
                stale += 1
    return {
        "synthetic": True,
        "context_bars": context_bars,
        "contracts": CONTRACTS,
        "forecast_completed": worker.stats.completed,
        "forecast_stale_fenced": worker.stats.stale_fenced,
        "forecast_rejected": worker.stats.rejected,
        "forecast_failed": worker.stats.failed,
        "forecast_batch_ms": forecast_ms,
        "owner_enqueue_ms": summarize_ms(owner_samples),
        "pricing_ms": summarize_ms(price_samples),
        "pricing_rejected": rejected,
        "pricing_stale": stale,
        "pricing_rejection_reasons": rejection_reasons,
        "scenario_counts": scenario_counts,
        "underlying_inferences": worker.underlying_inferences,
        "underlying_reuses": worker.underlying_reuses,
        "rss_mb": rss_mb(),
        "n_price": len(price_samples),
        "freshness_gate_ms": FRESHNESS_MS,
        "label": "synthetic engineering benchmark; not predictive accuracy or executable premium",
    }


def main() -> None:
    if os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1":
        raise SystemExit("set OPTIONSBETA_FORECAST_WEIGHTS=1")
    results = [run_context(context) for context in CONTEXTS]
    out = ROOT / "artifacts" / "pricing_pipeline_benchmark.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
