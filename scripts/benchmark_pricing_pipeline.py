#!/usr/bin/env python3
"""Queued synthetic forecast+pricing benchmark. Does not download or persist real data."""

from __future__ import annotations

import json
import os
import resource
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from forecast_support import synthetic_request  # noqa: E402
from pricing_support import american_contract, make_pricing_worker, observed_inputs, pricing_config  # noqa: E402

from optionsbeta.config import InferenceDevice, load_config  # noqa: E402
from optionsbeta.intelligence.chronos_engine import ChronosEngine  # noqa: E402
from optionsbeta.intelligence.forecast_registry import ForecastRegistry  # noqa: E402
from optionsbeta.intelligence.forecast_tap import ForecastTap, ForecastTapResult  # noqa: E402
from optionsbeta.intelligence.forecast_worker import ForecastWorker, summarize_ms  # noqa: E402
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence  # noqa: E402
from optionsbeta.intelligence.kronos_engine import KronosEngine  # noqa: E402
from optionsbeta.pricing.worker import CONTEXT_256_CONSERVATIVE_CAP  # noqa: E402

CONTEXTS = (32, 256)
CONTRACTS = 8
REPEATS = 3
FRESHNESS_MS = 2000


class SessionClock:
    """Wall-monotonic clock whose UTC starts at the synthetic session cutoff."""

    def __init__(self, start_utc_ns: int, start_mono_ns: int = 0) -> None:
        self._utc0 = start_utc_ns
        self._mono0 = start_mono_ns
        self._wall0 = time.monotonic_ns()

    def utc_now_ns(self) -> int:
        return self._utc0 + (time.monotonic_ns() - self._wall0)

    def monotonic_ns(self) -> int:
        return self._mono0 + (time.monotonic_ns() - self._wall0)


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


def _fully_valid(batch) -> bool:
    if not batch.valid or not batch.base.valid or batch.base.theoretical_price is None:
        return False
    if not batch.scenario_prices or not batch.comparisons:
        return False
    if len(batch.scenario_prices) != len(batch.scenarios):
        return False
    if any(not item.valid or item.theoretical_premium is None for item in batch.scenario_prices):
        return False
    if any(item.structural_theoretical is None or item.direct_chronos_premium is None for item in batch.comparisons):
        return False
    return True


def run_context(context_bars: int, *, run_index: int) -> dict:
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
    kronos = KronosEngine(forecasting, models_root=ROOT)
    chronos = ChronosEngine(forecasting, models_root=ROOT)
    warmup_clock = SessionClock(fixture.cutoff_ns, fixture.mono_ns)
    ForecastWorker(
        config=forecasting,
        tap=ForecastTap(max_items=2, max_bytes=8_388_608, max_request_bytes=1_048_576),
        registry=ForecastRegistry(),
        health=ForecastHealthFence(),
        kronos=kronos,
        chronos=chronos,
        clock=warmup_clock,
    ).process_request(fixture)
    clock = SessionClock(fixture.cutoff_ns, fixture.mono_ns)
    request = fixture.model_copy(update={"mono_ns": clock.monotonic_ns()})
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence, max_items=2048)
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
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=clock,
    )
    heartbeat = _health(request)
    fence.publish(heartbeat)
    requests = [request] + [_contract_request(request, f"SIM-OPT-{index}") for index in range(1, CONTRACTS)]
    requests = [item.model_copy(update={"mono_ns": request.mono_ns}) for item in requests]
    worker.start()
    pricing_worker.start()
    started = time.perf_counter()
    owner_samples = []
    admitted = 0
    forecast_rejected = 0
    queued_pricing: set[str] = set()
    admission_rejected: set[str] = set()
    last_admission_reason: dict[str, str] = {}
    for item in requests:
        t0 = time.perf_counter_ns()
        if tap.try_enqueue(item) is ForecastTapResult.ACCEPTED:
            admitted += 1
        else:
            forecast_rejected += 1
        fence.publish(heartbeat)
        owner_samples.append((time.perf_counter_ns() - t0) / 1e6)
    deadline = time.time() + 16
    peak_complete = 0
    peak_live = ()
    peak_ages: list[float] = []
    peak_occupied = 0
    while time.time() < deadline:
        fence.publish(heartbeat)
        occupied = len(pricing_worker._queue) + pricing_worker._inflight
        if occupied > peak_occupied:
            peak_occupied = occupied
        produced = registry.snapshot(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
        digests = {item.input_digest for item in produced}
        for item in requests:
            if item.request_id in queued_pricing:
                continue
            if item.input_digest() not in digests:
                continue
            contract = american_contract(instrument_id=item.contract_id, option_symbol=item.contract_id)
            observed = observed_inputs(item, contract, spot="100", iv="0.25")
            if pricing_worker.try_enqueue(item, contract, observed=observed):
                queued_pricing.add(item.request_id)
                admission_rejected.discard(item.request_id)
            else:
                admission_rejected.add(item.request_id)
                if pricing_worker.stats.rejection_reasons:
                    last_admission_reason[item.request_id] = pricing_worker.stats.rejection_reasons[-1]
        live = published.snapshot(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
        complete_now = tuple(batch for batch in live if _fully_valid(batch))
        if len(complete_now) > peak_complete:
            peak_complete = len(complete_now)
            peak_live = complete_now
            peak_ages = [
                (clock.monotonic_ns() - batch.request_mono_ns) / 1_000_000 for batch in complete_now
            ]
        finished = (
            worker.stats.completed + worker.stats.stale_fenced + worker.stats.rejected + worker.stats.failed
            >= CONTRACTS
        )
        pricing_done = (
            pricing_worker.stats.completed
            + pricing_worker.stats.stale
            + pricing_worker.stats.rejected
            + pricing_worker.stats.failed
            >= len(queued_pricing)
            and not pricing_worker._queue
            and pricing_worker._inflight == 0
        )
        aged_out = (clock.monotonic_ns() - request.mono_ns) > pricing.request_max_age_ms * 1_000_000
        remaining_unresolved = [
            item.request_id
            for item in requests
            if item.request_id not in queued_pricing and item.request_id not in admission_rejected
        ]
        if finished and pricing_done and not remaining_unresolved:
            break
        if aged_out and finished and pricing_done:
            break
        time.sleep(0.01)
    elapsed_ms = (time.perf_counter() - started) * 1000
    worker.close()
    pricing_worker.close()
    complete_valid = peak_complete
    live = peak_live
    ages = peak_ages
    published_ids = {batch.request_id for batch in live}
    terminal_outcomes = {}
    for item in requests:
        if item.request_id in published_ids:
            terminal_outcomes[item.request_id] = "published_fully_valid"
        elif item.request_id in queued_pricing:
            terminal_outcomes[item.request_id] = "queued_without_fully_valid_publication"
        elif item.request_id in admission_rejected:
            reason = last_admission_reason.get(item.request_id, "admission_rejected")
            terminal_outcomes[item.request_id] = f"admission_rejected:{reason}"
        else:
            terminal_outcomes[item.request_id] = "not_enqueued"
    conservative_cap = (
        min(pricing.admission_max_contracts, CONTEXT_256_CONSERVATIVE_CAP)
        if context_bars >= 256
        else pricing.admission_max_contracts
    )
    return {
        "synthetic": True,
        "run_index": run_index,
        "context_bars": context_bars,
        "contracts": CONTRACTS,
        "forecast_admitted": admitted,
        "forecast_completed": worker.stats.completed,
        "forecast_stale_fenced": worker.stats.stale_fenced,
        "forecast_rejected": worker.stats.rejected,
        "forecast_failed": worker.stats.failed,
        "forecast_admission_rejected": forecast_rejected,
        "elapsed_ms": elapsed_ms,
        "owner_enqueue_ms": summarize_ms(owner_samples),
        "owner_loop_latency_ms": summarize_ms(owner_samples),
        "pricing_completed_batches": pricing_worker.stats.completed,
        "complete_valid_batches": complete_valid,
        "terminal_outcomes": terminal_outcomes,
        "occupancy_admission": pricing.admission_max_contracts,
        "conservative_admission_cap": conservative_cap,
        "peak_occupied": peak_occupied,
        "fully_valid_publications": complete_valid,
        "pricing_ms": summarize_ms(list(pricing_worker.stats.latency_ms)),
        "pricing_queue_wait_ms": summarize_ms(list(pricing_worker.stats.queue_wait_ms)),
        "pricing_rejected": pricing_worker.stats.rejected,
        "pricing_stale": pricing_worker.stats.stale,
        "pricing_failed": pricing_worker.stats.failed,
        "pricing_admitted": len(queued_pricing),
        "pricing_admission_rejected": len(admission_rejected - queued_pricing),
        "pricing_admission_reject_attempts": pricing_worker.stats.admission_rejected,
        "pricing_rejection_reasons": list(pricing_worker.stats.rejection_reasons),
        "request_age_ms": ages,
        "underlying_inferences": worker.underlying_inferences,
        "underlying_reuses": worker.underlying_reuses,
        "rss_mb": rss_mb(),
        "n_price": complete_valid,
        "freshness_gate_ms": FRESHNESS_MS,
        "admission_max_contracts": pricing.admission_max_contracts,
        "capacity_certified": False,
        "label": "synthetic queued engineering benchmark; not predictive accuracy or executable premium",
    }


def summarize_repeats(runs: list[dict]) -> dict:
    fully_valid = [int(item["fully_valid_publications"]) for item in runs]
    admitted = [int(item["pricing_admitted"]) for item in runs]
    rejected = [int(item["pricing_admission_rejected"]) for item in runs]
    reject_attempts = [int(item["pricing_admission_reject_attempts"]) for item in runs]
    owner_p50 = [float(item["owner_enqueue_ms"]["p50"]) for item in runs]
    owner_p95 = [float(item["owner_enqueue_ms"]["p95"]) for item in runs]
    peak_occupied = [int(item["peak_occupied"]) for item in runs]
    return {
        "repeats": len(runs),
        "context_bars": runs[0]["context_bars"],
        "conservative_admission_cap": runs[0]["conservative_admission_cap"],
        "fully_valid_publications": fully_valid,
        "pricing_admitted": admitted,
        "pricing_admission_rejected": rejected,
        "pricing_admission_reject_attempts": reject_attempts,
        "peak_occupied": peak_occupied,
        "owner_enqueue_p50_ms": owner_p50,
        "owner_enqueue_p95_ms": owner_p95,
        "observed_fully_valid_min": min(fully_valid) if fully_valid else 0,
        "observed_fully_valid_max": max(fully_valid) if fully_valid else 0,
        "capacity_certified": False,
        "note": "repeated synthetic measurement; not a capacity certification",
    }


def main() -> None:
    if os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1":
        raise SystemExit("set OPTIONSBETA_FORECAST_WEIGHTS=1")
    repeated = []
    summaries = []
    for context in CONTEXTS:
        runs = [run_context(context, run_index=index) for index in range(1, REPEATS + 1)]
        repeated.extend(runs)
        summaries.append(summarize_repeats(runs))
    payload = {
        "synthetic": True,
        "repeats": REPEATS,
        "freshness_gate_ms": FRESHNESS_MS,
        "runs": repeated,
        "summaries": summaries,
        "capacity_certified": False,
        "label": "synthetic queued engineering benchmark; not predictive accuracy or executable premium",
    }
    out = ROOT / "artifacts" / "pricing_pipeline_benchmark.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(payload, indent=2))


if __name__ == "__main__":
    main()
