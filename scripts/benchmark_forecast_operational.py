#!/usr/bin/env python3
"""Warm queued-worker publication benchmark. Synthetic only. Does not download."""

from __future__ import annotations

import argparse
import gc
import json
import os
import resource
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from forecast_support import synthetic_request  # noqa: E402

from optionsbeta.config import InferenceDevice, load_config  # noqa: E402
from optionsbeta.intelligence.chronos_engine import ChronosEngine  # noqa: E402
from optionsbeta.intelligence.device import mps_usable  # noqa: E402
from optionsbeta.intelligence.forecast_registry import ForecastRegistry  # noqa: E402
from optionsbeta.intelligence.forecast_tap import ForecastTap, ForecastTapResult  # noqa: E402
from optionsbeta.intelligence.forecast_worker import ForecastWorker, summarize_ms  # noqa: E402
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence  # noqa: E402
from optionsbeta.intelligence.kronos_engine import KronosEngine  # noqa: E402
from optionsbeta.intelligence.weights import FREE_SPACE_RESERVE_BYTES  # noqa: E402

FRESHNESS_MS = 2000
CONTEXTS = (32, 256)
CONTRACTS = 8
WARM_REPEATS = 8
PAIRINGS = (
    {
        "name": "kronos-base-mps+chronos-3-large-cpu",
        "kronos_model": "Kronos-base",
        "chronos_model": "chronos-3-large",
        "kronos_device": InferenceDevice.MPS,
        "chronos_device": InferenceDevice.CPU,
    },
    {
        "name": "kronos-base-mps+chronos-3-base-cpu",
        "kronos_model": "Kronos-base",
        "chronos_model": "chronos-3-base",
        "kronos_device": InferenceDevice.MPS,
        "chronos_device": InferenceDevice.CPU,
    },
    {
        "name": "kronos-base-mps+chronos-2-mps",
        "kronos_model": "Kronos-base",
        "chronos_model": "chronos-2",
        "kronos_device": InferenceDevice.MPS,
        "chronos_device": InferenceDevice.MPS,
    },
)
class AdvancingClock:
    """Paired UTC/monotonic clock: UTC starts at the synthetic cutoff and advances with wall time."""

    def __init__(self, start_utc_ns: int) -> None:
        self._utc0 = start_utc_ns
        self._mono0 = time.monotonic_ns()

    def utc_now_ns(self) -> int:
        return self._utc0 + (time.monotonic_ns() - self._mono0)

    def monotonic_ns(self) -> int:
        return time.monotonic_ns()


FALLBACK = {
    "name": "kronos-mini-mps+chronos-2-mps",
    "kronos_model": "Kronos-mini",
    "chronos_model": "chronos-2",
    "kronos_device": InferenceDevice.MPS,
    "chronos_device": InferenceDevice.MPS,
}


def rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return usage / (1024 * 1024) if usage > 10_000_000 else usage / 1024


def mps_memory() -> dict[str, float] | None:
    try:
        import torch
    except ImportError:
        return None
    if not hasattr(torch, "mps") or not torch.backends.mps.is_available():
        return None
    current = float(torch.mps.current_allocated_memory()) / (1024 * 1024)
    driver = (
        float(torch.mps.driver_allocated_memory()) / (1024 * 1024)
        if hasattr(torch.mps, "driver_allocated_memory")
        else None
    )
    return {"current_allocated_mb": current, "driver_allocated_mb": driver}


def disk_ok() -> bool:
    return shutil.disk_usage(ROOT).free >= FREE_SPACE_RESERVE_BYTES


def wait_for_reserve(timeout_s: float = 180.0) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if disk_ok():
            return True
        time.sleep(2)
    return disk_ok()


def unload() -> None:
    gc.collect()
    try:
        import torch
    except ImportError:
        return
    if hasattr(torch, "mps") and torch.backends.mps.is_available():
        torch.mps.empty_cache()
    gc.collect()


def clone_contract(request, contract_id: str, index: int):
    iv = tuple(
        point.model_copy(update={"instrument_id": contract_id, "contract_id": contract_id})
        for point in request.iv_series
    )
    premium = tuple(
        point.model_copy(update={"instrument_id": contract_id, "contract_id": contract_id})
        for point in request.premium_series
    )
    return request.model_copy(
        update={
            "request_id": f"{request.request_id}:{index}:{contract_id}",
            "contract_id": contract_id,
            "iv_series": iv,
            "premium_series": premium,
        }
    )


def health_for(request, clock) -> ForecastHealth:
    return ForecastHealth(
        epoch=request.health_epoch,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=clock.utc_now_ns(),
        mono_ns=clock.monotonic_ns(),
        shutdown=False,
    )


def live_request(
    base,
    clock,
    *,
    index: int,
    contract_id: str | None = None,
    mono_ns: int | None = None,
):
    request = base if contract_id is None else clone_contract(base, contract_id, index)
    return request.model_copy(
        update={
            "request_id": f"{request.request_id}:live:{index}",
            "mono_ns": clock.monotonic_ns() if mono_ns is None else mono_ns,
        }
    )


def expected_forecasts(config, request) -> int:
    horizons = len(config.horizons_seconds)
    total = horizons * 2  # underlying baselines
    total += horizons  # Kronos
    if request.iv_series:
        total += horizons * 3  # IV baselines + Chronos
    if request.premium_series:
        total += horizons * 3
    return total


def _merge_job_reports(samples: list[dict]) -> dict:
    publish_values = []
    freshness_values = []
    for item in samples:
        if item["publish_latency_ms"]["n"]:
            publish_values.append(item["publish_latency_ms"]["p50"])
        if item["freshness_age_ms"]["n"]:
            freshness_values.append(item["freshness_age_ms"]["p50"])
    merged = {
        "accepted": sum(item["accepted"] for item in samples),
        "dropped": sum(item["dropped"] for item in samples),
        "published_requests": sum(item["published_requests"] for item in samples),
        "expired_requests": sum(item["expired_requests"] for item in samples),
        "completed_jobs": sum(item["completed_jobs"] for item in samples),
        "stale_fenced_jobs": sum(item["stale_fenced_jobs"] for item in samples),
        "failed_jobs": sum(item["failed_jobs"] for item in samples),
        "registry_forecasts": samples[-1]["registry_forecasts"] if samples else 0,
        "expected_forecasts_per_request": samples[-1]["expected_forecasts_per_request"] if samples else 0,
        "queue_wait_ms": samples[-1]["queue_wait_ms"] if samples else summarize_ms([]),
        "inference_ms": samples[-1]["inference_ms"] if samples else summarize_ms([]),
        "publish_latency_ms": summarize_ms(publish_values),
        "freshness_age_ms": summarize_ms(freshness_values),
        "within_2s": bool(freshness_values)
        and max(freshness_values) <= FRESHNESS_MS
        and sum(item["expired_requests"] for item in samples) == 0
        and sum(item["stale_fenced_jobs"] for item in samples) == 0
        and sum(item["published_requests"] for item in samples) == sum(item["accepted"] for item in samples),
        "underlying_inferences": samples[-1]["underlying_inferences"] if samples else 0,
        "underlying_reuses": samples[-1]["underlying_reuses"] if samples else 0,
        "underlying_output_consistent": all(
            item.get("underlying_output_consistent", True) for item in samples
        ),
        "n": len(samples),
    }
    return merged


def wait_until(predicate, timeout_s: float) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


def run_jobs(worker, tap, registry, fence, clock, requests, config, timeout_s: float) -> dict:
    accepted = 0
    dropped = 0
    publish_ms: list[float] = []
    freshness_ms: list[float] = []
    published_ids: set[str] = set()
    started_stats = (
        worker.stats.completed,
        worker.stats.stale_fenced,
        worker.stats.failed,
        worker.stats.rejected,
        worker.stats.timed_out,
    )
    enqueue_marks: dict[str, int] = {}
    digest_to_request = {request.input_digest(): request for request in requests}
    for request in requests:
        t0 = time.monotonic_ns()
        result = tap.try_enqueue(request)
        if result is ForecastTapResult.ACCEPTED:
            accepted += 1
            enqueue_marks[request.request_id] = t0
        else:
            dropped += 1
    target_done = (
        started_stats[0]
        + started_stats[1]
        + started_stats[2]
        + started_stats[3]
        + started_stats[4]
        + accepted
    )

    def finished() -> int:
        return (
            worker.stats.completed
            + worker.stats.stale_fenced
            + worker.stats.failed
            + worker.stats.rejected
            + worker.stats.timed_out
        )

    deadline = time.time() + timeout_s
    while time.time() < deadline and finished() < target_done:
        snapshot = registry.snapshot(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
        for item in snapshot:
            request = digest_to_request.get(item.input_digest)
            if request is None or request.request_id in published_ids:
                continue
            published_ids.add(request.request_id)
            freshness_ms.append((clock.monotonic_ns() - request.mono_ns) / 1_000_000)
            if request.request_id in enqueue_marks:
                publish_ms.append((time.monotonic_ns() - enqueue_marks[request.request_id]) / 1_000_000)
        time.sleep(0.005)
    snapshot = registry.snapshot(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
    for item in snapshot:
        request = digest_to_request.get(item.input_digest)
        if request is None or request.request_id in published_ids:
            continue
        published_ids.add(request.request_id)
        freshness_ms.append((clock.monotonic_ns() - request.mono_ns) / 1_000_000)
        if request.request_id in enqueue_marks:
            publish_ms.append((time.monotonic_ns() - enqueue_marks[request.request_id]) / 1_000_000)
    expired = 0
    for request in requests:
        if request.request_id in published_ids:
            continue
        age_ms = (clock.monotonic_ns() - request.mono_ns) / 1_000_000
        if age_ms > FRESHNESS_MS:
            expired += 1
    completed_delta = worker.stats.completed - started_stats[0]
    stale_delta = worker.stats.stale_fenced - started_stats[1]
    failed = (
        worker.stats.failed
        + worker.stats.rejected
        + worker.stats.timed_out
        - started_stats[2]
        - started_stats[3]
        - started_stats[4]
    )
    expected = expected_forecasts(config, requests[0]) if requests else 0
    published = len(published_ids)
    kronos_points: dict[int, set[str]] = {}
    for item in snapshot:
        if item.model_name.startswith("Kronos") and item.target_variable.value == "underlying_close":
            if item.predicted_point is not None:
                kronos_points.setdefault(item.horizon_seconds, set()).add(str(item.predicted_point))
    consistent = all(len(values) == 1 for values in kronos_points.values()) if kronos_points else True
    return {
        "accepted": accepted,
        "dropped": dropped,
        "published_requests": published,
        "expired_requests": expired,
        "completed_jobs": completed_delta,
        "stale_fenced_jobs": stale_delta,
        "failed_jobs": failed,
        "registry_forecasts": len(snapshot),
        "expected_forecasts_per_request": expected,
        "queue_wait_ms": summarize_ms(list(worker.stats.queue_wait_ms)),
        "inference_ms": summarize_ms(list(worker.stats.inference_ms)),
        "publish_latency_ms": summarize_ms(publish_ms),
        "freshness_age_ms": summarize_ms(freshness_ms),
        "within_2s": bool(freshness_ms)
        and max(freshness_ms) <= FRESHNESS_MS
        and expired == 0
        and stale_delta == 0
        and published == accepted,
        "underlying_inferences": worker.underlying_inferences,
        "underlying_reuses": worker.underlying_reuses,
        "underlying_output_consistent": consistent,
    }


def benchmark_pairing(base_config, pairing: dict) -> dict:
    if not wait_for_reserve():
        return {"pairing": pairing["name"], "status": "stopped_reserve_breached", "free_bytes": shutil.disk_usage(ROOT).free}
    if pairing["kronos_device"] is InferenceDevice.MPS or pairing["chronos_device"] is InferenceDevice.MPS:
        if not mps_usable():
            return {"pairing": pairing["name"], "status": "mps_unavailable"}
    config = base_config.model_copy(
        update={
            "enabled": False,
            "kronos_model": pairing["kronos_model"],
            "chronos_model": pairing["chronos_model"],
            "kronos_device": pairing["kronos_device"],
            "chronos_device": pairing["chronos_device"],
            "request_max_age_ms": FRESHNESS_MS,
        }
    )
    report: dict = {
        "pairing": pairing["name"],
        "kronos_model": pairing["kronos_model"],
        "chronos_model": pairing["chronos_model"],
        "kronos_device": pairing["kronos_device"].value,
        "chronos_device": pairing["chronos_device"].value,
        "request_max_age_ms": FRESHNESS_MS,
        "synthetic": True,
        "label": "synthetic operational publication benchmark; not predictive accuracy",
        "contexts": {},
    }
    load_started = time.perf_counter()
    kronos = KronosEngine(config, models_root=ROOT)
    chronos = ChronosEngine(config, models_root=ROOT)
    report["cold_load_ms"] = (time.perf_counter() - load_started) * 1000
    report["kronos_dtype"] = kronos.dtype
    report["chronos_dtype"] = chronos.dtype
    report["co_resident"] = True
    report["rss_after_load_mb"] = rss_mb()
    report["mps_after_load"] = mps_memory()
    try:
        for count in CONTEXTS:
            if not disk_ok():
                report["contexts"][str(count)] = {"status": "stopped_reserve_breached"}
                break
            base = synthetic_request(count=count)
            clock = AdvancingClock(base.cutoff_ns)
            tap = ForecastTap(
                max_items=config.queue_max_items,
                max_bytes=config.queue_max_bytes,
                max_request_bytes=config.max_request_bytes,
            )
            fence = ForecastHealthFence()
            registry = ForecastRegistry(health=fence, max_items=4096)
            worker = ForecastWorker(
                config=config,
                tap=tap,
                registry=registry,
                health=fence,
                kronos=kronos,
                chronos=chronos,
                clock=clock,
            )
            warmup = live_request(base, clock, index=0)
            fence.publish(health_for(warmup, clock))
            worker.start()
            assert tap.try_enqueue(warmup) is ForecastTapResult.ACCEPTED
            wait_until(
                lambda: worker.stats.completed + worker.stats.stale_fenced + worker.stats.failed >= 1,
                timeout_s=config.inference_timeout_ms / 1000,
            )
            single_samples = []
            for index in range(1, WARM_REPEATS + 1):
                request = live_request(base, clock, index=index)
                fence.publish(health_for(request, clock))
                single_samples.append(
                    run_jobs(
                        worker,
                        tap,
                        registry,
                        fence,
                        clock,
                        [request],
                        config,
                        timeout_s=max(30.0, config.inference_timeout_ms / 1000),
                    )
                )
            single = _merge_job_reports(single_samples)
            contracts = []
            asof_mono = clock.monotonic_ns()
            for index in range(CONTRACTS):
                request = live_request(
                    base,
                    clock,
                    index=100 + index,
                    contract_id=f"SIM-OPT-{index}",
                    mono_ns=asof_mono,
                )
                fence.publish(health_for(request, clock))
                contracts.append(request)
            multi = run_jobs(
                worker,
                tap,
                registry,
                fence,
                clock,
                contracts,
                config,
                timeout_s=max(60.0, (config.inference_timeout_ms / 1000) * CONTRACTS),
            )
            worker.close()
            publish_mean = single["publish_latency_ms"]["mean"]
            report["contexts"][str(count)] = {
                "status": "completed",
                "single_contract": single,
                "multi_contract": multi,
                "single_throughput_jobs_per_s": (
                    1000.0 / publish_mean if publish_mean else 0.0
                ),
                "rss_mb": rss_mb(),
                "mps": mps_memory(),
                "free_bytes": shutil.disk_usage(ROOT).free,
                "models_bytes": sum(p.stat().st_size for p in (ROOT / "models").rglob("*") if p.is_file()),
            }
    finally:
        del kronos
        del chronos
        unload()
    report["rss_after_unload_mb"] = rss_mb()
    report["free_bytes_after"] = shutil.disk_usage(ROOT).free
    return report


def _pairing_by_name(name: str) -> dict:
    for pairing in (*PAIRINGS, FALLBACK):
        if pairing["name"] == name:
            return pairing
    raise SystemExit(f"unknown pairing: {name}")


def main() -> None:
    if os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1":
        raise SystemExit("set OPTIONSBETA_FORECAST_WEIGHTS=1")
    if os.environ.get("HF_HUB_OFFLINE") != "1" or os.environ.get("TRANSFORMERS_OFFLINE") != "1":
        raise SystemExit("benchmark requires HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1")
    parser = argparse.ArgumentParser()
    parser.add_argument("--pairing")
    parser.add_argument("--out")
    args = parser.parse_args()
    base = load_config(ROOT / "config" / "system.yaml").forecasting
    if base.request_max_age_ms != FRESHNESS_MS:
        raise SystemExit("refusing to change the predeclared 2000 ms freshness budget")
    if args.pairing:
        report = benchmark_pairing(base, _pairing_by_name(args.pairing))
        report["isolated_peak_rss_mb"] = rss_mb()
        out = Path(args.out) if args.out else ROOT / "artifacts" / f"forecast_phase4_operational_{args.pairing}.json"
        out.parent.mkdir(exist_ok=True)
        out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({"wrote": str(out), "pairing": args.pairing, "rss_mb": report["isolated_peak_rss_mb"]}))
        return
    report = {
        "synthetic": True,
        "freshness_budget_ms": FRESHNESS_MS,
        "did_not_repeat_full_candidate_matrix": True,
        "free_bytes_start": shutil.disk_usage(ROOT).free,
        "pairings": [],
    }
    tmp_dir = ROOT / "artifacts" / "tmp_operational"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    for pairing in PAIRINGS:
        print(f"benchmark {pairing['name']}", flush=True)
        out = tmp_dir / f"{pairing['name']}.json"
        subprocess.run(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--pairing",
                pairing["name"],
                "--out",
                str(out),
            ],
            check=True,
            env=env,
        )
        report["pairings"].append(json.loads(out.read_text(encoding="utf-8")))
    feasible_quality = False
    for item in report["pairings"]:
        contexts = item.get("contexts") or {}
        ctx256 = contexts.get("256") or {}
        single = ctx256.get("single_contract") or {}
        if single.get("within_2s"):
            feasible_quality = True
    if not feasible_quality:
        print(f"benchmark fallback {FALLBACK['name']}", flush=True)
        out = tmp_dir / f"{FALLBACK['name']}.json"
        subprocess.run(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--pairing",
                FALLBACK["name"],
                "--out",
                str(out),
            ],
            check=True,
            env=env,
        )
        report["fallback"] = json.loads(out.read_text(encoding="utf-8"))
    report["free_bytes_end"] = shutil.disk_usage(ROOT).free
    out = ROOT / "artifacts" / "forecast_phase4_operational_benchmark.json"
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"wrote": str(out), "free_bytes_end": report["free_bytes_end"]}))


if __name__ == "__main__":
    main()
