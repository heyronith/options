#!/usr/bin/env python3
"""Sequential synthetic candidate benchmark. Never downloads and never enables live trading."""

from __future__ import annotations

import gc
import json
import os
import resource
import shutil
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
from optionsbeta.intelligence.forecast_worker import ForecastWorker, summarize_ms  # noqa: E402
from optionsbeta.intelligence.horizons import build_horizon_grid  # noqa: E402
from optionsbeta.intelligence.kronos_engine import KronosEngine  # noqa: E402
from optionsbeta.intelligence.weights import FREE_SPACE_RESERVE_BYTES  # noqa: E402

KRONOS = ("Kronos-mini", "Kronos-small", "Kronos-base")
CHRONOS = ("chronos-2", "chronos-3-small", "chronos-3-base", "chronos-3-large")
CONTEXTS = (32, 256)
# 512 M1 bars cannot fit in one 09:30-16:00 regular session, so 512 is recorded unavailable.
WARM_TARGET = 20
SLOW_WARM_S = 8.0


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


def unload() -> None:
    gc.collect()
    try:
        import torch
    except ImportError:
        return
    if hasattr(torch, "mps") and torch.backends.mps.is_available():
        torch.mps.empty_cache()
    gc.collect()


def disk_ok() -> bool:
    return shutil.disk_usage(ROOT).free >= FREE_SPACE_RESERVE_BYTES


def wait_for_reserve(timeout_s: float = 180.0) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if disk_ok():
            return True
        time.sleep(2)
    return disk_ok()


def request_for(context: int):
    count = context
    request = synthetic_request(count=count)
    return request


def measure_kronos(config, request, device_name: str) -> dict:
    cfg = config.model_copy(
        update={
            "kronos_model": config.kronos_model,
            "inference_device": InferenceDevice.CPU if device_name == "cpu" else InferenceDevice.MPS,
            "context_bars": max(config.context_bars, len(request.candles)),
        }
    )
    grids = [
        build_horizon_grid(
            cutoff_ns=request.cutoff_ns,
            candles=request.candles,
            horizon_seconds=horizon,
            interval_seconds=cfg.candle_interval_seconds,
            expiration_ns=request.option_expiration_ns,
        )
        for horizon in cfg.horizons_seconds
    ]
    cold_started = time.perf_counter()
    engine = KronosEngine(cfg, models_root=ROOT)
    first = engine.forecast(
        request, grids[0], generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
    )
    cold_ms = (time.perf_counter() - cold_started) * 1000
    warm = []
    repeats = WARM_TARGET
    for _ in range(repeats):
        started = time.perf_counter()
        engine.forecast(
            request, grids[0], generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
        elapsed = time.perf_counter() - started
        warm.append(elapsed * 1000)
        if elapsed > SLOW_WARM_S and len(warm) >= 5:
            break
    job_started = time.perf_counter()
    job_count = 0
    for grid in grids:
        item = engine.forecast(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
        if item.predicted_point is None or item.predicted_point < 0:
            raise RuntimeError("non-finite or negative Kronos output")
        job_count += 1
    job_ms = (time.perf_counter() - job_started) * 1000
    result = {
        "available": True,
        "device": engine.device,
        "cold_ms": cold_ms,
        "warm": summarize_ms(warm),
        "p99_note": None if len(warm) >= 20 else "actual n recorded; p99 is limited by n",
        "job_ms": job_ms,
        "job_forecasts": job_count,
        "throughput_forecasts_per_s": (job_count / (job_ms / 1000)) if job_ms else 0.0,
        "rss_mb": rss_mb(),
        "mps": mps_memory(),
        "first_point": str(first.predicted_point),
        "model_revision": first.model_revision,
        "dtype_device": engine.device,
    }
    del engine
    unload()
    return result


def measure_chronos(config, request, kind: str, device_name: str) -> dict:
    cfg = config.model_copy(
        update={
            "inference_device": InferenceDevice.CPU if device_name == "cpu" else InferenceDevice.MPS,
            "context_bars": max(config.context_bars, len(request.candles)),
        }
    )
    grids = [
        build_horizon_grid(
            cutoff_ns=request.cutoff_ns,
            candles=request.candles,
            horizon_seconds=horizon,
            interval_seconds=cfg.candle_interval_seconds,
            expiration_ns=request.option_expiration_ns,
        )
        for horizon in cfg.horizons_seconds
    ]
    cold_started = time.perf_counter()
    engine = ChronosEngine(cfg, models_root=ROOT)
    first = (
        engine.forecast_iv(request, grids[0], generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns)
        if kind == "iv"
        else engine.forecast_premium(
            request, grids[0], generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
    )
    cold_ms = (time.perf_counter() - cold_started) * 1000
    warm = []
    for _ in range(WARM_TARGET):
        started = time.perf_counter()
        if kind == "iv":
            engine.forecast_iv(
                request, grids[0], generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
            )
        else:
            engine.forecast_premium(
                request, grids[0], generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
            )
        elapsed = time.perf_counter() - started
        warm.append(elapsed * 1000)
        if elapsed > SLOW_WARM_S and len(warm) >= 5:
            break
    job_started = time.perf_counter()
    job_count = 0
    for grid in grids:
        iv = engine.forecast_iv(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
        px = engine.forecast_premium(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
        if iv.target_timestamp_ns != grid.target_timestamp_ns or px.target_timestamp_ns != grid.target_timestamp_ns:
            raise RuntimeError("Chronos timestamp mismatch")
        job_count += 2
    job_ms = (time.perf_counter() - job_started) * 1000
    result = {
        "available": True,
        "device": engine.device,
        "kind": kind,
        "cold_ms": cold_ms,
        "warm": summarize_ms(warm),
        "p99_note": None if len(warm) >= 20 else "actual n recorded; p99 is limited by n",
        "job_ms": job_ms,
        "job_forecasts": job_count,
        "throughput_forecasts_per_s": (job_count / (job_ms / 1000)) if job_ms else 0.0,
        "rss_mb": rss_mb(),
        "mps": mps_memory(),
        "first_point": str(first.predicted_point),
        "model_revision": first.model_revision,
    }
    del engine
    unload()
    return result


def measure_full_refresh(config, request, device_name: str, kronos_name: str, chronos_name: str) -> dict:
    cfg = config.model_copy(
        update={
            "kronos_model": kronos_name,
            "chronos_model": chronos_name,
            "inference_device": InferenceDevice.CPU if device_name == "cpu" else InferenceDevice.MPS,
            "allow_amount_proxy": True,
            "context_bars": max(config.context_bars, len(request.candles)),
        }
    )
    started = time.perf_counter()
    kronos = KronosEngine(cfg, models_root=ROOT)
    chronos = ChronosEngine(cfg, models_root=ROOT)
    from optionsbeta.core.clock import SystemClock
    from optionsbeta.intelligence.forecast_registry import ForecastRegistry
    from optionsbeta.intelligence.forecast_tap import ForecastTap
    from optionsbeta.intelligence.health import ForecastHealthFence

    tap = ForecastTap(max_items=4, max_bytes=8_388_608, max_request_bytes=1_048_576)
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    worker = ForecastWorker(
        config=cfg,
        tap=tap,
        registry=registry,
        health=fence,
        kronos=kronos,
        chronos=chronos,
        clock=SystemClock(),
    )
    outputs = worker.process_request(request)
    worker.close(wait=True)
    elapsed_ms = (time.perf_counter() - started) * 1000
    result = {
        "available": True,
        "device": device_name,
        "kronos_model": kronos_name,
        "chronos_model": chronos_name,
        "forecast_count": len(outputs),
        "elapsed_ms": elapsed_ms,
        "throughput_forecasts_per_s": (len(outputs) / (elapsed_ms / 1000)) if elapsed_ms else 0.0,
        "rss_mb": rss_mb(),
        "mps": mps_memory(),
        "models": sorted({item.model_name for item in outputs}),
        "horizons": sorted({item.horizon_seconds for item in outputs}),
    }
    del worker, kronos, chronos, outputs
    unload()
    return result


def sampling_sweep(config, request, device_name: str, model_name: str) -> dict:
    # Staged sweep: default, then one axis at a time. Not a full factorial.
    stages = [
        {"kronos_temperature": 1.0, "kronos_top_p": 0.9, "sample_count": 8},
        {"kronos_temperature": 0.6, "kronos_top_p": 0.9, "sample_count": 8},
        {"kronos_temperature": 0.8, "kronos_top_p": 0.9, "sample_count": 8},
        {"kronos_temperature": 1.0, "kronos_top_p": 0.8, "sample_count": 8},
        {"kronos_temperature": 1.0, "kronos_top_p": 1.0, "sample_count": 8},
        {"kronos_temperature": 1.0, "kronos_top_p": 0.9, "sample_count": 1},
        {"kronos_temperature": 1.0, "kronos_top_p": 0.9, "sample_count": 4},
        {"kronos_temperature": 1.0, "kronos_top_p": 0.9, "sample_count": 16},
    ]
    rows = []
    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=60,
        interval_seconds=60,
        expiration_ns=request.option_expiration_ns,
    )
    for stage in stages:
        cfg = config.model_copy(
            update={
                "kronos_model": model_name,
                "inference_device": InferenceDevice.CPU if device_name == "cpu" else InferenceDevice.MPS,
                "context_bars": max(config.context_bars, len(request.candles)),
                **stage,
            }
        )
        try:
            engine = KronosEngine(cfg, models_root=ROOT)
            started = time.perf_counter()
            forecast = engine.forecast(
                request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
            )
            rows.append(
                {
                    **stage,
                    "available": True,
                    "latency_ms": (time.perf_counter() - started) * 1000,
                    "rss_mb": rss_mb(),
                    "mps": mps_memory(),
                    "point": str(forecast.predicted_point),
                    "seed": cfg.seed,
                }
            )
            del engine, forecast
        except Exception as exc:
            rows.append({**stage, "available": False, "error": f"{type(exc).__name__}: {exc}"})
        unload()
    return {"model": model_name, "device": device_name, "staged": True, "rows": rows}


def main() -> None:
    if os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1":
        raise SystemExit("refusing benchmark unless OPTIONSBETA_FORECAST_WEIGHTS=1")
    os.environ.setdefault("HF_HUB_OFFLINE", "1")
    os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")
    base = load_config(ROOT / "config" / "system.yaml").forecasting
    report = {
        "synthetic": True,
        "label": "synthetic engineering benchmark; not predictive accuracy",
        "defaults_unchanged": {
            "enabled": base.enabled,
            "kronos_model": base.kronos_model,
            "chronos_model": base.chronos_model,
        },
        "disk_free_bytes_start": shutil.disk_usage(ROOT).free,
        "models_bytes": sum(p.stat().st_size for p in (ROOT / "models").rglob("*") if p.is_file()),
        "reserve_bytes": FREE_SPACE_RESERVE_BYTES,
        "mps_usable": mps_usable(),
        "seed": base.seed,
        "sample_count_default": base.sample_count,
        "candidates": {},
        "full_refresh": {},
        "sampling": {},
        "blockers": [],
        "lookback_512": {
            "available": False,
            "error": "512 M1 bars exceed one regular session; 256 is the longest representative lookback used",
        },
    }
    devices = ["cpu"] + (["mps"] if mps_usable() else [])
    for context in CONTEXTS:
        request = request_for(context)
        for device_name in devices:
            for name in KRONOS:
                if context == 512 and name == "Kronos-mini":
                    pass
                key = f"{name}:{device_name}:ctx{context}"
                if not wait_for_reserve():
                    report["candidates"][key] = {
                        "available": False,
                        "error": "free-space reserve would be breached",
                    }
                    report["blockers"].append(key)
                    continue
                cfg = base.model_copy(update={"kronos_model": name})
                try:
                    report["candidates"][key] = measure_kronos(cfg, request, device_name)
                except Exception as exc:
                    report["candidates"][key] = {
                        "available": False,
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                    unload()
                write_progress(report)
            for name in CHRONOS:
                key = f"{name}:{device_name}:ctx{context}:iv_premium_job"
                if not wait_for_reserve():
                    report["candidates"][key] = {
                        "available": False,
                        "error": "free-space reserve would be breached",
                    }
                    report["blockers"].append(key)
                    continue
                cfg = base.model_copy(update={"chronos_model": name})
                try:
                    report["candidates"][key] = measure_chronos(cfg, request, "iv", device_name)
                    # premium warm path is included in the five-horizon job above via measure_chronos job
                except Exception as exc:
                    report["candidates"][key] = {
                        "available": False,
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                    unload()
                write_progress(report)
    request32 = request_for(32)
    for device_name in devices:
        for kronos_name, chronos_name in (
            ("Kronos-mini", "chronos-2"),
            ("Kronos-base", "chronos-3-large"),
            ("Kronos-small", "chronos-3-base"),
        ):
            key = f"{kronos_name}+{chronos_name}:{device_name}:full_refresh"
            if not wait_for_reserve():
                report["full_refresh"][key] = {
                    "available": False,
                    "error": "free-space reserve would be breached",
                }
                report["blockers"].append(key)
                continue
            try:
                report["full_refresh"][key] = measure_full_refresh(
                    base, request32, device_name, kronos_name, chronos_name
                )
            except Exception as exc:
                report["full_refresh"][key] = {
                    "available": False,
                    "error": f"{type(exc).__name__}: {exc}",
                }
                unload()
        for name in KRONOS:
            key = f"{name}:{device_name}:sampling"
            if not wait_for_reserve():
                report["sampling"][key] = {
                    "available": False,
                    "error": "free-space reserve would be breached",
                }
                report["blockers"].append(key)
                continue
            report["sampling"][key] = sampling_sweep(base, request32, device_name, name)
    report["disk_free_bytes_end"] = shutil.disk_usage(ROOT).free
    out = ROOT / "artifacts" / "forecast_phase4_candidate_benchmark.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


def write_progress(report: dict) -> None:
    out = ROOT / "artifacts" / "forecast_phase4_candidate_benchmark.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"wrote": str(out.relative_to(ROOT)), "blockers": report["blockers"]}, indent=2))


if __name__ == "__main__":
    main()
