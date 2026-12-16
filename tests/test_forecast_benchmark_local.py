"""Warm/cold CPU and MPS measurements. Local weights required."""

from __future__ import annotations

import json
import os
import resource
import shutil
import time
from pathlib import Path

import pytest
from forecast_support import synthetic_request

from optionsbeta.config import InferenceDevice, load_config
from optionsbeta.intelligence.chronos_engine import ChronosEngine
from optionsbeta.intelligence.device import mps_usable
from optionsbeta.intelligence.forecast_worker import summarize_ms
from optionsbeta.intelligence.horizons import build_horizon_grid
from optionsbeta.intelligence.kronos_engine import KronosEngine

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download",
)


def _rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return usage / (1024 * 1024) if usage > 10_000_000 else usage / 1024


def _measure(engine_factory, request, grid, repeats: int = 5) -> dict:
    cold_started = time.perf_counter()
    engine = engine_factory()
    first = engine.forecast(
        request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
    )
    cold_ms = (time.perf_counter() - cold_started) * 1000
    warm = []
    for _ in range(repeats):
        started = time.perf_counter()
        engine.forecast(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
        warm.append((time.perf_counter() - started) * 1000)
    return {
        "cold_ms": cold_ms,
        "warm": summarize_ms(warm),
        "device": engine.device,
        "first_point": str(first.predicted_point),
        "rss_mb": _rss_mb(),
    }


def test_cpu_and_mps_benchmarks() -> None:
    base = load_config(ROOT / "config" / "system.yaml").forecasting
    request = synthetic_request()
    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=60,
        interval_seconds=60,
        expiration_ns=request.option_expiration_ns,
    )
    disk = shutil.disk_usage(ROOT)
    report = {
        "synthetic": True,
        "label": "synthetic engineering benchmark; not predictive accuracy",
        "disk_free_bytes": disk.free,
        "models_bytes": sum(p.stat().st_size for p in (ROOT / "models").rglob("*") if p.is_file()),
        "sample_count": base.sample_count,
        "context_bars": len(request.candles),
        "cpu": {},
        "mps": {},
    }
    cpu = base.model_copy(update={"inference_device": InferenceDevice.CPU})
    report["cpu"]["kronos"] = _measure(lambda: KronosEngine(cpu, models_root=ROOT), request, grid)
    report["cpu"]["chronos_iv"] = _measure(
        lambda: _ChronosTarget(ChronosEngine(cpu, models_root=ROOT), "iv"),
        request,
        grid,
    )
    report["cpu"]["chronos_premium"] = _measure(
        lambda: _ChronosTarget(ChronosEngine(cpu, models_root=ROOT), "premium"),
        request,
        grid,
    )
    if mps_usable():
        mps = base.model_copy(update={"inference_device": InferenceDevice.MPS})
        report["mps"]["kronos"] = _measure(lambda: KronosEngine(mps, models_root=ROOT), request, grid)
        report["mps"]["chronos_iv"] = _measure(
            lambda: _ChronosTarget(ChronosEngine(mps, models_root=ROOT), "iv"),
            request,
            grid,
        )
        report["mps"]["chronos_premium"] = _measure(
            lambda: _ChronosTarget(ChronosEngine(mps, models_root=ROOT), "premium"),
            request,
            grid,
        )
    else:
        report["mps"]["unavailable"] = True
    out = ROOT / "artifacts" / "forecast_phase4_benchmark.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report))
    assert report["cpu"]["kronos"]["warm"]["n"] == 5


class _ChronosTarget:
    def __init__(self, engine: ChronosEngine, kind: str) -> None:
        self._engine = engine
        self._kind = kind
        self.device = engine.device

    def forecast(self, request, grid, *, generated_ns: int, generated_mono_ns: int):
        if self._kind == "iv":
            return self._engine.forecast_iv(
                request, grid, generated_ns=generated_ns, generated_mono_ns=generated_mono_ns
            )
        return self._engine.forecast_premium(
            request, grid, generated_ns=generated_ns, generated_mono_ns=generated_mono_ns
        )
