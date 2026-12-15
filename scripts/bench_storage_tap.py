#!/usr/bin/env python3
"""Measure owner-loop enqueue latency with and without storage tap enabled.

Synthetic-only. Does not touch Webull, R2, or real market data.
"""

from __future__ import annotations

import statistics
import time
from pathlib import Path

from optionsbeta.storage.analytics_tap import AnalyticsTap, TapResult
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.rights import RightsFence


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def measure(n: int = 2000) -> dict[str, float]:
    fence = RightsFence()
    budgets = StorageBudgets(free_space_reserve_bytes=1)
    baseline: list[float] = []
    for i in range(n):
        record = make_trusted_underlying(fence, sequence=i, available_ns=10_000 + i)
        t0 = time.perf_counter_ns()
        _ = record.available_ns  # stand-in owner-loop work without storage
        baseline.append((time.perf_counter_ns() - t0) / 1e6)

    tap = AnalyticsTap(fence=fence, budgets=budgets, on_batch=lambda _batch: None)
    enabled: list[float] = []
    accepted = 0
    for i in range(n):
        record = make_trusted_underlying(fence, sequence=i, available_ns=20_000 + i)
        t0 = time.perf_counter_ns()
        result = tap.try_enqueue(record)
        enabled.append((time.perf_counter_ns() - t0) / 1e6)
        if result is TapResult.ACCEPTED:
            accepted += 1
    tap.close()
    return {
        "n": float(n),
        "accepted": float(accepted),
        "baseline_p50_ms": _percentile(baseline, 50),
        "baseline_p95_ms": _percentile(baseline, 95),
        "baseline_p99_ms": _percentile(baseline, 99),
        "tap_p50_ms": _percentile(enabled, 50),
        "tap_p95_ms": _percentile(enabled, 95),
        "tap_p99_ms": _percentile(enabled, 99),
        "tap_mean_ms": statistics.fmean(enabled),
    }


def main() -> None:
    Path("data").mkdir(exist_ok=True)
    stats = measure()
    for key, value in stats.items():
        print(f"{key}={value}")


if __name__ == "__main__":
    main()
