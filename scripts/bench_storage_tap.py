#!/usr/bin/env python3
"""Measure owner-loop latency: baseline vs storage-enabled integrated path.

Synthetic-only. Does not touch Webull, R2, or real market data.
Reports isolated enqueue and a lightweight integrated publish path.
"""

from __future__ import annotations

import statistics
import time
from pathlib import Path

from optionsbeta.storage.analytics_tap import AnalyticsTap, TapResult
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.publish_worker import seal_and_publish_partitioned


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def measure(n: int = 500) -> dict[str, float]:
    root = Path("data/bench-synth")
    root.mkdir(parents=True, exist_ok=True)
    fence = make_fence(root / "catalog.json")
    budgets = StorageBudgets(free_space_reserve_bytes=1)
    publisher = LocalParquetPublisher(root / "parquet", fence=fence, budgets=budgets)

    baseline: list[float] = []
    for i in range(n):
        record = make_trusted_underlying(fence, sequence=i, available_ns=10_000 + i)
        t0 = time.perf_counter_ns()
        _ = record.available_ns
        baseline.append((time.perf_counter_ns() - t0) / 1e6)

    batches: list[int] = []
    integrated: list[float] = []
    pending_starts_ns: list[int] = []

    def on_batch(batch) -> None:
        sealed = seal_and_publish_partitioned(batch, fence=fence, publisher=publisher)
        done_ns = time.perf_counter_ns()
        for _ in sealed:
            if not pending_starts_ns:
                break
            start_ns = pending_starts_ns.pop(0)
            integrated.append((done_ns - start_ns) / 1e6)
        batches.append(len(sealed))

    tap = AnalyticsTap(fence=fence, budgets=budgets, on_batch=on_batch)
    tap.start_worker()
    enqueue_only: list[float] = []
    accepted = 0
    for i in range(n):
        record = make_trusted_underlying(fence, sequence=i, available_ns=20_000 + i)
        t0 = time.perf_counter_ns()
        result = tap.try_enqueue(record)
        enqueue_only.append((time.perf_counter_ns() - t0) / 1e6)
        if result is TapResult.ACCEPTED:
            accepted += 1
            pending_starts_ns.append(t0)
    # Integrated: wait for worker drain (bounded).
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and tap.stats.accepted > sum(batches):
        time.sleep(0.01)
    tap.close(wait=True)
    return {
        "n": float(n),
        "accepted": float(accepted),
        "published_rows": float(sum(batches)),
        "baseline_p50_ms": _percentile(baseline, 50),
        "baseline_p95_ms": _percentile(baseline, 95),
        "baseline_p99_ms": _percentile(baseline, 99),
        "enqueue_p50_ms": _percentile(enqueue_only, 50),
        "enqueue_p95_ms": _percentile(enqueue_only, 95),
        "enqueue_p99_ms": _percentile(enqueue_only, 99),
        "enqueue_mean_ms": statistics.fmean(enqueue_only) if enqueue_only else 0.0,
        "integrated_publish_p50_ms": _percentile(integrated, 50),
        "integrated_publish_p95_ms": _percentile(integrated, 95),
        "integrated_publish_p99_ms": _percentile(integrated, 99),
        "integrated_publish_mean_ms": statistics.fmean(integrated) if integrated else 0.0,
    }


def main() -> None:
    stats = measure()
    for key, value in stats.items():
        print(f"{key}={value}")


if __name__ == "__main__":
    main()
