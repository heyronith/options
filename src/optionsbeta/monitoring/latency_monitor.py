"""Bounded fixture latency samples. Unmeasured values stay unset."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LatencySample:
    stage: str
    start_ns: int
    end_ns: int

    @property
    def elapsed_ns(self) -> int:
        return max(0, self.end_ns - self.start_ns)


class LatencyMonitor:
    def __init__(self, *, max_samples: int = 256) -> None:
        self._samples: deque[LatencySample] = deque(maxlen=max_samples)

    def record(self, stage: str, *, start_ns: int, end_ns: int) -> LatencySample:
        sample = LatencySample(stage=stage, start_ns=start_ns, end_ns=end_ns)
        self._samples.append(sample)
        return sample

    def snapshot(self) -> dict[str, object]:
        # Copy before iterating — dashboard STARTING races update_phase vs HTTP reads.
        samples = tuple(self._samples)
        by_stage: dict[str, list[int]] = {}
        for sample in samples:
            by_stage.setdefault(sample.stage, []).append(sample.elapsed_ns)
        stages: dict[str, object] = {}
        for stage, values in by_stage.items():
            ordered = sorted(values)
            stages[stage] = {
                "count": len(ordered),
                "p50_ns": _percentile(ordered, 50),
                "p95_ns": _percentile(ordered, 95),
                "max_ns": ordered[-1],
            }
        return {
            "measured": bool(samples),
            "sample_count": len(samples),
            "stages": stages,
        }


def _percentile(ordered: list[int], pct: int) -> int | None:
    if not ordered:
        return None
    index = min(len(ordered) - 1, max(0, (pct * len(ordered) + 99) // 100 - 1))
    return ordered[index]
