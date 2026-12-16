"""Owner-published forecast health fence. Workers read a snapshot; they do not probe runtime."""

from __future__ import annotations

import threading
from dataclasses import dataclass

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.market_data.runtime import DualCoverage, MarketRuntime


@dataclass(frozen=True, slots=True)
class ForecastHealth:
    epoch: int
    generation: int
    stream_generation: int
    revision: int
    clock_ok: bool
    clock_domain: str
    run_id: str
    utc_ns: int
    mono_ns: int
    shutdown: bool = False

    def continuity(self) -> tuple[object, ...]:
        return (
            self.epoch,
            self.generation,
            self.stream_generation,
            self.revision,
            self.clock_ok,
            self.clock_domain,
            self.run_id,
            self.shutdown,
        )


class ForecastHealthFence:
    """Shared authority for owner health and registry invalidation."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._health: ForecastHealth | None = None
        self._registries: list[object] = []

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    def bind_registry(self, registry: object) -> None:
        with self._lock:
            if registry not in self._registries:
                self._registries.append(registry)
            setattr(registry, "_fence", self)
            setattr(registry, "_lock", self._lock)
            if self._health is not None:
                registry.invalidate_from_health_locked(self._health)

    def publish(self, health: ForecastHealth) -> None:
        if health.epoch < 0:
            raise ValueError("health epoch must be non-negative")
        with self._lock:
            current = self._health
            if current is not None and health.epoch < current.epoch:
                raise ValueError("health epoch must be monotonic")
            if current is not None and health.epoch == current.epoch:
                if health.continuity() != current.continuity():
                    raise ForecastRejected("conflicting same-epoch health state")
            self._health = health
            for registry in self._registries:
                registry.invalidate_from_health_locked(health)

    def snapshot(self) -> ForecastHealth | None:
        with self._lock:
            return self._health

    def snapshot_locked(self) -> ForecastHealth | None:
        return self._health


def health_from_runtime(
    runtime: MarketRuntime,
    coverage: DualCoverage,
    *,
    epoch: int,
    run_id: str,
    clock_domain: str,
) -> ForecastHealth:
    """Owner-loop health sample. Workers must not read mutable runtime state."""
    return ForecastHealth(
        epoch=epoch,
        generation=runtime.state.generation,
        stream_generation=runtime.stream.generation,
        revision=runtime.poller.revision,
        clock_ok=coverage.clock_ok,
        clock_domain=clock_domain,
        run_id=run_id,
        utc_ns=coverage.cutoff_ns,
        mono_ns=coverage.mono_ns,
        shutdown=runtime._halt.is_set(),
    )
