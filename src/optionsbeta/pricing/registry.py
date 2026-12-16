"""Authoritative pricing publication sharing the owner health fence."""

from __future__ import annotations

import threading
from collections.abc import Callable

from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.types import PricingBatch


class PricingRegistry:
    def __init__(
        self,
        *,
        max_items: int = 32,
        health: ForecastHealthFence | None = None,
        request_max_age_ms: int = 2000,
    ) -> None:
        if max_items < 1:
            raise ValueError("pricing registry max_items must be positive")
        self._lock: threading.RLock | threading.Lock = threading.RLock()
        self._fence = health
        self._items: dict[str, PricingBatch] = {}
        self._max_items = max_items
        self._request_max_age_ms = request_max_age_ms
        self._epoch = 0
        self._generation = 0
        self._stream_generation = 0
        self._revision = 0
        self._clock_ok = True
        self._clock_domain = ""
        self._run_id = ""
        self._shutdown = False
        self._commit_hook: Callable[[], None] | None = None
        if health is not None:
            health.bind_registry(self)

    def invalidate_from_health_locked(self, health: ForecastHealth) -> None:
        changed = (
            health.epoch != self._epoch
            or health.generation != self._generation
            or health.stream_generation != self._stream_generation
            or health.revision != self._revision
            or health.clock_domain != self._clock_domain
            or health.run_id != self._run_id
            or not health.clock_ok
            or health.shutdown
        )
        if changed:
            self._items.clear()
        self._epoch = health.epoch
        self._generation = health.generation
        self._stream_generation = health.stream_generation
        self._revision = health.revision
        self._clock_ok = health.clock_ok and not health.shutdown
        self._clock_domain = health.clock_domain
        self._run_id = health.run_id
        self._shutdown = health.shutdown

    def _current_health_locked(self) -> ForecastHealth | None:
        if self._fence is not None:
            return self._fence.snapshot_locked()
        if not self._run_id:
            return None
        return ForecastHealth(
            epoch=self._epoch,
            generation=self._generation,
            stream_generation=self._stream_generation,
            revision=self._revision,
            clock_ok=self._clock_ok,
            clock_domain=self._clock_domain,
            run_id=self._run_id,
            utc_ns=0,
            mono_ns=0,
            shutdown=self._shutdown,
        )

    def _readable_locked(self) -> bool:
        current = self._current_health_locked()
        if current is None or current.shutdown or not current.clock_ok:
            return False
        return (
            current.epoch == self._epoch
            and current.generation == self._generation
            and current.stream_generation == self._stream_generation
            and current.revision == self._revision
            and current.clock_domain == self._clock_domain
            and current.run_id == self._run_id
            and self._clock_ok
            and not self._shutdown
        )

    def _fresh(self, batch: PricingBatch, *, now_ns: int, now_mono_ns: int, request_mono_ns: int) -> None:
        age_ns = now_mono_ns - request_mono_ns
        if age_ns < 0 or age_ns > self._request_max_age_ms * 1_000_000:
            raise PricingRejected("forecast batch is stale")
        if batch.publication_mono_ns is not None:
            if now_mono_ns - batch.publication_mono_ns > self._request_max_age_ms * 1_000_000:
                raise PricingRejected("pricing batch is stale")
            if now_mono_ns - batch.request_mono_ns > self._request_max_age_ms * 1_000_000:
                raise PricingRejected("pricing batch is stale")
        if now_ns >= batch.observed.cutoff_ns + self._request_max_age_ms * 1_000_000:
            # UTC cutoff age is diagnostic; monotonic request age is the gate.
            pass

    def publish(
        self,
        batch: PricingBatch,
        *,
        health: ForecastHealth,
        now_ns: int,
        now_mono_ns: int,
        request_mono_ns: int,
    ) -> PricingBatch:
        with self._lock:
            current = self._current_health_locked()
            if current is None:
                raise PricingRejected("owner health fence unpublished")
            if health.epoch != current.epoch or health.continuity() != current.continuity():
                raise PricingRejected("stale generation fences pricing publication")
            if not self._readable_locked():
                raise PricingRejected("pricing registry is not readable")
            if (
                batch.health_epoch != current.epoch
                or batch.run_id != current.run_id
                or batch.clock_domain != current.clock_domain
                or batch.generation != current.generation
                or batch.stream_generation != current.stream_generation
                or batch.revision != current.revision
            ):
                raise PricingRejected("pricing batch health mismatch")
            if batch.request_mono_ns != request_mono_ns:
                raise PricingRejected("pricing batch request clock mismatch")
            self._fresh(batch, now_ns=now_ns, now_mono_ns=now_mono_ns, request_mono_ns=request_mono_ns)
            if self._commit_hook is not None:
                self._commit_hook()
                current = self._current_health_locked()
                if current is None or not self._readable_locked():
                    raise PricingRejected("health changed before pricing commit")
                if (
                    batch.health_epoch != current.epoch
                    or batch.run_id != current.run_id
                    or batch.clock_domain != current.clock_domain
                    or batch.generation != current.generation
                    or batch.stream_generation != current.stream_generation
                    or batch.revision != current.revision
                ):
                    raise PricingRejected("health changed before pricing commit")
                self._fresh(batch, now_ns=now_ns, now_mono_ns=now_mono_ns, request_mono_ns=request_mono_ns)
            stamped = batch.model_copy(
                update={
                    "publication_timestamp_ns": now_ns,
                    "publication_mono_ns": now_mono_ns,
                }
            )
            if stamped.batch_id not in self._items and len(self._items) >= self._max_items:
                oldest = next(iter(self._items))
                del self._items[oldest]
            self._items[stamped.batch_id] = stamped
            return stamped

    def get(self, batch_id: str, *, now_ns: int, now_mono_ns: int, request_mono_ns: int) -> PricingBatch | None:
        with self._lock:
            if not self._readable_locked():
                return None
            item = self._items.get(batch_id)
            if item is None:
                return None
            try:
                self._fresh(item, now_ns=now_ns, now_mono_ns=now_mono_ns, request_mono_ns=request_mono_ns)
            except PricingRejected:
                return None
            return item

    def snapshot(self, *, now_ns: int, now_mono_ns: int) -> tuple[PricingBatch, ...]:
        with self._lock:
            if not self._readable_locked():
                return ()
            live = []
            for item in self._items.values():
                if item.publication_mono_ns is None:
                    continue
                if now_mono_ns - item.publication_mono_ns > self._request_max_age_ms * 1_000_000:
                    continue
                if now_mono_ns - item.request_mono_ns > self._request_max_age_ms * 1_000_000:
                    continue
                live.append(item)
            return tuple(live)
