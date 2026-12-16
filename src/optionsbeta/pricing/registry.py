"""Authoritative pricing publication sharing the owner health fence."""

from __future__ import annotations

import threading
from collections.abc import Callable

from optionsbeta.core.clock import Clock, SystemClock
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.publication import require_publication_forecast_identity
from optionsbeta.pricing.types import PricingBatch
from optionsbeta.intelligence.forecast_types import Forecast

ForecastRevalidator = Callable[[int, int], tuple[Forecast, ...]]


class PricingRegistry:
    def __init__(
        self,
        *,
        max_items: int = 32,
        health: ForecastHealthFence | None = None,
        request_max_age_ms: int = 2000,
        clock: Clock | None = None,
    ) -> None:
        if max_items < 1:
            raise ValueError("pricing registry max_items must be positive")
        self._lock: threading.RLock | threading.Lock = threading.RLock()
        self._fence = health
        self._items: dict[str, PricingBatch] = {}
        self._diagnostics: dict[str, PricingBatch] = {}
        self._max_items = max_items
        self._request_max_age_ms = request_max_age_ms
        self._clock = clock or SystemClock()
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
            self._diagnostics.clear()
        self._epoch = health.epoch
        self._generation = health.generation
        self._stream_generation = health.stream_generation
        self._revision = health.revision
        self._clock_ok = health.clock_ok and not health.shutdown
        self._clock_domain = health.clock_domain
        self._run_id = health.run_id
        self._shutdown = health.shutdown

    def invalidate(self) -> None:
        with self._lock:
            self._items.clear()
            self._diagnostics.clear()

    def _sample_clock(self) -> tuple[int, int]:
        return self._clock.utc_now_ns(), self._clock.monotonic_ns()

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

    def _fresh(
        self,
        batch: PricingBatch,
        *,
        now_ns: int,
        now_mono_ns: int,
        request_mono_ns: int,
        forecasts: tuple[Forecast, ...] | None = None,
    ) -> None:
        age_ns = now_mono_ns - request_mono_ns
        if age_ns < 0 or age_ns > self._request_max_age_ms * 1_000_000:
            raise PricingRejected("forecast batch is stale")
        if now_ns >= batch.decision_end_ns:
            raise PricingRejected("no price at or after decision_end")
        if now_ns >= batch.contractual_expiration_ns:
            raise PricingRejected("contract is expired")
        if now_ns >= batch.earliest_forecast_valid_until_ns or now_mono_ns >= batch.earliest_forecast_valid_until_mono_ns:
            raise PricingRejected("expired forecast")
        if forecasts is not None:
            actual_ids = tuple(item.forecast_id for item in forecasts)
            if actual_ids != batch.forecast_ids:
                raise PricingRejected("forecast batch changed before pricing publication")
            for item in forecasts:
                if now_ns >= item.valid_until_ns or now_mono_ns >= item.valid_until_mono_ns:
                    raise PricingRejected("expired forecast")
        if batch.publication_mono_ns is not None:
            pub_age = now_mono_ns - batch.publication_mono_ns
            if pub_age < 0:
                raise PricingRejected("pricing publication clock is in the future")
            if pub_age > self._request_max_age_ms * 1_000_000:
                raise PricingRejected("pricing batch is stale")
            if now_mono_ns - batch.request_mono_ns > self._request_max_age_ms * 1_000_000:
                raise PricingRejected("pricing batch is stale")
            if batch.publication_timestamp_ns is not None and now_ns < batch.publication_timestamp_ns:
                raise PricingRejected("pricing publication clock is in the future")

    def _recheck_commit(
        self,
        batch: PricingBatch,
        health: ForecastHealth,
        current: ForecastHealth,
        *,
        now_ns: int,
        now_mono_ns: int,
        request_mono_ns: int,
        revalidate: ForecastRevalidator | None,
    ) -> tuple[Forecast, ...] | None:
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
        forecasts = None if revalidate is None else revalidate(now_ns, now_mono_ns)
        self._fresh(
            batch,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            request_mono_ns=request_mono_ns,
            forecasts=forecasts,
        )
        return forecasts

    def publish(
        self,
        batch: PricingBatch,
        *,
        health: ForecastHealth,
        request_mono_ns: int,
        revalidate: ForecastRevalidator | None = None,
        now_ns: int | None = None,
        now_mono_ns: int | None = None,
    ) -> PricingBatch:
        _ = (now_ns, now_mono_ns)
        if revalidate is None:
            raise PricingRejected("pricing publication requires forecast revalidation")
        with self._lock:
            current = self._current_health_locked()
            if current is None:
                raise PricingRejected("owner health fence unpublished")
            pre_ns, pre_mono = self._sample_clock()
            self._recheck_commit(
                batch,
                health,
                current,
                now_ns=pre_ns,
                now_mono_ns=pre_mono,
                request_mono_ns=request_mono_ns,
                revalidate=revalidate,
            )
            if self._commit_hook is not None:
                self._commit_hook()
            callback_ns, callback_mono = self._sample_clock()
            current = self._current_health_locked()
            if current is None or not self._readable_locked():
                raise PricingRejected("health changed before pricing commit")
            forecasts = self._recheck_commit(
                batch,
                health,
                current,
                now_ns=callback_ns,
                now_mono_ns=callback_mono,
                request_mono_ns=request_mono_ns,
                revalidate=revalidate,
            )
            sampled_ns, sampled_mono = self._sample_clock()
            current = self._current_health_locked()
            if current is None or not self._readable_locked():
                raise PricingRejected("health changed before pricing commit")
            if health.epoch != current.epoch or health.continuity() != current.continuity():
                raise PricingRejected("stale generation fences pricing publication")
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
            if forecasts is None:
                raise PricingRejected("pricing publication requires forecast revalidation")
            self._fresh(
                batch,
                now_ns=sampled_ns,
                now_mono_ns=sampled_mono,
                request_mono_ns=request_mono_ns,
                forecasts=forecasts,
            )
            if batch.valid:
                require_publication_forecast_identity(batch, forecasts)
            stamped = batch.model_copy(
                update={
                    "publication_timestamp_ns": sampled_ns,
                    "publication_mono_ns": sampled_mono,
                }
            )
            if not stamped.valid:
                if stamped.batch_id not in self._diagnostics and len(self._diagnostics) >= self._max_items:
                    oldest = next(iter(self._diagnostics))
                    del self._diagnostics[oldest]
                self._diagnostics[stamped.batch_id] = stamped
                return stamped
            if stamped.batch_id not in self._items and len(self._items) >= self._max_items:
                oldest = next(iter(self._items))
                del self._items[oldest]
            self._items[stamped.batch_id] = stamped
            return stamped

    def get(
        self,
        batch_id: str,
        *,
        request_mono_ns: int,
        now_ns: int | None = None,
        now_mono_ns: int | None = None,
        revalidate: ForecastRevalidator | None = None,
    ) -> PricingBatch | None:
        _ = (now_ns, now_mono_ns)
        with self._lock:
            if not self._readable_locked():
                return None
            item = self._items.get(batch_id)
            if item is None:
                return None
            sampled_ns, sampled_mono = self._sample_clock()
            try:
                forecasts = None if revalidate is None else revalidate(sampled_ns, sampled_mono)
                if revalidate is not None:
                    sampled_ns, sampled_mono = self._sample_clock()
                self._fresh(
                    item,
                    now_ns=sampled_ns,
                    now_mono_ns=sampled_mono,
                    request_mono_ns=request_mono_ns,
                    forecasts=forecasts,
                )
                if item.valid and forecasts is not None:
                    require_publication_forecast_identity(item, forecasts)
            except PricingRejected:
                return None
            return item

    def snapshot(
        self,
        *,
        now_ns: int | None = None,
        now_mono_ns: int | None = None,
    ) -> tuple[PricingBatch, ...]:
        _ = (now_ns, now_mono_ns)
        with self._lock:
            if not self._readable_locked():
                return ()
            sampled_ns, sampled_mono = self._sample_clock()
            live = []
            for item in self._items.values():
                if item.publication_mono_ns is None or item.publication_timestamp_ns is None:
                    continue
                if sampled_mono - item.publication_mono_ns < 0:
                    continue
                try:
                    self._fresh(
                        item,
                        now_ns=sampled_ns,
                        now_mono_ns=sampled_mono,
                        request_mono_ns=item.request_mono_ns,
                    )
                except PricingRejected:
                    continue
                live.append(item)
            return tuple(live)

    def diagnostic_get(
        self,
        batch_id: str,
        *,
        request_mono_ns: int,
        now_ns: int | None = None,
        now_mono_ns: int | None = None,
    ) -> PricingBatch | None:
        _ = (now_ns, now_mono_ns)
        with self._lock:
            if not self._readable_locked():
                return None
            item = self._diagnostics.get(batch_id)
            if item is None:
                return None
            sampled_ns, sampled_mono = self._sample_clock()
            try:
                self._fresh(
                    item,
                    now_ns=sampled_ns,
                    now_mono_ns=sampled_mono,
                    request_mono_ns=request_mono_ns,
                )
            except PricingRejected:
                return None
            return item

    def diagnostic_snapshot(
        self,
        *,
        now_ns: int | None = None,
        now_mono_ns: int | None = None,
    ) -> tuple[PricingBatch, ...]:
        _ = (now_ns, now_mono_ns)
        with self._lock:
            if not self._readable_locked():
                return ()
            sampled_ns, sampled_mono = self._sample_clock()
            live = []
            for item in self._diagnostics.values():
                if item.publication_mono_ns is None or item.publication_timestamp_ns is None:
                    continue
                try:
                    self._fresh(
                        item,
                        now_ns=sampled_ns,
                        now_mono_ns=sampled_mono,
                        request_mono_ns=item.request_mono_ns,
                    )
                except PricingRejected:
                    continue
                live.append(item)
            return tuple(live)
