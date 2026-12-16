"""In-memory forecast registry sharing the owner health lock."""

from __future__ import annotations

import threading
from decimal import Decimal

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import Forecast, ForecastRequest, PointKind
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence

DEFAULT_POINT_TOLERANCE = Decimal("0.05")


class ForecastRegistry:
    def __init__(
        self,
        *,
        max_items: int = 512,
        health: ForecastHealthFence | None = None,
    ) -> None:
        if max_items < 1:
            raise ValueError("registry max_items must be positive")
        self._lock: threading.RLock | threading.Lock = threading.RLock()
        self._fence = health
        self._items: dict[str, Forecast] = {}
        self._max_items = max_items
        self._epoch = 0
        self._generation = 0
        self._stream_generation = 0
        self._revision = 0
        self._clock_ok = True
        self._clock_domain = ""
        self._run_id = ""
        self._shutdown = False
        if health is not None:
            health.bind_registry(self)

    def invalidate_from_health_locked(self, health: ForecastHealth) -> None:
        self._apply_health_locked(health, from_owner=True)

    def observe_health(self, health: ForecastHealth) -> None:
        """Test helper for unbound registries. Production owner publishes through the fence."""
        with self._lock:
            self._apply_health_locked(health, from_owner=False)

    def _apply_health_locked(self, health: ForecastHealth, *, from_owner: bool) -> None:
        if health.epoch < self._epoch:
            raise ForecastRejected("stale health epoch cannot reset the registry")
        if health.epoch == self._epoch and self._run_id:
            current = (
                self._epoch,
                self._generation,
                self._stream_generation,
                self._revision,
                self._clock_ok and not self._shutdown,
                self._clock_domain,
                self._run_id,
                self._shutdown,
            )
            incoming = (
                health.epoch,
                health.generation,
                health.stream_generation,
                health.revision,
                health.clock_ok,
                health.clock_domain,
                health.run_id,
                health.shutdown,
            )
            if incoming != current and not from_owner:
                raise ForecastRejected("conflicting same-epoch health state")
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

    def publish(
        self,
        forecast: Forecast,
        *,
        health: ForecastHealth,
        now_ns: int,
        now_mono_ns: int,
        expected_digest: str,
        request: ForecastRequest | None = None,
        point_tolerance: Decimal = DEFAULT_POINT_TOLERANCE,
    ) -> None:
        with self._lock:
            current = self._current_health_locked()
            if current is None:
                raise ForecastRejected("owner health fence unpublished")
            if (
                health.epoch != current.epoch
                or health.continuity() != current.continuity()
            ):
                raise ForecastRejected("stale generation fences forecast publication")
            if request is not None:
                if request.health_epoch != current.epoch:
                    raise ForecastRejected("stale generation fences forecast publication")
                if (
                    request.generation != current.generation
                    or request.stream_generation != current.stream_generation
                    or request.revision != current.revision
                    or request.run_id != current.run_id
                    or request.clock_domain != current.clock_domain
                ):
                    raise ForecastRejected("stale generation fences forecast publication")
            if (
                current.epoch != self._epoch
                or current.generation != self._generation
                or current.stream_generation != self._stream_generation
                or current.revision != self._revision
                or current.clock_domain != self._clock_domain
                or current.run_id != self._run_id
            ):
                raise ForecastRejected("stale generation fences forecast publication")
            if not self._clock_ok or not current.clock_ok or current.shutdown:
                raise ForecastRejected("clock fault fences forecast publication")
            if forecast.input_digest != expected_digest:
                raise ForecastRejected("input digest mismatch")
            if now_ns >= forecast.valid_until_ns or now_mono_ns >= forecast.valid_until_mono_ns:
                raise ForecastRejected("expired forecast")
            existing = self._items.get(forecast.forecast_id)
            if existing is not None:
                if existing.input_digest != forecast.input_digest:
                    raise ForecastRejected("conflicting forecast identity")
                if existing.device != forecast.device:
                    raise ForecastRejected("conflicting forecast identity")
                if not _outputs_within_tolerance(existing, forecast, point_tolerance):
                    raise ForecastRejected("conflicting forecast identity")
            if forecast.forecast_id not in self._items and len(self._items) >= self._max_items:
                self._prune_locked(now_ns, now_mono_ns)
            if forecast.forecast_id not in self._items and len(self._items) >= self._max_items:
                raise ForecastRejected("forecast registry is full")
            self._items[forecast.forecast_id] = forecast

    def get(self, forecast_id: str, *, now_ns: int, now_mono_ns: int) -> Forecast | None:
        with self._lock:
            if not self._readable_locked():
                return None
            self._prune_locked(now_ns, now_mono_ns)
            item = self._items.get(forecast_id)
            if item is None:
                return None
            if now_ns >= item.valid_until_ns or now_mono_ns >= item.valid_until_mono_ns:
                return None
            return item

    def snapshot(self, *, now_ns: int, now_mono_ns: int) -> tuple[Forecast, ...]:
        with self._lock:
            if not self._readable_locked():
                return ()
            self._prune_locked(now_ns, now_mono_ns)
            return tuple(
                item
                for item in self._items.values()
                if now_ns < item.valid_until_ns and now_mono_ns < item.valid_until_mono_ns
            )

    def _readable_locked(self) -> bool:
        current = self._current_health_locked()
        if current is None or current.shutdown or not current.clock_ok:
            return False
        if current.epoch != self._epoch:
            return False
        if (
            current.generation != self._generation
            or current.stream_generation != self._stream_generation
            or current.revision != self._revision
            or current.clock_domain != self._clock_domain
            or current.run_id != self._run_id
        ):
            return False
        return self._clock_ok and not self._shutdown

    def _prune_locked(self, now_ns: int, now_mono_ns: int) -> None:
        expired = [
            key
            for key, item in self._items.items()
            if now_ns >= item.valid_until_ns or now_mono_ns >= item.valid_until_mono_ns
        ]
        for key in expired:
            del self._items[key]


def _decimal_close(left: Decimal | None, right: Decimal | None, tolerance: Decimal, *, exact: bool) -> bool:
    if left is None or right is None:
        return left == right
    if exact:
        return left == right
    return abs(left - right) <= tolerance


def _outputs_within_tolerance(left: Forecast, right: Forecast, tolerance: Decimal) -> bool:
    exact = left.point_kind is PointKind.BASELINE
    if left.point_kind != right.point_kind:
        return False
    if not _decimal_close(left.predicted_point, right.predicted_point, tolerance, exact=exact):
        return False
    if not _decimal_close(left.predicted_mean, right.predicted_mean, tolerance, exact=exact):
        return False
    if not _decimal_close(left.predicted_median, right.predicted_median, tolerance, exact=exact):
        return False
    if len(left.quantile_values) != len(right.quantile_values):
        return False
    if left.quantile_levels != right.quantile_levels:
        return False
    for left_value, right_value in zip(left.quantile_values, right.quantile_values, strict=True):
        if not _decimal_close(left_value, right_value, tolerance, exact=exact):
            return False
    return True
