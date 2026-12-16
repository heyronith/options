"""In-memory forecast registry with generation/expiry fences."""

from __future__ import annotations

import threading
from decimal import Decimal

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import Forecast, PointKind
from optionsbeta.intelligence.health import ForecastHealth

DEFAULT_POINT_TOLERANCE = Decimal("0.05")


class ForecastRegistry:
    def __init__(self, *, max_items: int = 512) -> None:
        if max_items < 1:
            raise ValueError("registry max_items must be positive")
        self._lock = threading.Lock()
        self._items: dict[str, Forecast] = {}
        self._max_items = max_items
        self._epoch = 0
        self._generation = 0
        self._stream_generation = 0
        self._revision = 0
        self._clock_ok = True
        self._clock_domain = ""
        self._run_id = ""

    def observe_health(self, health: ForecastHealth) -> None:
        with self._lock:
            if health.epoch < self._epoch:
                raise ForecastRejected("stale health epoch cannot reset the registry")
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

    def publish(
        self,
        forecast: Forecast,
        *,
        health: ForecastHealth,
        now_ns: int,
        now_mono_ns: int,
        expected_digest: str,
        point_tolerance: Decimal = DEFAULT_POINT_TOLERANCE,
    ) -> None:
        with self._lock:
            if health.epoch != self._epoch or health.epoch < self._epoch:
                raise ForecastRejected("stale generation fences forecast publication")
            if not self._clock_ok or not health.clock_ok or health.shutdown:
                raise ForecastRejected("clock fault fences forecast publication")
            if (
                health.generation != self._generation
                or health.stream_generation != self._stream_generation
                or health.revision != self._revision
                or health.clock_domain != self._clock_domain
                or health.run_id != self._run_id
            ):
                raise ForecastRejected("stale generation fences forecast publication")
            if forecast.input_digest != expected_digest:
                raise ForecastRejected("input digest mismatch")
            if now_ns > forecast.valid_until_ns or now_mono_ns > forecast.valid_until_mono_ns:
                raise ForecastRejected("expired forecast")
            existing = self._items.get(forecast.forecast_id)
            if existing is not None:
                if existing.input_digest != forecast.input_digest:
                    raise ForecastRejected("conflicting forecast identity")
                if existing.device != forecast.device:
                    raise ForecastRejected("conflicting forecast identity")
                if not _points_within_tolerance(existing, forecast, point_tolerance):
                    raise ForecastRejected("conflicting forecast identity")
            if forecast.forecast_id not in self._items and len(self._items) >= self._max_items:
                self._prune_locked(now_ns, now_mono_ns)
            if forecast.forecast_id not in self._items and len(self._items) >= self._max_items:
                raise ForecastRejected("forecast registry is full")
            self._items[forecast.forecast_id] = forecast

    def get(self, forecast_id: str, *, now_ns: int, now_mono_ns: int) -> Forecast | None:
        with self._lock:
            self._prune_locked(now_ns, now_mono_ns)
            item = self._items.get(forecast_id)
            if item is None or not self._clock_ok:
                return None
            if now_ns > item.valid_until_ns or now_mono_ns > item.valid_until_mono_ns:
                return None
            return item

    def snapshot(self, *, now_ns: int, now_mono_ns: int) -> tuple[Forecast, ...]:
        with self._lock:
            self._prune_locked(now_ns, now_mono_ns)
            if not self._clock_ok:
                return ()
            return tuple(
                item
                for item in self._items.values()
                if now_ns <= item.valid_until_ns and now_mono_ns <= item.valid_until_mono_ns
            )

    def _prune_locked(self, now_ns: int, now_mono_ns: int) -> None:
        expired = [
            key
            for key, item in self._items.items()
            if now_ns > item.valid_until_ns or now_mono_ns > item.valid_until_mono_ns
        ]
        for key in expired:
            del self._items[key]


def _points_within_tolerance(left: Forecast, right: Forecast, tolerance: Decimal) -> bool:
    if left.predicted_point is None or right.predicted_point is None:
        return left.predicted_point == right.predicted_point
    if left.point_kind is PointKind.BASELINE:
        return left.predicted_point == right.predicted_point
    return abs(left.predicted_point - right.predicted_point) <= tolerance
