"""In-memory forecast registry with generation/expiry fences."""

from __future__ import annotations

import threading

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import Forecast


class ForecastRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._items: dict[str, Forecast] = {}
        self._generation = 0
        self._stream_generation = 0
        self._clock_ok = True

    def observe_runtime(self, *, generation: int, stream_generation: int, clock_ok: bool) -> None:
        with self._lock:
            if (
                generation != self._generation
                or stream_generation != self._stream_generation
                or not clock_ok
            ):
                self._items.clear()
            self._generation = generation
            self._stream_generation = stream_generation
            self._clock_ok = clock_ok

    def publish(
        self,
        forecast: Forecast,
        *,
        generation: int,
        stream_generation: int,
        now_ns: int,
        expected_digest: str,
    ) -> None:
        with self._lock:
            if not self._clock_ok:
                raise ForecastRejected("clock fault fences forecast publication")
            if generation != self._generation or stream_generation != self._stream_generation:
                raise ForecastRejected("stale generation fences forecast publication")
            if forecast.input_digest != expected_digest:
                raise ForecastRejected("input digest mismatch")
            if now_ns > forecast.valid_until_ns:
                raise ForecastRejected("expired forecast")
            existing = self._items.get(forecast.forecast_id)
            if existing is not None and existing != forecast:
                # Same identity may differ only by measured latency/generated stamp.
                if existing.input_digest != forecast.input_digest:
                    raise ForecastRejected("conflicting forecast identity")
            self._items[forecast.forecast_id] = forecast

    def get(self, forecast_id: str, *, now_ns: int) -> Forecast | None:
        with self._lock:
            item = self._items.get(forecast_id)
            if item is None:
                return None
            if now_ns > item.valid_until_ns or not self._clock_ok:
                return None
            return item

    def snapshot(self) -> tuple[Forecast, ...]:
        with self._lock:
            return tuple(self._items.values())
