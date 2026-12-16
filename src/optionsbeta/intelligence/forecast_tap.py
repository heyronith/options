"""Owner-loop nonblocking forecast tap. Never an EventBus subscriber."""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import ForecastRequest, require_trusted_fixture_request


class ForecastTapResult(StrEnum):
    ACCEPTED = "accepted"
    DROPPED_GAP = "dropped_gap"
    CLOSED = "closed"
    DENIED = "denied"


@dataclass(frozen=True, slots=True)
class QueuedForecast:
    request: ForecastRequest
    enqueued_mono_ns: int
    wait_ms: float


@dataclass(slots=True)
class ForecastTapStats:
    accepted: int = 0
    dropped_gap: int = 0
    denied: int = 0
    closed: int = 0
    coalesced: int = 0
    bytes_enqueued: int = 0
    gap_ids: deque[str] = field(default_factory=lambda: deque(maxlen=256))


def coalesce_key(request: ForecastRequest) -> tuple[str, str, str, str | None]:
    return (request.run_id, request.clock_domain, request.symbol, request.contract_id)


class ForecastTap:
    def __init__(self, *, max_items: int, max_bytes: int, max_request_bytes: int) -> None:
        if min(max_items, max_bytes, max_request_bytes) < 1:
            raise ValueError("forecast tap bounds must be positive")
        self._max_items = max_items
        self._max_bytes = max_bytes
        self._max_request_bytes = max_request_bytes
        self._queue: deque[tuple[ForecastRequest, int, int]] = deque()
        self._bytes = 0
        self._closed = False
        self._lock = threading.Lock()
        self.stats = ForecastTapStats()
        self._wake = threading.Event()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._queue.clear()
            self._bytes = 0
        self._wake.set()

    def try_enqueue(self, request: ForecastRequest) -> ForecastTapResult:
        try:
            request = require_trusted_fixture_request(request)
        except (ForecastRejected, ValueError):
            with self._lock:
                self.stats.denied += 1
            return ForecastTapResult.DENIED
        size = len(request.model_dump_json().encode("utf-8"))
        if size > self._max_request_bytes:
            with self._lock:
                self.stats.denied += 1
            return ForecastTapResult.DENIED
        key = coalesce_key(request)
        enqueued_mono_ns = time.monotonic_ns()
        with self._lock:
            if self._closed:
                self.stats.closed += 1
                return ForecastTapResult.CLOSED
            kept: deque[tuple[ForecastRequest, int, int]] = deque()
            dropped = False
            for queued, queued_size, queued_mono in self._queue:
                if coalesce_key(queued) == key and queued.cutoff_ns <= request.cutoff_ns:
                    self._bytes = max(0, self._bytes - queued_size)
                    self.stats.coalesced += 1
                    dropped = True
                    continue
                kept.append((queued, queued_size, queued_mono))
            self._queue = kept
            if dropped:
                self.stats.gap_ids.append(request.request_id)
            if len(self._queue) >= self._max_items or self._bytes + size > self._max_bytes:
                self.stats.dropped_gap += 1
                self.stats.gap_ids.append(request.request_id)
                return ForecastTapResult.DROPPED_GAP
            self._queue.append((request, size, enqueued_mono_ns))
            self._bytes += size
            self.stats.accepted += 1
            self.stats.bytes_enqueued += size
        self._wake.set()
        return ForecastTapResult.ACCEPTED

    def take(self, timeout: float = 0.05) -> QueuedForecast | None:
        self._wake.wait(timeout=timeout)
        self._wake.clear()
        with self._lock:
            if not self._queue:
                return None
            request, size, enqueued_mono_ns = self._queue.popleft()
            self._bytes = max(0, self._bytes - size)
            if self._queue:
                self._wake.set()
            wait_ms = (time.monotonic_ns() - enqueued_mono_ns) / 1_000_000
            return QueuedForecast(request=request, enqueued_mono_ns=enqueued_mono_ns, wait_ms=wait_ms)
