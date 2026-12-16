"""Owner-loop nonblocking forecast tap. Never an EventBus subscriber."""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum

from optionsbeta.intelligence.forecast_types import ForecastRequest


class ForecastTapResult(StrEnum):
    ACCEPTED = "accepted"
    DROPPED_GAP = "dropped_gap"
    CLOSED = "closed"
    DENIED = "denied"


@dataclass(slots=True)
class ForecastTapStats:
    accepted: int = 0
    dropped_gap: int = 0
    denied: int = 0
    closed: int = 0
    coalesced: int = 0
    bytes_enqueued: int = 0
    gap_ids: deque[str] = field(default_factory=lambda: deque(maxlen=256))


class ForecastTap:
    def __init__(self, *, max_items: int, max_bytes: int, max_request_bytes: int) -> None:
        if min(max_items, max_bytes, max_request_bytes) < 1:
            raise ValueError("forecast tap bounds must be positive")
        self._max_items = max_items
        self._max_bytes = max_bytes
        self._max_request_bytes = max_request_bytes
        self._queue: deque[tuple[ForecastRequest, int]] = deque()
        self._bytes = 0
        self._closed = False
        self._lock = threading.Lock()
        self.stats = ForecastTapStats()
        self._wake = threading.Event()

    def close(self) -> None:
        with self._lock:
            self._closed = True
        self._wake.set()

    def try_enqueue(self, request: ForecastRequest) -> ForecastTapResult:
        size = len(request.model_dump_json().encode("utf-8"))
        if size > self._max_request_bytes:
            with self._lock:
                self.stats.denied += 1
            return ForecastTapResult.DENIED
        with self._lock:
            if self._closed:
                self.stats.closed += 1
                return ForecastTapResult.CLOSED
            # Coalesce obsolete work for the same symbol; keep the newest cutoff.
            kept: deque[tuple[ForecastRequest, int]] = deque()
            dropped = False
            for queued, queued_size in self._queue:
                if queued.symbol == request.symbol and queued.cutoff_ns <= request.cutoff_ns:
                    self._bytes = max(0, self._bytes - queued_size)
                    self.stats.coalesced += 1
                    dropped = True
                    continue
                kept.append((queued, queued_size))
            self._queue = kept
            if dropped:
                self.stats.gap_ids.append(request.request_id)
            if len(self._queue) >= self._max_items or self._bytes + size > self._max_bytes:
                self.stats.dropped_gap += 1
                self.stats.gap_ids.append(request.request_id)
                return ForecastTapResult.DROPPED_GAP
            self._queue.append((request, size))
            self._bytes += size
            self.stats.accepted += 1
            self.stats.bytes_enqueued += size
        self._wake.set()
        return ForecastTapResult.ACCEPTED

    def take(self, timeout: float = 0.05) -> ForecastRequest | None:
        self._wake.wait(timeout=timeout)
        self._wake.clear()
        with self._lock:
            if not self._queue:
                return None
            request, size = self._queue.popleft()
            self._bytes = max(0, self._bytes - size)
            if self._queue:
                self._wake.set()
            return request
