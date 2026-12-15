"""Owner-loop nonblocking analytics tap — never an EventBus subscriber."""

from __future__ import annotations

import queue
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Callable

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.records import StoredRecord
from optionsbeta.storage.rights import Provenance, RightsFence, Sink


class TapResult(StrEnum):
    ACCEPTED = "accepted"
    DROPPED_GAP = "dropped_gap"
    CLOSED = "closed"
    DENIED = "denied"


@dataclass(slots=True)
class TapStats:
    accepted: int = 0
    dropped_gap: int = 0
    denied: int = 0
    closed: int = 0
    bytes_enqueued: int = 0
    gaps: list[str] = field(default_factory=list)


class AnalyticsTap:
    """Independent bounded queue for analytical persistence.

    Critical EventBus fan-out must not register this tap as a subscriber.
    """

    def __init__(
        self,
        *,
        fence: RightsFence,
        budgets: StorageBudgets | None = None,
        on_batch: Callable[[list[StoredRecord]], None] | None = None,
    ) -> None:
        self._fence = fence
        self._budgets = budgets or StorageBudgets()
        self._on_batch = on_batch
        self._queue: deque[StoredRecord] = deque()
        self._bytes = 0
        self._closed = False
        self._lock = threading.Lock()
        self.stats = TapStats()
        self._worker: threading.Thread | None = None
        self._wake = threading.Event()

    def start_worker(self) -> None:
        if self._worker is not None:
            return
        self._worker = threading.Thread(target=self._run_worker, name="analytics-tap", daemon=True)
        self._worker.start()

    def close(self) -> None:
        with self._lock:
            self._closed = True
        self._wake.set()
        if self._worker is not None:
            self._worker.join(timeout=self._budgets.shutdown_drain_timeout_ms / 1000)

    def try_enqueue(self, record: StoredRecord) -> TapResult:
        """Nonblocking enqueue from the owner loop. Never awaits disk IO."""
        try:
            self._fence.allow_persist(
                record.provenance,
                Sink.STAGING,
                trust_token=record.trust_token,
            )
        except Exception:
            with self._lock:
                self.stats.denied += 1
            return TapResult.DENIED

        payload_bytes = len(repr(record).encode("utf-8"))
        with self._lock:
            if self._closed:
                self.stats.closed += 1
                return TapResult.CLOSED
            if (
                len(self._queue) >= self._budgets.analytics_queue_max_items
                or self._bytes + payload_bytes > self._budgets.analytics_queue_max_bytes
            ):
                gap = f"gap-{time.time_ns()}-{record.sequence}"
                self.stats.dropped_gap += 1
                self.stats.gaps.append(gap)
                return TapResult.DROPPED_GAP
            self._queue.append(record)
            self._bytes += payload_bytes
            self.stats.accepted += 1
            self.stats.bytes_enqueued += payload_bytes
        self._wake.set()
        return TapResult.ACCEPTED

    def drain_once(self) -> list[StoredRecord]:
        """Test helper: synchronously drain up to one batch without a worker."""
        return self._take_batch()

    def _take_batch(self) -> list[StoredRecord]:
        batch: list[StoredRecord] = []
        batch_bytes = 0
        with self._lock:
            while self._queue:
                if (
                    len(batch) >= self._budgets.batch_max_rows
                    or batch_bytes >= self._budgets.batch_max_bytes
                ):
                    break
                item = self._queue.popleft()
                size = len(repr(item).encode("utf-8"))
                self._bytes = max(0, self._bytes - size)
                batch.append(item)
                batch_bytes += size
        return batch

    def _run_worker(self) -> None:
        while True:
            self._wake.wait(timeout=0.05)
            self._wake.clear()
            while True:
                batch = self._take_batch()
                if not batch:
                    break
                if self._on_batch is not None:
                    try:
                        # Compression/IO happens off the owner loop.
                        self._on_batch(batch)
                    except Exception:
                        # Worker faults must not propagate into the owner loop.
                        # Gaps/failures are visible via stats; critical bus is separate.
                        with self._lock:
                            self.stats.gaps.append(f"worker-fault-{time.time_ns()}")
                        continue
            with self._lock:
                if self._closed and not self._queue:
                    return


def estimate_record_bytes(record: StoredRecord) -> int:
    return len(repr(record).encode("utf-8"))
