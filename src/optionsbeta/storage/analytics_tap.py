"""Owner-loop nonblocking analytics tap — never an EventBus subscriber."""

from __future__ import annotations

import threading
import traceback
from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Callable

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.pending import PendingCapture
from optionsbeta.storage.records import StoredDecisionFrame, StoredRecord
from optionsbeta.storage.rights import RightsFence, Sink
from optionsbeta.storage.seal_material import seal_material

TapItem = PendingCapture | StoredRecord
_MAX_FAILURE_MESSAGE = 512
_MAX_FAILURE_TRACEBACK = 4096
_MAX_FAILURE_RECORDS = 8


def _is_decision_frame(item: TapItem) -> bool:
    if isinstance(item, PendingCapture):
        return item.dataset == "decision_frames"
    return isinstance(item, StoredDecisionFrame)


class TapResult(StrEnum):
    ACCEPTED = "accepted"
    DROPPED_GAP = "dropped_gap"
    CLOSED = "closed"
    DENIED = "denied"


@dataclass(frozen=True, slots=True)
class WorkerFailure:
    error_type: str
    message: str
    traceback: str


def capture_worker_failure(exc: BaseException) -> WorkerFailure:
    """Bounded non-sensitive worker diagnostics. Does not include row payloads."""
    rendered = "".join(traceback.format_exception(exc))
    return WorkerFailure(
        error_type=type(exc).__qualname__,
        message=str(exc)[:_MAX_FAILURE_MESSAGE],
        traceback=rendered[:_MAX_FAILURE_TRACEBACK],
    )


@dataclass(frozen=True, slots=True)
class QueuedRecord:
    item: TapItem
    size_bytes: int
    sequence: int
    symbol: str


@dataclass(slots=True)
class TapStats:
    accepted: int = 0
    dropped_gap: int = 0
    denied: int = 0
    closed: int = 0
    worker_failed: int = 0
    bytes_enqueued: int = 0
    undrained: int = 0
    gap_sequences: deque[tuple[str, int]] = field(default_factory=lambda: deque(maxlen=256))
    failed_sequences: deque[tuple[str, int]] = field(default_factory=lambda: deque(maxlen=256))
    last_worker_failure: WorkerFailure | None = None
    worker_failures: deque[WorkerFailure] = field(
        default_factory=lambda: deque(maxlen=_MAX_FAILURE_RECORDS)
    )

    def failure_summary(self) -> str:
        if self.last_worker_failure is None:
            return "no captured worker failure"
        failure = self.last_worker_failure
        return f"{failure.error_type}: {failure.message}"


class AnalyticsTap:
    """Independent bounded queue for analytical persistence.

    Critical EventBus fan-out must not register this tap as a subscriber.
    ``on_batch`` is required — silent no-op consumption is rejected.
    Owner loop may enqueue ``PendingCapture`` (no catalog IO) or sealed records.
    """

    def __init__(
        self,
        *,
        fence: RightsFence,
        on_batch: Callable[[list[TapItem]], None],
        budgets: StorageBudgets | None = None,
        max_record_bytes: int = 65536,
    ) -> None:
        if on_batch is None:
            raise ValueError("on_batch callback is required")
        self._fence = fence
        self._budgets = budgets or StorageBudgets()
        self._on_batch = on_batch
        self._max_record_bytes = max_record_bytes
        self._queue: deque[QueuedRecord] = deque()
        self._bytes = 0
        self._closed = False
        self._lock = threading.Lock()
        self.stats = TapStats()
        self._worker: threading.Thread | None = None
        self._wake = threading.Event()
        self._join_thread: threading.Thread | None = None

    def start_worker(self) -> None:
        if self._worker is not None:
            return
        self._worker = threading.Thread(target=self._run_worker, name="analytics-tap", daemon=True)
        self._worker.start()

    def close(self, *, wait: bool = False) -> None:
        """Signal shutdown. Owner loop never blocks; optional background join."""
        with self._lock:
            self._closed = True
            self.stats.undrained = len(self._queue)
        self._wake.set()
        if wait and self._worker is not None:
            self._worker.join(timeout=self._budgets.shutdown_drain_timeout_ms / 1000)
            return
        if self._worker is not None and self._join_thread is None:

            def _join() -> None:
                assert self._worker is not None
                self._worker.join(timeout=self._budgets.shutdown_drain_timeout_ms / 1000)

            self._join_thread = threading.Thread(target=_join, name="analytics-tap-join", daemon=True)
            self._join_thread.start()

    def try_enqueue(self, item: TapItem) -> TapResult:
        """Nonblocking enqueue from the owner loop. Never awaits disk IO."""
        if isinstance(item, PendingCapture):
            size_bytes = item.estimate_bytes()
            sequence = item.sequence
            symbol = item.symbol
        else:
            try:
                self._fence.allow_persist(
                    item.provenance,
                    Sink.STAGING,
                    trust_token=item.trust_token,
                    payload=seal_material(item),
                    session_date=item.session_date,
                    dataset=item.dataset,
                )
            except Exception:
                with self._lock:
                    self.stats.denied += 1
                return TapResult.DENIED
            size_bytes = estimate_record_bytes(item)
            sequence = item.sequence
            symbol = item.symbol

        if size_bytes > self._max_record_bytes:
            with self._lock:
                self.stats.denied += 1
            return TapResult.DENIED

        queued = QueuedRecord(
            item=item,
            size_bytes=size_bytes,
            sequence=sequence,
            symbol=symbol,
        )
        with self._lock:
            if self._closed:
                self.stats.closed += 1
                return TapResult.CLOSED
            max_items = self._budgets.analytics_queue_max_items
            reserve = self._budgets.analytics_frame_reserve_items
            max_bytes = self._budgets.analytics_queue_max_bytes
            byte_reserve = self._budgets.analytics_frame_reserve_bytes
            # Decision frames may consume reserved slots/bytes; other datasets may not.
            if _is_decision_frame(item):
                items_full = len(self._queue) >= max_items
                bytes_full = self._bytes + size_bytes > max_bytes
            else:
                items_full = len(self._queue) >= max(0, max_items - reserve)
                bytes_full = self._bytes + size_bytes > max(0, max_bytes - byte_reserve)
            if items_full or bytes_full:
                self.stats.dropped_gap += 1
                self.stats.gap_sequences.append((symbol, sequence))
                return TapResult.DROPPED_GAP
            self._queue.append(queued)
            self._bytes += size_bytes
            self.stats.accepted += 1
            self.stats.bytes_enqueued += size_bytes
        self._wake.set()
        return TapResult.ACCEPTED

    def drain_once(self) -> list[TapItem]:
        return self._take_batch()

    def _take_batch(self) -> list[TapItem]:
        batch: list[TapItem] = []
        batch_bytes = 0
        with self._lock:
            while self._queue:
                nxt = self._queue[0]
                if batch and (
                    len(batch) >= self._budgets.batch_max_rows
                    or batch_bytes + nxt.size_bytes > self._budgets.batch_max_bytes
                ):
                    break
                if not batch and nxt.size_bytes > self._budgets.batch_max_bytes:
                    item = self._queue.popleft()
                    self._bytes = max(0, self._bytes - item.size_bytes)
                    self.stats.dropped_gap += 1
                    self.stats.gap_sequences.append((item.symbol, item.sequence))
                    continue
                item = self._queue.popleft()
                self._bytes = max(0, self._bytes - item.size_bytes)
                batch.append(item.item)
                batch_bytes += item.size_bytes
        return batch

    def _run_worker(self) -> None:
        while True:
            self._wake.wait(timeout=0.05)
            self._wake.clear()
            while True:
                batch = self._take_batch()
                if not batch:
                    break
                try:
                    self._on_batch(batch)
                except Exception as exc:
                    from optionsbeta.storage.publish_worker import PartitionPublishError

                    failure = capture_worker_failure(exc)
                    with self._lock:
                        self.stats.worker_failed += 1
                        self.stats.last_worker_failure = failure
                        self.stats.worker_failures.append(failure)
                        if isinstance(exc, PartitionPublishError):
                            # Only count partitions that did not commit.
                            for sym, seq in exc.result.failed_identities:
                                self.stats.failed_sequences.append((sym, seq))
                                self.stats.dropped_gap += 1
                                self.stats.gap_sequences.append((sym, seq))
                        else:
                            for record in batch:
                                seq = record.sequence
                                sym = record.symbol
                                self.stats.failed_sequences.append((sym, seq))
                                self.stats.dropped_gap += 1
                                self.stats.gap_sequences.append((sym, seq))
                    continue
            with self._lock:
                if self._closed and not self._queue:
                    self.stats.undrained = 0
                    return
                if self._closed:
                    self.stats.undrained = len(self._queue)


def estimate_record_bytes(record: StoredRecord) -> int:
    return len(record.model_dump_json().encode("utf-8"))
