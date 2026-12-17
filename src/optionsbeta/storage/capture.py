"""Production capture adapter. Fixture-driven; live collection stays gated.

Owner loop enqueues immutable observations into AnalyticsTap and returns.
The worker publishes under exclusive ownership. Gaps are recorded, not filled.
"""

from __future__ import annotations

import json
import os
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path

from optionsbeta.storage.analytics_tap import AnalyticsTap, TapResult
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.publish_worker import seal_and_publish_partitioned
from optionsbeta.storage.records import StoredDecisionFrame, StoredRecord
from optionsbeta.storage.rights import RightsFence
from optionsbeta.storage.writer_authority import hold_writer

_CAPTURE_BOUND = 256


@dataclass(frozen=True, slots=True)
class FrameArrivalRef:
    frame_sequence: int
    arrival_sequence: int
    instrument_id: str
    available_ns: int


@dataclass
class CaptureStats:
    accepted: int = 0
    dropped_gap: int = 0
    denied: int = 0
    published: int = 0
    gap_log: deque[tuple[str, int]] = field(default_factory=lambda: deque(maxlen=_CAPTURE_BOUND))
    frame_refs: deque[FrameArrivalRef] = field(default_factory=lambda: deque(maxlen=_CAPTURE_BOUND))


class ProductionCapture:
    """Same capture path used for fixture engineering and later gated sessions."""

    uses_analytics_tap = True

    def __init__(
        self,
        *,
        fence: RightsFence,
        publisher: LocalParquetPublisher,
        collection_enabled: bool = False,
        budgets: StorageBudgets | None = None,
        run_id: str = "runtime-synth",
        clock_domain_id: str = "synth-domain",
        start_worker: bool = False,
    ) -> None:
        if collection_enabled:
            raise PermissionError(
                "collection.enabled remains false until activation ACCEPT and per-session approval"
            )
        self._fence = fence
        self._publisher = publisher
        self._budgets = budgets or StorageBudgets(free_space_reserve_bytes=1)
        self.stats = CaptureStats()
        self._closed = False

        def on_batch(batch) -> None:
            sealed = seal_and_publish_partitioned(
                batch, fence=self._fence, publisher=self._publisher
            )
            self.stats.published += len(sealed)

        self._tap = AnalyticsTap(
            fence=fence,
            on_batch=on_batch,
            budgets=self._budgets,
        )
        from optionsbeta.storage.runtime_bridge import RuntimeAnalyticsBridge

        self._bridge = RuntimeAnalyticsBridge(
            fence=fence,
            tap=self._tap,
            run_id=run_id,
            clock_domain_id=clock_domain_id,
        )
        if start_worker:
            self._tap.start_worker()

    @property
    def tap(self) -> AnalyticsTap:
        return self._tap

    @property
    def bridge(self) -> RuntimeAnalyticsBridge:
        return self._bridge

    @property
    def publisher(self) -> LocalParquetPublisher:
        return self._publisher

    def enqueue_fixture(self, record: StoredRecord) -> str:
        result = self._tap.try_enqueue(record)
        if result is TapResult.ACCEPTED:
            self.stats.accepted += 1
            if not isinstance(record, StoredDecisionFrame):
                self.stats.frame_refs.append(
                    FrameArrivalRef(
                        frame_sequence=int(record.sequence),
                        arrival_sequence=int(record.sequence),
                        instrument_id=record.instrument_id,
                        available_ns=int(record.available_ns),
                    )
                )
            return "accepted"
        if result is TapResult.DROPPED_GAP:
            self.stats.dropped_gap += 1
            self.stats.gap_log.append((record.symbol, int(record.sequence)))
            self._persist_gap(record.symbol, int(record.sequence), "dropped_gap")
            return "dropped_gap"
        self.stats.denied += 1
        return result.value

    def drain_wait(self, *, timeout_s: float = 2.0) -> None:
        self._tap.start_worker()
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            with self._tap._lock:
                pending = len(self._tap._queue)
            if pending == 0 and self.stats.published >= self.stats.accepted:
                return
            time.sleep(0.01)
        raise TimeoutError("production capture drain timed out")

    def publish_measure(self, coverage, *, runtime) -> None:
        self._bridge.publish_measure(coverage, runtime=runtime)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._tap.start_worker()
        self._tap.close(wait=True)

    def _persist_gap(self, symbol: str, sequence: int, reason: str) -> None:
        path = Path(self._publisher.root) / "journal" / "capture_gaps.jsonl"
        line = json.dumps(
            {"symbol": symbol, "sequence": sequence, "reason": reason},
            sort_keys=True,
        )
        with hold_writer(self._publisher.root):
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as handle:
                handle.write(line + "\n")
                handle.flush()
                os.fsync(handle.fileno())
