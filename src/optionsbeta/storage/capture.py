"""Production capture adapter. Fixture-driven; live collection stays gated.

Owner loop enqueues immutable observations into AnalyticsTap and returns.
The worker publishes under exclusive ownership. Gaps are recorded, not filled.
Gap durability happens on the background drain/close path.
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
from optionsbeta.storage.pending import PendingCapture
from optionsbeta.storage.publish_worker import seal_and_publish_partitioned
from optionsbeta.storage.records import StoredDecisionFrame, StoredRecord
from optionsbeta.storage.rights import Provenance, RightsFence, Sink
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
    gap_loss_watermark: int = 0
    gap_log: deque[tuple[str, int]] = field(default_factory=lambda: deque(maxlen=_CAPTURE_BOUND))
    frame_refs: deque[FrameArrivalRef] = field(default_factory=lambda: deque(maxlen=_CAPTURE_BOUND))


def _arrival_refs_from_frame(frame: StoredDecisionFrame | PendingCapture) -> tuple[FrameArrivalRef, ...]:
    if isinstance(frame, PendingCapture):
        sequence = int(frame.sequence)
        admitted_raw = str(frame.material.get("admitted_json", "[]"))
    else:
        sequence = int(frame.sequence)
        admitted_raw = frame.admitted_json
    try:
        admitted = json.loads(admitted_raw)
    except json.JSONDecodeError:
        return ()
    refs: list[FrameArrivalRef] = []
    if not isinstance(admitted, list):
        return ()
    for item in admitted:
        if isinstance(item, dict):
            option_ref = item.get("option_ref") if isinstance(item.get("option_ref"), dict) else {}
            underlying_ref = item.get("underlying_ref") if isinstance(item.get("underlying_ref"), dict) else {}
            if option_ref.get("sequence") is not None:
                refs.append(
                    FrameArrivalRef(
                        frame_sequence=sequence,
                        arrival_sequence=int(option_ref["sequence"]),
                        instrument_id=str(item.get("option_symbol") or option_ref.get("symbol") or ""),
                        available_ns=int((item.get("option") or {}).get("available_ns") or 0),
                    )
                )
            if underlying_ref.get("sequence") is not None:
                refs.append(
                    FrameArrivalRef(
                        frame_sequence=sequence,
                        arrival_sequence=int(underlying_ref["sequence"]),
                        instrument_id=str(item.get("underlying_symbol") or underlying_ref.get("symbol") or ""),
                        available_ns=int((item.get("stock") or {}).get("available_ns") or 0),
                    )
                )
        elif isinstance(item, str) and item:
            refs.append(
                FrameArrivalRef(
                    frame_sequence=sequence,
                    arrival_sequence=sequence,
                    instrument_id=item,
                    available_ns=0,
                )
            )
    return tuple(refs)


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
        self._run_id = run_id
        self._pending_gaps: deque[dict[str, object]] = deque(maxlen=_CAPTURE_BOUND)
        self._real_gap_binding: dict[str, str] | None = None

        def on_batch(batch) -> None:
            sealed = seal_and_publish_partitioned(
                batch, fence=self._fence, publisher=self._publisher
            )
            self.stats.published += len(sealed)
            for record in sealed:
                if isinstance(record, StoredDecisionFrame):
                    for ref in _arrival_refs_from_frame(record):
                        self.stats.frame_refs.append(ref)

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
        return self._enqueue(record)

    def enqueue_pending(self, capture: PendingCapture) -> str:
        return self._enqueue(capture)

    def _enqueue(self, record: StoredRecord | PendingCapture) -> str:
        result = self._tap.try_enqueue(record)
        if result is TapResult.ACCEPTED:
            self.stats.accepted += 1
            if isinstance(record, StoredDecisionFrame) or (
                isinstance(record, PendingCapture) and record.dataset == "decision_frames"
            ):
                for ref in _arrival_refs_from_frame(record):
                    self.stats.frame_refs.append(ref)
            return "accepted"
        if result is TapResult.DROPPED_GAP:
            self.stats.dropped_gap += 1
            symbol = record.symbol
            sequence = int(record.sequence)
            self.stats.gap_log.append((symbol, sequence))
            provenance = (
                record.material.get("provenance")
                if isinstance(record, PendingCapture)
                else record.provenance.value
            )
            request_ns = (
                record.material.get("request_ns")
                if isinstance(record, PendingCapture)
                else getattr(record, "request_ns", None)
            )
            if record.dataset == "candles":
                feed = "underlying M1 candles"
            elif request_ns is not None:
                feed = "OpenAPI REST"
            else:
                feed = "OpenAPI stream"
            payload = {
                "run_id": self._run_id,
                "symbol": symbol,
                "sequence": sequence,
                "reason": "dropped_gap",
                "provenance": provenance,
                "dataset": record.dataset,
                "session_date": record.session_date,
                "feed": feed,
            }
            if str(provenance) == Provenance.REAL.value:
                self._real_gap_binding = {
                    "session_date": str(record.session_date),
                    "dataset": str(record.dataset),
                    "feed": feed,
                }
            if len(self._pending_gaps) >= _CAPTURE_BOUND:
                self.stats.gap_loss_watermark += 1
            else:
                self._pending_gaps.append(payload)
            return "dropped_gap"
        self.stats.denied += 1
        return result.value

    def drain_wait(self, *, timeout_s: float | None = None) -> None:
        if timeout_s is None:
            timeout_s = max(2.0, self._budgets.shutdown_drain_timeout_ms / 1000.0)
        self._tap.start_worker()
        self._persist_pending_gaps()
        deadline = time.monotonic() + timeout_s
        pending = 0
        while time.monotonic() < deadline:
            with self._tap._lock:
                pending = len(self._tap._queue)
            if self._tap.stats.worker_failed:
                failure = self._tap.stats.last_worker_failure
                raise RuntimeError(
                    "production capture publish failed"
                    if failure is None
                    else f"production capture publish failed: {failure.message}"
                )
            if pending == 0 and self.stats.published >= self.stats.accepted:
                return
            time.sleep(0.01)
        raise TimeoutError(
            "production capture drain timed out"
            f" (accepted={self.stats.accepted}, published={self.stats.published}, pending={pending},"
            f" worker_failed={self._tap.stats.worker_failed}, timeout_s={timeout_s})"
        )

    def publish_measure(self, coverage, *, runtime) -> None:
        before = self._tap.stats.accepted
        self._bridge.publish_measure(coverage, runtime=runtime)
        added = self._tap.stats.accepted - before
        if added > 0:
            self.stats.accepted += added
        with self._tap._lock:
            queued = list(self._tap._queue)
        for item in queued:
            payload = item.item
            if isinstance(payload, StoredDecisionFrame) or (
                isinstance(payload, PendingCapture) and payload.dataset == "decision_frames"
            ):
                for ref in _arrival_refs_from_frame(payload):
                    self.stats.frame_refs.append(ref)
        if self._bridge.stats.dropped:
            self.stats.dropped_gap += int(self._bridge.stats.dropped)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._tap.start_worker()
        self._persist_pending_gaps()
        self._tap.close(wait=True)

    def _gap_journal_path(self) -> Path:
        run_id = self._run_id
        if not run_id or "/" in run_id or ".." in run_id or "\\" in run_id:
            raise ValueError("unsafe capture run_id")
        return Path(self._publisher.root) / "journal" / f"capture_gaps.{run_id}.jsonl"

    def _authorize_gap_row(self, row: dict[str, object]) -> None:
        if str(row.get("provenance")) != Provenance.REAL.value:
            return
        dataset = str(row.get("dataset") or "")
        feed = str(row.get("feed") or "")
        session_date = str(row.get("session_date") or "")
        if not dataset or not feed or not session_date:
            raise RightsDenied("REAL capture gap requires dataset, feed, and session binding")
        self._fence.allow_persist(
            Provenance.REAL,
            Sink.DERIVED,
            session_date=session_date,
            dataset=dataset,
            feed=feed,
        )

    def _persist_pending_gaps(self) -> None:
        if not self._pending_gaps and self.stats.gap_loss_watermark == 0:
            return
        self._publisher._require_open()
        path = self._gap_journal_path()
        rows = list(self._pending_gaps)
        if self.stats.gap_loss_watermark:
            provenances = tuple(
                sorted({str(row.get("provenance")) for row in rows if row.get("provenance")})
            )
            watermark: dict[str, object] = {
                "run_id": self._run_id,
                "reason": "gap_loss_watermark",
                "lost": self.stats.gap_loss_watermark,
                "provenance": provenances[0] if len(provenances) == 1 else Provenance.UNKNOWN.value,
            }
            if self._real_gap_binding is not None:
                watermark.update(self._real_gap_binding)
                watermark["provenance"] = Provenance.REAL.value
            rows.append(watermark)
        rows = rows[-_CAPTURE_BOUND:]
        for row in rows:
            self._authorize_gap_row(row)
        with hold_writer(self._publisher.root):
            self._publisher._require_open()
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as handle:
                for row in rows:
                    handle.write(json.dumps(row, sort_keys=True) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            dir_fd = os.open(str(path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        self._pending_gaps.clear()
