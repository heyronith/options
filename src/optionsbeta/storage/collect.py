"""Fixture-only prospective collector capture. Does not call Webull.

A collection session still requires later activation gates. This module
records replay inputs: arrivals, frames, membership, missingness, and gaps.
Successful quote rows alone are insufficient for exact replay.

Fixture ingest drives the same ProductionCapture path used later for gated
sessions. Collection remains disabled.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Sequence

from optionsbeta.storage.capture import ProductionCapture
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.records import (
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredRecord,
    StoredUnderlyingQuote,
)
from optionsbeta.storage.rights import Provenance, RightsDenied

CLOCK_LEAD_NS = 150_000_000


class CollectorError(ValueError):
    """Collector rejected a fixture observation or capture."""


@dataclass(frozen=True, slots=True)
class ArrivalCapture:
    sequence: int
    instrument_id: str
    request_ns: int | None
    receipt_ns: int
    available_ns: int
    source_ns: int
    quote_time_ns: int
    observation_kind: str
    clock_domain_id: str
    generation: int | None
    revision: int | None


@dataclass(frozen=True, slots=True)
class MembershipCapture:
    frame_sequence: int
    expected: tuple[str, ...]
    admitted: tuple[str, ...]
    missing: tuple[str, ...]
    gap_id: str | None


@dataclass
class CollectionCapture:
    """Immutable-after-session replay inputs. Gaps are reported, not filled."""

    arrivals: list[ArrivalCapture] = field(default_factory=list)
    membership: list[MembershipCapture] = field(default_factory=list)
    gaps: list[str] = field(default_factory=list)
    unsupported_replay: list[str] = field(default_factory=list)
    committed_rows: int = 0
    frame_refs: list[tuple[int, int, str]] = field(default_factory=list)


def _reject_future_stamp(*, source_ns: int, receipt_ns: int, now_ns: int | None) -> None:
    bound = CLOCK_LEAD_NS
    if source_ns > receipt_ns + bound:
        raise CollectorError("source stamp leads receipt beyond clock-uncertainty bound")
    if now_ns is not None and source_ns > now_ns + bound:
        raise CollectorError("source stamp leads local now beyond clock-uncertainty bound")


def _preserve_reobservation(
    previous: StoredUnderlyingQuote | StoredOptionQuote,
    current: StoredUnderlyingQuote | StoredOptionQuote,
) -> None:
    if current.observation_kind.value != "reobservation":
        return
    if (
        current.bid == previous.bid
        and current.ask == previous.ask
        and current.bid_size == previous.bid_size
        and current.ask_size == previous.ask_size
        and current.source_ns == previous.source_ns
    ):
        if (
            current.request_ns == previous.request_ns
            and current.receipt_ns == previous.receipt_ns
        ):
            raise CollectorError("reobservation must refresh request/receipt provenance")
        return
    if current.source_ns != previous.source_ns:
        raise CollectorError("reobservation must preserve source timestamps")


class FixtureCollector:
    """Capture labeled fixture observations under exclusive writer ownership.

    REAL rows still pass the rights fence. This class never authenticates
    to Webull and never invents missing quotes, IV, Greeks, or as-of stamps.
    Ingest uses ProductionCapture: bounded AnalyticsTap enqueue, then worker
    publish under exclusive ownership.
    """

    def __init__(
        self,
        publisher: LocalParquetPublisher,
        *,
        collection_enabled: bool = False,
        session_max_seconds: int = 0,
        capture: ProductionCapture | None = None,
    ) -> None:
        self._publisher = publisher
        self._enabled = collection_enabled
        self._session_max_seconds = session_max_seconds
        self.capture = CollectionCapture()
        self._last_by_instrument: dict[str, StoredUnderlyingQuote | StoredOptionQuote] = {}
        self._production = capture or ProductionCapture(
            fence=publisher._fence,
            publisher=publisher,
            collection_enabled=collection_enabled,
            budgets=publisher.budgets,
        )

    @classmethod
    def from_production(
        cls,
        capture: ProductionCapture,
        *,
        collection_enabled: bool = False,
    ) -> "FixtureCollector":
        return cls(
            capture.publisher,
            collection_enabled=collection_enabled,
            capture=capture,
        )

    def ingest(
        self,
        records: Sequence[StoredRecord],
        *,
        now_ns: int | None = None,
    ) -> CollectionCapture:
        if self._enabled:
            raise CollectorError(
                "collection.enabled remains false until activation ACCEPT and per-session approval"
            )
        if self._session_max_seconds > 0:
            raise CollectorError("bounded live sessions are not authorized in fixture engineering")
        if not records:
            raise CollectorError("collector ingest requires at least one fixture record")
        for record in records:
            if record.provenance is Provenance.UNKNOWN:
                raise RightsDenied("unknown provenance denied by collector")
            if isinstance(record, (StoredUnderlyingQuote, StoredOptionQuote)):
                _reject_future_stamp(
                    source_ns=record.source_ns,
                    receipt_ns=record.receipt_ns,
                    now_ns=now_ns,
                )
                previous = self._last_by_instrument.get(record.instrument_id)
                if previous is not None:
                    _preserve_reobservation(previous, record)
                self._last_by_instrument[record.instrument_id] = record
                self.capture.arrivals.append(
                    ArrivalCapture(
                        sequence=int(record.sequence),
                        instrument_id=record.instrument_id,
                        request_ns=record.request_ns,
                        receipt_ns=record.receipt_ns,
                        available_ns=record.available_ns,
                        source_ns=record.source_ns,
                        quote_time_ns=record.source_ns,
                        observation_kind=record.observation_kind.value,
                        clock_domain_id=record.clock_domain_id,
                        generation=record.stream_generation,
                        revision=record.polling_revision,
                    )
                )
            if isinstance(record, StoredDecisionFrame):
                import json

                expected = tuple(json.loads(record.expected_json))
                admitted = tuple(json.loads(record.admitted_json))
                missing = tuple(json.loads(record.missing_json))
                self.capture.membership.append(
                    MembershipCapture(
                        frame_sequence=int(record.sequence),
                        expected=expected,
                        admitted=admitted,
                        missing=missing,
                        gap_id=record.gap_id,
                    )
                )
                if missing:
                    self.capture.gaps.append(record.gap_id or f"missing:{','.join(missing)}")
                if record.gap_id:
                    self.capture.gaps.append(record.gap_id)
        dropped = 0
        for record in records:
            outcome = self._production.enqueue_fixture(record)
            if outcome == "dropped_gap":
                dropped += 1
                self.capture.gaps.append(f"dropped:{record.symbol}:{record.sequence}")
        self._production.drain_wait()
        self.capture.committed_rows += len(records) - dropped
        for ref in self._production.stats.frame_refs:
            item = (ref.frame_sequence, ref.arrival_sequence, ref.instrument_id)
            if item not in self.capture.frame_refs:
                self.capture.frame_refs.append(item)
        if not self.capture.arrivals and not any(
            isinstance(item, StoredDecisionFrame) for item in records
        ):
            self.capture.unsupported_replay.append("quote rows without arrival/frame capture")
        return self.capture

    def close(self) -> None:
        self._production.close()


def report_unsupported_replay(capture: CollectionCapture) -> tuple[str, ...]:
    reasons = list(capture.unsupported_replay)
    if capture.committed_rows and not capture.arrivals:
        reasons.append("arrivals missing")
    if capture.committed_rows and not capture.membership:
        reasons.append("membership/frames missing")
    return tuple(reasons)
