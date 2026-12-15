"""Load committed Parquet observations with full temporal provenance for replay."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Iterator

import pyarrow.parquet as pq

from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import EventBus
from optionsbeta.core.replay import ReplaySummary, replay_events
from optionsbeta.core.schemas import (
    Candle,
    DataQuality,
    EventEnvelope,
    EventType,
    OptionQuote,
    UnderlyingQuote,
)
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.records import (
    ObservationKind,
    StoredCandle,
    StoredOptionQuote,
    StoredRecord,
    StoredUnderlyingQuote,
    event_id_for,
    replay_sort_key,
    validate_snapshot_causality,
)
from optionsbeta.storage.rights import Provenance, RightsFence, Sink


@dataclass(frozen=True, slots=True)
class ReplayObservation:
    """Full stored observation plus explicit replay availability (≠ receipt)."""

    record: StoredRecord
    replay_available_ns: int


def _parse_decimal(value: object) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value))


def _load_rows(path: Path) -> list[dict]:
    return pq.ParquetFile(path).read().to_pylist()


def load_committed(
    root: Path,
    *,
    fence: RightsFence,
    budgets_max_rows: int = 100_000,
) -> list[ReplayObservation]:
    publisher = LocalParquetPublisher(root, fence=fence)
    observations: list[ReplayObservation] = []
    for dataset, builder in (
        ("underlying_quotes", _row_to_underlying),
        ("option_quotes", _row_to_option),
        ("candles", _row_to_candle),
    ):
        for path in publisher.verified_paths(dataset=dataset):
            for row in _load_rows(path):
                if len(observations) >= budgets_max_rows:
                    raise ValueError("replay row budget exceeded")
                record = builder(row)
                fence.allow_persist(
                    record.provenance,
                    Sink.DERIVED,
                    trust_token=record.trust_token,
                )
                if isinstance(record, StoredCandle):
                    if record.availability_ns < record.end_ns:
                        raise ValueError("incomplete candle in committed dataset")
                else:
                    validate_snapshot_causality(
                        request_ns=record.request_ns,
                        receipt_ns=record.receipt_ns,
                        available_ns=record.available_ns,
                        cutoff_ns=record.cutoff_ns,
                    )
                observations.append(
                    ReplayObservation(record=record, replay_available_ns=record.available_ns)
                )
    observations.sort(
        key=lambda item: (
            item.replay_available_ns,
            item.record.run_id,
            item.record.sequence,
            item.record.symbol,
            item.record.dataset,
        )
    )
    # Deterministic identity: reject ambiguous tie-breaks with identical keys.
    seen: set[tuple] = set()
    for item in observations:
        key = (
            item.replay_available_ns,
            item.record.run_id,
            item.record.sequence,
            item.record.symbol,
            item.record.dataset,
        )
        if key in seen:
            raise ValueError(f"non-unique replay identity: {key}")
        seen.add(key)
    return observations


def _row_to_underlying(row: dict) -> StoredUnderlyingQuote:
    provenance = Provenance(row["provenance"])
    return StoredUnderlyingQuote(
        schema_version=int(row["schema_version"]),
        producer_version=str(row["producer_version"]),
        dataset=str(row["dataset"]),
        run_id=str(row["run_id"]),
        clock_domain_id=str(row["clock_domain_id"]),
        sequence=int(row["sequence"]),
        session_date=str(row["session_date"]),
        symbol=str(row["symbol"]),
        instrument_id=str(row["instrument_id"]),
        source_ns=int(row["source_ns"]),
        request_ns=None if row["request_ns"] is None else int(row["request_ns"]),
        receipt_ns=int(row["receipt_ns"]),
        available_ns=int(row["available_ns"]),
        cutoff_ns=int(row["cutoff_ns"]),
        provider_as_of_ns=None if row["provider_as_of_ns"] is None else int(row["provider_as_of_ns"]),
        stream_generation=None if row["stream_generation"] is None else int(row["stream_generation"]),
        state_generation=None if row["state_generation"] is None else int(row["state_generation"]),
        polling_revision=None if row["polling_revision"] is None else int(row["polling_revision"]),
        bid=_parse_decimal(row["bid"]),
        ask=_parse_decimal(row["ask"]),
        bid_size=None if row["bid_size"] is None else int(row["bid_size"]),
        ask_size=None if row["ask_size"] is None else int(row["ask_size"]),
        observation_kind=ObservationKind(row["observation_kind"]),
        provenance=provenance,
        trust_token=row.get("trust_token"),
        mono_delta_ns=None if row["mono_delta_ns"] is None else int(row["mono_delta_ns"]),
        gap_id=row.get("gap_id"),
    )


def _row_to_option(row: dict) -> StoredOptionQuote:
    base = _row_to_underlying(row)
    return StoredOptionQuote(
        **{
            **base.model_dump(),
            "underlying": str(row["underlying"]),
            "right": row["right"],
            "strike": row["strike"],
            "expiration_ns": int(row["expiration_ns"]),
            "contract_multiplier": int(row["contract_multiplier"]),
            "exercise_style": str(row["exercise_style"]),
            "settlement_type": str(row["settlement_type"]),
            "terms_effective_ns": int(row["terms_effective_ns"]),
            "dataset": "option_quotes",
        }
    )


def _row_to_candle(row: dict) -> StoredCandle:
    provenance = Provenance(row["provenance"])
    return StoredCandle(
        schema_version=int(row["schema_version"]),
        producer_version=str(row["producer_version"]),
        dataset=str(row["dataset"]),
        run_id=str(row["run_id"]),
        clock_domain_id=str(row["clock_domain_id"]),
        sequence=int(row["sequence"]),
        session_date=str(row["session_date"]),
        symbol=str(row["symbol"]),
        instrument_id=str(row["instrument_id"]),
        start_ns=int(row["start_ns"]),
        end_ns=int(row["end_ns"]),
        open=row["open"],
        high=row["high"],
        low=row["low"],
        close=row["close"],
        volume=row["volume"],
        revision=int(row["revision"]),
        availability_ns=int(row["availability_ns"]),
        receipt_ns=int(row["receipt_ns"]),
        available_ns=int(row["available_ns"]),
        cutoff_ns=int(row["cutoff_ns"]),
        provider_as_of_ns=None if row["provider_as_of_ns"] is None else int(row["provider_as_of_ns"]),
        observation_kind=ObservationKind(row["observation_kind"]),
        provenance=provenance,
        trust_token=row.get("trust_token"),
        gap_id=row.get("gap_id"),
    )


def to_bus_events(observations: list[ReplayObservation]) -> list[EventEnvelope]:
    """Map to EventEnvelope for the existing engine without inventing market fields.

    ``received_timestamp_ns`` is replay availability. Original receipt/request/cutoff
    remain on ``ReplayObservation.record`` for callers that need full provenance.
    """
    events: list[EventEnvelope] = []
    for item in observations:
        record = item.record
        quality = (
            DataQuality.SYNTHETIC
            if record.provenance is Provenance.TRUSTED_SYNTHETIC
            else DataQuality.PARTIAL
        )
        if isinstance(record, StoredUnderlyingQuote):
            payload: UnderlyingQuote | OptionQuote | Candle = UnderlyingQuote(
                symbol=record.symbol,
                timestamp_ns=record.source_ns,
                bid=record.bid,
                ask=record.ask,
                bid_size=record.bid_size,
                ask_size=record.ask_size,
                data_quality=quality,
            )
            event_type = EventType.UNDERLYING_QUOTE
        elif isinstance(record, StoredOptionQuote):
            payload = OptionQuote(
                instrument_id=record.instrument_id,
                symbol=record.symbol,
                timestamp_ns=record.source_ns,
                bid=record.bid,
                ask=record.ask,
                bid_size=record.bid_size,
                ask_size=record.ask_size,
                data_quality=quality,
            )
            event_type = EventType.OPTION_QUOTE
        else:
            payload = Candle(
                instrument_id=record.instrument_id,
                start_ns=record.start_ns,
                end_ns=record.end_ns,
                open=record.open,
                high=record.high,
                low=record.low,
                close=record.close,
                volume=record.volume,
                is_complete=True,
                data_quality=quality,
            )
            event_type = EventType.CANDLE
        events.append(
            EventEnvelope(
                event_id=event_id_for(record),
                event_type=event_type,
                schema_version=1,
                source=f"parquet-replay:{record.run_id}",
                source_timestamp_ns=record.source_ns
                if not isinstance(record, StoredCandle)
                else record.start_ns,
                received_timestamp_ns=item.replay_available_ns,
                sequence_number=record.sequence,
                payload=payload,
            )
        )
    return events


async def replay_committed(
    root: Path,
    *,
    fence: RightsFence,
    bus: EventBus,
    clock: ReplayClock,
    max_rows: int = 100_000,
) -> tuple[ReplaySummary, list[ReplayObservation]]:
    observations = load_committed(root, fence=fence, budgets_max_rows=max_rows)
    events = to_bus_events(observations)
    summary = await replay_events(events, bus=bus, clock=clock)
    return summary, observations


# Backward-compatible alias used by earlier tests.
async def replay_committed_underlying(
    root: Path,
    *,
    fence: RightsFence,
    bus: EventBus,
    clock: ReplayClock,
) -> ReplaySummary:
    summary, _ = await replay_committed(root, fence=fence, bus=bus, clock=clock)
    return summary
