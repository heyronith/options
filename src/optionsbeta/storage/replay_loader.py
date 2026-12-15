"""Load committed Parquet observations into the existing EventBus replay engine."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Iterable

import pyarrow.parquet as pq

from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import EventBus
from optionsbeta.core.replay import ReplaySummary, replay_events
from optionsbeta.core.schemas import (
    DataQuality,
    EventEnvelope,
    EventType,
    UnderlyingQuote,
)
from optionsbeta.storage.manifest import ManifestStore
from optionsbeta.storage.records import (
    ObservationKind,
    StoredUnderlyingQuote,
    event_id_for,
    replay_sort_key,
)
from optionsbeta.storage.rights import Provenance, RightsFence, Sink


def _parse_decimal(value: object) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value))


def load_committed_underlying(
    root: Path,
    *,
    fence: RightsFence,
) -> list[StoredUnderlyingQuote]:
    paths = ManifestStore(root).committed_paths(dataset="underlying_quotes")
    records: list[StoredUnderlyingQuote] = []
    for path in paths:
        table = pq.ParquetFile(path).read()
        for row in table.to_pylist():
            provenance = Provenance(row["provenance"])
            fence.allow_persist(
                provenance,
                Sink.DERIVED,
                trust_token=row.get("trust_token"),
            )
            records.append(
                StoredUnderlyingQuote(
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
                    provider_as_of_ns=(
                        None
                        if row["provider_as_of_ns"] is None
                        else int(row["provider_as_of_ns"])
                    ),
                    stream_generation=(
                        None
                        if row["stream_generation"] is None
                        else int(row["stream_generation"])
                    ),
                    state_generation=(
                        None if row["state_generation"] is None else int(row["state_generation"])
                    ),
                    polling_revision=(
                        None if row["polling_revision"] is None else int(row["polling_revision"])
                    ),
                    bid=_parse_decimal(row["bid"]),
                    ask=_parse_decimal(row["ask"]),
                    bid_size=None if row["bid_size"] is None else int(row["bid_size"]),
                    ask_size=None if row["ask_size"] is None else int(row["ask_size"]),
                    observation_kind=ObservationKind(row["observation_kind"]),
                    provenance=provenance,
                    trust_token=row.get("trust_token"),
                    mono_delta_ns=(
                        None if row["mono_delta_ns"] is None else int(row["mono_delta_ns"])
                    ),
                    gap_id=row.get("gap_id"),
                )
            )
    records.sort(key=replay_sort_key)
    return records


def to_underlying_events(
    records: Iterable[StoredUnderlyingQuote],
) -> list[EventEnvelope[UnderlyingQuote]]:
    events: list[EventEnvelope[UnderlyingQuote]] = []
    for record in records:
        # Cross-domain mono deltas are rejected at validation time when negative;
        # replay uses availability ordering, never source_ns alone.
        quality = (
            DataQuality.SYNTHETIC
            if record.provenance is Provenance.TRUSTED_SYNTHETIC
            else DataQuality.PARTIAL
        )
        payload = UnderlyingQuote(
            symbol=record.symbol,
            timestamp_ns=record.source_ns,
            bid=record.bid,
            ask=record.ask,
            bid_size=record.bid_size,
            ask_size=record.ask_size,
            data_quality=quality,
        )
        events.append(
            EventEnvelope[UnderlyingQuote](
                event_id=event_id_for(record),
                event_type=EventType.UNDERLYING_QUOTE,
                schema_version=1,
                source=f"parquet-replay:{record.run_id}",
                source_timestamp_ns=record.source_ns,
                received_timestamp_ns=record.available_ns,
                sequence_number=record.sequence,
                payload=payload,
            )
        )
    return events


async def replay_committed_underlying(
    root: Path,
    *,
    fence: RightsFence,
    bus: EventBus,
    clock: ReplayClock,
) -> ReplaySummary:
    records = load_committed_underlying(root, fence=fence)
    events = to_underlying_events(records)
    return await replay_events(events, bus=bus, clock=clock)
