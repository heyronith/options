"""Load committed Parquet observations with full temporal provenance for replay."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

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
from optionsbeta.storage.reader import LocalCommittedReader
from optionsbeta.storage.records import (
    FrameKind,
    ObservationKind,
    StoredCandle,
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredRecord,
    StoredUnderlyingQuote,
    event_id_for,
    validate_snapshot_causality,
)
from optionsbeta.storage.rights import Provenance, RightsFence, Sink
from optionsbeta.storage.seal_material import seal_material


@dataclass(frozen=True, slots=True)
class ReplayObservation:
    """Full stored observation plus explicit replay availability (≠ receipt)."""

    record: StoredRecord
    replay_available_ns: int


@dataclass(frozen=True, slots=True)
class ProvenanceAwareEvent:
    """Bus event plus original provenance fields for decision-time consumers."""

    envelope: EventEnvelope
    observation: ReplayObservation

    @property
    def receipt_ns(self) -> int:
        return self.observation.record.receipt_ns

    @property
    def request_ns(self) -> int | None:
        record = self.observation.record
        if isinstance(record, StoredCandle):
            return None
        return record.request_ns

    @property
    def cutoff_ns(self) -> int:
        return self.observation.record.cutoff_ns

    @property
    def provenance(self) -> Provenance:
        return self.observation.record.provenance


def _parse_decimal(value: object) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value))


def _load_rows(path: Path) -> list[dict]:
    return pq.ParquetFile(path).read().to_pylist()


def _count_rows(path: Path) -> int:
    return int(pq.ParquetFile(path).metadata.num_rows)


def replay_available_for(record: StoredRecord) -> int:
    """Decision-time availability: never before candle completeness."""
    if isinstance(record, StoredCandle):
        value = max(record.available_ns, record.availability_ns, record.end_ns)
        if value < record.end_ns:
            raise ValueError("candle replay availability precedes end_ns")
        return value
    if isinstance(record, StoredDecisionFrame):
        return record.available_ns
    return record.available_ns


def load_committed(
    root: Path,
    *,
    fence: RightsFence,
    budgets_max_rows: int = 100_000,
) -> list[ReplayObservation]:
    reader = LocalCommittedReader(root, fence=fence)
    # Bound before materialization using parquet footers only.
    planned = 0
    path_plan: list[tuple[str, Path]] = []
    for dataset in ("underlying_quotes", "option_quotes", "candles", "decision_frames"):
        for path in reader.verified_paths(dataset=dataset):
            planned += _count_rows(path)
            if planned > budgets_max_rows:
                raise ValueError("replay row budget exceeded before materialization")
            path_plan.append((dataset, path))

    builders = {
        "underlying_quotes": _row_to_underlying,
        "option_quotes": _row_to_option,
        "candles": _row_to_candle,
        "decision_frames": _row_to_decision_frame,
    }
    observations: list[ReplayObservation] = []
    for dataset, path in path_plan:
        builder = builders[dataset]
        for row in _load_rows(path):
            record = builder(row)
            from optionsbeta.storage.rights import feed_for_record

            fence.allow_persist(
                record.provenance,
                Sink.DERIVED,
                trust_token=record.trust_token,
                payload=seal_material(record),
                session_date=record.session_date,
                dataset=record.dataset,
                feed=feed_for_record(record),
            )
            if isinstance(record, StoredCandle):
                if record.availability_ns < record.end_ns:
                    raise ValueError("incomplete candle in committed dataset")
            elif isinstance(record, StoredDecisionFrame):
                if not (record.receipt_ns <= record.available_ns <= record.cutoff_ns):
                    raise ValueError("decision frame causality violated")
            else:
                validate_snapshot_causality(
                    request_ns=record.request_ns,
                    receipt_ns=record.receipt_ns,
                    available_ns=record.available_ns,
                    cutoff_ns=record.cutoff_ns,
                )
            observations.append(
                ReplayObservation(
                    record=record,
                    replay_available_ns=replay_available_for(record),
                )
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
            "contract_multiplier": (
                None if row["contract_multiplier"] is None else int(row["contract_multiplier"])
            ),
            "exercise_style": row.get("exercise_style"),
            "settlement_type": row.get("settlement_type"),
            "terms_effective_ns": (
                None if row["terms_effective_ns"] is None else int(row["terms_effective_ns"])
            ),
            "dataset": "option_quotes",
            "implied_volatility": _parse_decimal(row.get("implied_volatility")),
            "delta": _parse_decimal(row.get("delta")),
            "gamma": _parse_decimal(row.get("gamma")),
            "theta": _parse_decimal(row.get("theta")),
            "vega": _parse_decimal(row.get("vega")),
            "rho": _parse_decimal(row.get("rho")),
            "volume": _parse_decimal(row.get("volume")),
            "open_interest": None if row.get("open_interest") is None else int(row["open_interest"]),
            "last": _parse_decimal(row.get("last")),
            "last_trade_ns": None if row.get("last_trade_ns") is None else int(row["last_trade_ns"]),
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


def _row_to_decision_frame(row: dict) -> StoredDecisionFrame:
    provenance = Provenance(row["provenance"])
    return StoredDecisionFrame(
        schema_version=int(row["schema_version"]),
        producer_version=str(row["producer_version"]),
        dataset=str(row["dataset"]),
        run_id=str(row["run_id"]),
        clock_domain_id=str(row["clock_domain_id"]),
        sequence=int(row["sequence"]),
        session_date=str(row["session_date"]),
        symbol=str(row["symbol"]),
        instrument_id=str(row["instrument_id"]),
        frame_kind=FrameKind(str(row["frame_kind"])),
        cutoff_ns=int(row["cutoff_ns"]),
        mono_ns=int(row["mono_ns"]),
        clock_ok=bool(row["clock_ok"]),
        receipt_ns=int(row["receipt_ns"]),
        available_ns=int(row["available_ns"]),
        stream_generation=(
            None if row["stream_generation"] is None else int(row["stream_generation"])
        ),
        state_generation=(
            None if row["state_generation"] is None else int(row["state_generation"])
        ),
        gap_id=row.get("gap_id"),
        expected_json=str(row["expected_json"]),
        admitted_json=str(row["admitted_json"]),
        missing_json=str(row["missing_json"]),
        candle_refs_json=str(row["candle_refs_json"]),
        lost_before_json=str(row.get("lost_before_json") or "[]"),
        storage_loss_json=str(row.get("storage_loss_json") or "[]"),
        attempted_so_far=int(row.get("attempted_so_far") or 0),
        run_closed=bool(row.get("run_closed") or False),
        observation_kind=ObservationKind.DECISION_FRAME,
        provenance=provenance,
        trust_token=row.get("trust_token"),
    )


def to_provenance_events(observations: list[ReplayObservation]) -> list[ProvenanceAwareEvent]:
    """Map observations to bus envelopes without inventing market fields.

    ``received_timestamp_ns`` on the envelope is **replay availability** (clock
    barrier). Original receipt/request/cutoff remain on ``ProvenanceAwareEvent``.
    """
    out: list[ProvenanceAwareEvent] = []
    for item in observations:
        record = item.record
        # Decision frames are reconstructed via decision_replay, not bus envelopes.
        if isinstance(record, StoredDecisionFrame):
            continue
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
            source_ts = record.source_ns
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
            source_ts = record.source_ns
        elif isinstance(record, StoredCandle):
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
            source_ts = record.start_ns
        else:
            raise TypeError(f"unsupported observation record: {type(record)!r}")
        envelope = EventEnvelope(
            event_id=event_id_for(record),
            event_type=event_type,
            schema_version=1,
            source=f"parquet-replay:{record.run_id}:{record.provenance.value}",
            source_timestamp_ns=source_ts,
            received_timestamp_ns=item.replay_available_ns,
            sequence_number=record.sequence,
            payload=payload,
        )
        out.append(ProvenanceAwareEvent(envelope=envelope, observation=item))
    return out


def to_bus_events(observations: list[ReplayObservation]) -> list[EventEnvelope]:
    return [item.envelope for item in to_provenance_events(observations)]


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


async def replay_committed_underlying(
    root: Path,
    *,
    fence: RightsFence,
    bus: EventBus,
    clock: ReplayClock,
) -> ReplaySummary:
    summary, _ = await replay_committed(root, fence=fence, bus=bus, clock=clock)
    return summary
