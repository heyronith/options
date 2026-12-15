"""Versioned analytical observation records for Parquet persistence and replay."""

from __future__ import annotations

from decimal import Decimal
from enum import StrEnum
from uuid import UUID

from pydantic import Field, model_validator

from optionsbeta.core.schemas import (
    DecimalValue,
    ImmutableModel,
    NonNegativeDecimal,
    NonNegativeInt,
    OptionRight,
    PositiveDecimal,
    TimestampNs,
)
from optionsbeta.storage.rights import Provenance


class ObservationKind(StrEnum):
    SOURCE_CHANGE = "source_change"
    REOBSERVATION = "reobservation"
    CANDLE = "candle"


class StoredUnderlyingQuote(ImmutableModel):
    schema_version: int = Field(default=1, strict=True, ge=1)
    producer_version: str = Field(min_length=1)
    dataset: str = Field(default="underlying_quotes", min_length=1)
    run_id: str = Field(min_length=1)
    clock_domain_id: str = Field(min_length=1)
    sequence: NonNegativeInt
    session_date: str = Field(min_length=10, max_length=10)
    symbol: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    source_ns: TimestampNs
    request_ns: TimestampNs | None = None
    receipt_ns: TimestampNs
    available_ns: TimestampNs
    cutoff_ns: TimestampNs
    provider_as_of_ns: TimestampNs | None = None
    stream_generation: NonNegativeInt | None = None
    state_generation: NonNegativeInt | None = None
    polling_revision: NonNegativeInt | None = None
    bid: NonNegativeDecimal | None = None
    ask: NonNegativeDecimal | None = None
    bid_size: NonNegativeInt | None = None
    ask_size: NonNegativeInt | None = None
    observation_kind: ObservationKind = ObservationKind.SOURCE_CHANGE
    provenance: Provenance
    trust_token: str | None = None
    mono_delta_ns: int | None = Field(default=None, strict=True)
    gap_id: str | None = None

    @model_validator(mode="after")
    def validate_order(self) -> StoredUnderlyingQuote:
        validate_snapshot_causality(
            request_ns=self.request_ns,
            receipt_ns=self.receipt_ns,
            available_ns=self.available_ns,
            cutoff_ns=self.cutoff_ns,
        )
        if self.bid is not None and self.ask is not None and self.ask < self.bid:
            raise ValueError("ask must not be below bid")
        if self.provenance is Provenance.TRUSTED_SYNTHETIC and not self.trust_token:
            raise ValueError("trusted_synthetic requires trust_token")
        if self.mono_delta_ns is not None and self.mono_delta_ns < 0:
            raise ValueError("mono_delta_ns must be non-negative within a clock domain")
        return self


class StoredOptionQuote(ImmutableModel):
    schema_version: int = Field(default=1, strict=True, ge=1)
    producer_version: str = Field(min_length=1)
    dataset: str = Field(default="option_quotes", min_length=1)
    run_id: str = Field(min_length=1)
    clock_domain_id: str = Field(min_length=1)
    sequence: NonNegativeInt
    session_date: str = Field(min_length=10, max_length=10)
    symbol: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    underlying: str = Field(min_length=1)
    right: OptionRight
    strike: PositiveDecimal
    expiration_ns: TimestampNs
    contract_multiplier: int | None = Field(default=None, strict=True, gt=0)
    exercise_style: str | None = None
    settlement_type: str | None = None
    terms_effective_ns: TimestampNs | None = None
    source_ns: TimestampNs
    request_ns: TimestampNs | None = None
    receipt_ns: TimestampNs
    available_ns: TimestampNs
    cutoff_ns: TimestampNs
    provider_as_of_ns: TimestampNs | None = None
    stream_generation: NonNegativeInt | None = None
    state_generation: NonNegativeInt | None = None
    polling_revision: NonNegativeInt | None = None
    bid: NonNegativeDecimal | None = None
    ask: NonNegativeDecimal | None = None
    bid_size: NonNegativeInt | None = None
    ask_size: NonNegativeInt | None = None
    observation_kind: ObservationKind = ObservationKind.SOURCE_CHANGE
    provenance: Provenance
    trust_token: str | None = None
    mono_delta_ns: int | None = Field(default=None, strict=True)
    gap_id: str | None = None

    @model_validator(mode="after")
    def validate_order(self) -> StoredOptionQuote:
        validate_snapshot_causality(
            request_ns=self.request_ns,
            receipt_ns=self.receipt_ns,
            available_ns=self.available_ns,
            cutoff_ns=self.cutoff_ns,
        )
        if self.terms_effective_ns is not None and self.terms_effective_ns > self.source_ns:
            raise ValueError("contract terms must be effective at or before source_ns")
        if self.bid is not None and self.ask is not None and self.ask < self.bid:
            raise ValueError("ask must not be below bid")
        if self.provenance is Provenance.TRUSTED_SYNTHETIC and not self.trust_token:
            raise ValueError("trusted_synthetic requires trust_token")
        if self.mono_delta_ns is not None and self.mono_delta_ns < 0:
            raise ValueError("mono_delta_ns must be non-negative within a clock domain")
        return self


class StoredCandle(ImmutableModel):
    schema_version: int = Field(default=1, strict=True, ge=1)
    producer_version: str = Field(min_length=1)
    dataset: str = Field(default="candles", min_length=1)
    run_id: str = Field(min_length=1)
    clock_domain_id: str = Field(min_length=1)
    sequence: NonNegativeInt
    session_date: str = Field(min_length=10, max_length=10)
    symbol: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    start_ns: TimestampNs
    end_ns: TimestampNs
    open: NonNegativeDecimal
    high: NonNegativeDecimal
    low: NonNegativeDecimal
    close: NonNegativeDecimal
    volume: NonNegativeDecimal
    revision: NonNegativeInt = 0
    availability_ns: TimestampNs
    receipt_ns: TimestampNs
    available_ns: TimestampNs
    cutoff_ns: TimestampNs
    provider_as_of_ns: TimestampNs | None = None
    observation_kind: ObservationKind = ObservationKind.CANDLE
    provenance: Provenance
    trust_token: str | None = None
    gap_id: str | None = None

    @model_validator(mode="after")
    def validate_candle(self) -> StoredCandle:
        if self.end_ns <= self.start_ns:
            raise ValueError("candle end_ns must be after start_ns")
        if self.availability_ns < self.end_ns:
            raise ValueError("candle availability_ns must be >= end_ns (complete interval)")
        if not (self.receipt_ns <= self.available_ns <= self.cutoff_ns):
            raise ValueError("candle receipt/available/cutoff causality violated")
        if self.provenance is Provenance.TRUSTED_SYNTHETIC and not self.trust_token:
            raise ValueError("trusted_synthetic requires trust_token")
        return self


StoredRecord = StoredUnderlyingQuote | StoredOptionQuote | StoredCandle


def validate_snapshot_causality(
    *,
    request_ns: int | None,
    receipt_ns: int,
    available_ns: int,
    cutoff_ns: int,
) -> None:
    if request_ns is not None and not (request_ns <= receipt_ns):
        raise ValueError("request_ns must be <= receipt_ns")
    if not (receipt_ns <= available_ns <= cutoff_ns):
        raise ValueError("receipt_ns <= available_ns <= cutoff_ns required")


def decimal_to_str(value: Decimal | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return format(Decimal(value), "f")
    return format(value, "f")


def replay_sort_key(record: StoredRecord) -> tuple[int, str, int, str]:
    """Total order for deterministic replay: availability, run, sequence, symbol."""
    return (record.available_ns, record.run_id, record.sequence, record.symbol)


_REPLAY_NAMESPACE = UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")


def event_id_for(record: StoredRecord) -> UUID:
    """Deterministic event id from stable identity fields (no invented market data)."""
    from uuid import uuid5

    material = (
        f"{record.dataset}|{record.run_id}|{record.sequence}|{record.symbol}|"
        f"{record.available_ns}|{record.observation_kind.value}"
    )
    return uuid5(_REPLAY_NAMESPACE, material)
