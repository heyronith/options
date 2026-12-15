"""Versioned internal schemas. These are not Webull response models."""

from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Generic, TypeVar
from uuid import UUID

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    model_serializer,
    model_validator,
)


def _parse_decimal(value: object) -> Decimal:
    """Accept exact decimal inputs; reject binary floats and booleans."""
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, str):
        try:
            result = Decimal(value.strip())
        except InvalidOperation as exc:
            raise ValueError("value must be a finite decimal") from exc
    elif isinstance(value, int) and not isinstance(value, bool):
        result = Decimal(value)
    else:
        raise ValueError("decimal values must be strings, integers, or Decimal instances")
    if not result.is_finite():
        raise ValueError("decimal value must be finite")
    return result


DecimalValue = Annotated[Decimal, BeforeValidator(_parse_decimal)]
NonNegativeDecimal = Annotated[Decimal, BeforeValidator(_parse_decimal), Field(ge=Decimal("0"))]
PositiveDecimal = Annotated[Decimal, BeforeValidator(_parse_decimal), Field(gt=Decimal("0"))]
TimestampNs = Annotated[int, Field(strict=True, gt=0)]
NonNegativeInt = Annotated[int, Field(strict=True, ge=0)]


class ImmutableModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, validate_default=True)


class OptionRight(StrEnum):
    CALL = "CALL"
    PUT = "PUT"


class ExerciseStyle(StrEnum):
    AMERICAN = "AMERICAN"
    EUROPEAN = "EUROPEAN"


class SettlementType(StrEnum):
    PHYSICAL = "PHYSICAL"
    CASH = "CASH"


class DataQuality(StrEnum):
    COMPLETE_FIELDS = "complete_fields"
    PARTIAL = "partial"
    SYNTHETIC = "synthetic"


class EventType(StrEnum):
    UNDERLYING_QUOTE = "underlying_quote"
    OPTION_QUOTE = "option_quote"
    CANDLE = "candle"
    FEATURE_SNAPSHOT = "feature_snapshot"
    ACCOUNT_STATE = "account_state"


class UnderlyingQuote(ImmutableModel):
    symbol: str = Field(min_length=1)
    timestamp_ns: TimestampNs
    bid: NonNegativeDecimal | None = None
    ask: NonNegativeDecimal | None = None
    last: NonNegativeDecimal | None = None
    bid_size: NonNegativeInt | None = None
    ask_size: NonNegativeInt | None = None
    cumulative_volume: NonNegativeInt | None = None
    data_quality: DataQuality = DataQuality.PARTIAL

    @model_validator(mode="after")
    def validate_market(self) -> UnderlyingQuote:
        if self.bid is not None and self.ask is not None and self.ask < self.bid:
            raise ValueError("ask must not be below bid")
        return self


class EquityTerms(ImmutableModel):
    """Scheduled cutoffs and simple displayed quoting increments, not fill assumptions."""

    source_revision: str = Field(min_length=1)
    underlying_id: str = Field(min_length=1)
    clearing_method: str = Field(min_length=1)
    effective_ns: TimestampNs
    last_regular_ns: TimestampNs
    last_curb_ns: TimestampNs
    expiration_ns: TimestampNs
    low_tick: PositiveDecimal
    high_tick: PositiveDecimal
    threshold: PositiveDecimal

    @model_validator(mode="after")
    def validate_times(self) -> EquityTerms:
        if not self.effective_ns < self.last_regular_ns <= self.last_curb_ns < self.expiration_ns:
            raise ValueError("invalid contract clock")
        return self

    def increment(self, price: Decimal) -> Decimal:
        if not isinstance(price, Decimal) or not price.is_finite() or price < 0:
            raise ValueError("invalid premium")
        return self.low_tick if price < self.threshold else self.high_tick


class OptionContract(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    underlying: str = Field(min_length=1)
    option_symbol: str = Field(min_length=1)
    strike: PositiveDecimal
    expiration_timestamp_ns: TimestampNs
    right: OptionRight
    exercise_style: ExerciseStyle | None = None
    settlement_type: SettlementType | None = None
    contract_multiplier: int | None = Field(default=None, strict=True, gt=0)
    deliverable: str | None = None
    tick_size: PositiveDecimal | None = None
    tradable: bool | None = Field(default=None, strict=True)
    equity_terms: EquityTerms | None = None

    @property
    def decision_end_ns(self) -> int:
        return (
            self.equity_terms.last_regular_ns if self.equity_terms else self.expiration_timestamp_ns
        )

    @model_validator(mode="after")
    def consistent_terms(self) -> OptionContract:
        if self.equity_terms and (
            self.equity_terms.expiration_ns != self.expiration_timestamp_ns
            or self.tick_size is not None
        ):
            raise ValueError("inconsistent contract terms")
        return self


class OptionQuote(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    symbol: str = Field(min_length=1)
    timestamp_ns: TimestampNs
    bid: NonNegativeDecimal | None = None
    ask: NonNegativeDecimal | None = None
    last: NonNegativeDecimal | None = None
    bid_size: NonNegativeInt | None = None
    ask_size: NonNegativeInt | None = None
    volume: NonNegativeInt | None = None
    open_interest: NonNegativeInt | None = None
    implied_volatility: NonNegativeDecimal | None = None
    delta: DecimalValue | None = None
    gamma: NonNegativeDecimal | None = None
    theta: DecimalValue | None = None
    vega: NonNegativeDecimal | None = None
    rho: DecimalValue | None = None
    last_trade_timestamp_ns: TimestampNs | None = None
    data_quality: DataQuality = DataQuality.PARTIAL

    @model_validator(mode="after")
    def validate_market(self) -> OptionQuote:
        if self.bid is not None and self.ask is not None and self.ask < self.bid:
            raise ValueError("ask must not be below bid")
        if self.delta is not None and not Decimal("-1") <= self.delta <= Decimal("1"):
            raise ValueError("option delta must be between -1 and 1")
        return self

    @property
    def spread(self) -> Decimal | None:
        if self.bid is None or self.ask is None:
            return None
        return self.ask - self.bid

    @property
    def quoted_midpoint(self) -> Decimal | None:
        """Indicative displayed-quote midpoint; never an executable price."""
        if self.bid is None or self.ask is None:
            return None
        return (self.bid + self.ask) / Decimal("2")

    def age_ms(self, now_ns: int) -> Decimal:
        """Signed quote-change age from ``timestamp_ns`` (Webull ``quote_time``).

        This is last bid/ask change age, not observation retrieval freshness.
        Negative values indicate a future-dated quote-change timestamp.
        """
        return Decimal(now_ns - self.timestamp_ns) / Decimal(1_000_000)


class Candle(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    start_ns: TimestampNs
    end_ns: TimestampNs
    open: NonNegativeDecimal
    high: NonNegativeDecimal
    low: NonNegativeDecimal
    close: NonNegativeDecimal
    volume: NonNegativeDecimal
    amount: NonNegativeDecimal | None = None
    is_complete: bool = Field(strict=True)
    data_quality: DataQuality = DataQuality.PARTIAL

    @model_validator(mode="after")
    def validate_candle(self) -> Candle:
        if self.end_ns <= self.start_ns:
            raise ValueError("candle end_ns must be after start_ns")
        if self.high < max(self.open, self.close, self.low):
            raise ValueError("candle high must cover open, close, and low")
        if self.low > min(self.open, self.close, self.high):
            raise ValueError("candle low must cover open, close, and high")
        return self


class FeatureValue(ImmutableModel):
    name: str = Field(min_length=1)
    value: DecimalValue | None
    unit: str | None = None


class FeatureSnapshot(ImmutableModel):
    snapshot_id: UUID
    instrument_id: str = Field(min_length=1)
    as_of_ns: TimestampNs
    feature_version: str = Field(min_length=1)
    values: tuple[FeatureValue, ...]
    missing_feature_names: tuple[str, ...] = ()

    @model_validator(mode="after")
    def validate_unique_features(self) -> FeatureSnapshot:
        names = [item.name for item in self.values]
        if len(names) != len(set(names)):
            raise ValueError("feature names must be unique within a snapshot")
        if len(self.missing_feature_names) != len(set(self.missing_feature_names)):
            raise ValueError("missing feature names must be unique")
        missing = set(self.missing_feature_names)
        if missing - set(names):
            raise ValueError("missing feature names must appear in values")
        null_values = {item.name for item in self.values if item.value is None}
        if missing != null_values:
            raise ValueError("missing feature names must exactly match null feature values")
        return self


class AccountState(ImmutableModel):
    account_id: str = Field(min_length=1)
    account_type: str = Field(min_length=1)
    equity: NonNegativeDecimal
    settled_cash: NonNegativeDecimal | None = None
    unsettled_cash: NonNegativeDecimal | None = None
    options_buying_power: NonNegativeDecimal | None = None
    reserved_capital: NonNegativeDecimal = Decimal("0")
    realized_daily_pnl: DecimalValue = Decimal("0")
    unrealized_pnl: DecimalValue = Decimal("0")
    open_position_count: NonNegativeInt = 0
    last_reconciled_ns: TimestampNs
    trading_enabled: bool = False


PayloadT = TypeVar("PayloadT", bound=ImmutableModel)


EVENT_SCHEMA_VERSIONS: Mapping[EventType, int] = MappingProxyType(
    {
        EventType.UNDERLYING_QUOTE: 1,
        EventType.OPTION_QUOTE: 1,
        EventType.CANDLE: 1,
        EventType.FEATURE_SNAPSHOT: 1,
        EventType.ACCOUNT_STATE: 1,
    }
)
EVENT_PAYLOAD_TYPES: Mapping[EventType, type[ImmutableModel]] = MappingProxyType(
    {
        EventType.UNDERLYING_QUOTE: UnderlyingQuote,
        EventType.OPTION_QUOTE: OptionQuote,
        EventType.CANDLE: Candle,
        EventType.FEATURE_SNAPSHOT: FeatureSnapshot,
        EventType.ACCOUNT_STATE: AccountState,
    }
)


def _validate_event_contract(
    event_type: EventType,
    schema_version: int,
    payload: ImmutableModel,
    *,
    revalidate_payload: bool = False,
) -> None:
    """Enforce the v1 event registry at validation and serialization edges.

    A new event version must add an explicit supported-version entry and a
    migration/compatibility test before it is accepted. Unknown versions are
    never interpreted as the current schema.
    """
    supported_version = EVENT_SCHEMA_VERSIONS.get(event_type)
    if supported_version is None or schema_version != supported_version:
        raise ValueError("unsupported event schema version")
    expected_payload = EVENT_PAYLOAD_TYPES[event_type]
    if not isinstance(payload, expected_payload):
        raise ValueError(
            f"event type {event_type.value} requires {expected_payload.__name__} payload"
        )
    if revalidate_payload:
        # Revalidate a mapping snapshot rather than the model instance. Pydantic
        # otherwise trusts model_construct() objects at serialization boundaries.
        expected_payload.model_validate(payload.model_dump(mode="python"))


class EventEnvelope(ImmutableModel, Generic[PayloadT]):
    event_id: UUID
    event_type: EventType
    schema_version: int = Field(strict=True, ge=1)
    source: str = Field(min_length=1)
    source_timestamp_ns: TimestampNs | None = None
    received_timestamp_ns: TimestampNs
    sequence_number: NonNegativeInt | None = None
    payload: PayloadT

    @model_validator(mode="after")
    def validate_event_contract(self) -> EventEnvelope[PayloadT]:
        _validate_event_contract(self.event_type, self.schema_version, self.payload)
        return self

    @model_serializer(mode="wrap")
    def validate_before_serialization(self, handler):
        _validate_event_contract(
            self.event_type,
            self.schema_version,
            self.payload,
            revalidate_payload=True,
        )
        return handler(self)
