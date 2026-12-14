from __future__ import annotations

from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError
from pydantic_core import PydanticSerializationError

from optionsbeta.core.schemas import (
    DataQuality,
    EventEnvelope,
    EventType,
    FeatureSnapshot,
    FeatureValue,
    OptionQuote,
    UnderlyingQuote,
)


def make_quote(**overrides) -> OptionQuote:
    values = {
        "instrument_id": "SIM-1",
        "symbol": "SIM-20261214-C-100",
        "timestamp_ns": 1_797_260_400_000_000_000,
        "bid": "1.00",
        "ask": "1.10",
        "data_quality": DataQuality.SYNTHETIC,
    }
    values.update(overrides)
    return OptionQuote.model_validate(values)


def test_option_quote_uses_exact_decimal_and_derived_non_executable_midpoint() -> None:
    quote = make_quote()

    assert quote.spread == Decimal("0.10")
    assert quote.quoted_midpoint == Decimal("1.05")
    assert quote.quoted_midpoint != quote.ask
    assert "never an executable price" in OptionQuote.quoted_midpoint.__doc__
    assert quote.data_quality is DataQuality.SYNTHETIC


def test_crossed_quote_and_float_money_are_rejected() -> None:
    with pytest.raises(ValidationError):
        make_quote(bid="1.11", ask="1.10")
    with pytest.raises(ValidationError):
        make_quote(bid=1.1)


def test_incomplete_quote_has_no_derived_spread_or_midpoint() -> None:
    quote = make_quote(bid=None, ask="1.10", data_quality=DataQuality.PARTIAL)
    assert quote.spread is None
    assert quote.quoted_midpoint is None


def test_event_envelope_payload_is_typed_and_immutable() -> None:
    quote = make_quote()
    event = EventEnvelope[OptionQuote](
        event_id=uuid4(),
        event_type=EventType.OPTION_QUOTE,
        schema_version=1,
        source="synthetic-test",
        source_timestamp_ns=quote.timestamp_ns,
        received_timestamp_ns=quote.timestamp_ns,
        payload=quote,
    )

    assert event.payload is quote
    with pytest.raises(ValidationError):
        event.payload = make_quote()


def test_event_type_payload_mismatch_and_unknown_schema_versions_are_rejected() -> None:
    quote = make_quote()
    timestamp = quote.timestamp_ns

    with pytest.raises(ValidationError, match="requires Candle payload"):
        EventEnvelope[OptionQuote](
            event_id=uuid4(),
            event_type=EventType.CANDLE,
            schema_version=1,
            source="synthetic-test",
            received_timestamp_ns=timestamp,
            payload=quote,
        )

    with pytest.raises(ValidationError, match="unsupported event schema version"):
        EventEnvelope[OptionQuote](
            event_id=uuid4(),
            event_type=EventType.OPTION_QUOTE,
            schema_version=2,
            source="synthetic-test",
            received_timestamp_ns=timestamp,
            payload=quote,
        )


def test_event_envelope_serialization_revalidates_contract_and_round_trips() -> None:
    quote = make_quote()
    event = EventEnvelope[OptionQuote](
        event_id=uuid4(),
        event_type=EventType.OPTION_QUOTE,
        schema_version=1,
        source="synthetic-test",
        source_timestamp_ns=quote.timestamp_ns,
        received_timestamp_ns=quote.timestamp_ns,
        payload=quote,
    )

    restored = EventEnvelope[OptionQuote].model_validate_json(event.model_dump_json())
    assert restored == event

    invalid_constructed_event = EventEnvelope[OptionQuote].model_construct(
        event_id=uuid4(),
        event_type=EventType.CANDLE,
        schema_version=1,
        source="synthetic-test",
        received_timestamp_ns=quote.timestamp_ns,
        payload=quote,
    )
    with pytest.raises(PydanticSerializationError, match="requires Candle payload"):
        invalid_constructed_event.model_dump_json()

    unsupported_constructed_event = EventEnvelope[OptionQuote].model_construct(
        event_id=uuid4(),
        event_type=EventType.OPTION_QUOTE,
        schema_version=7,
        source="synthetic-test",
        received_timestamp_ns=quote.timestamp_ns,
        payload=quote,
    )
    with pytest.raises(PydanticSerializationError, match="unsupported event schema version"):
        unsupported_constructed_event.model_dump_json()

    invalid_constructed_quote = OptionQuote.model_construct(
        instrument_id="SIM-INVALID",
        symbol="SIM-INVALID",
        timestamp_ns=quote.timestamp_ns,
        bid=Decimal("2.00"),
        ask=Decimal("1.00"),
        data_quality=DataQuality.SYNTHETIC,
    )
    invalid_payload_event = EventEnvelope[OptionQuote].model_construct(
        event_id=uuid4(),
        event_type=EventType.OPTION_QUOTE,
        schema_version=1,
        source="synthetic-test",
        received_timestamp_ns=quote.timestamp_ns,
        payload=invalid_constructed_quote,
    )
    with pytest.raises(PydanticSerializationError, match="ask must not be below bid"):
        invalid_payload_event.model_dump_json()

def test_schema_defaults_are_conservative_and_feature_missingness_is_explicit() -> None:
    underlying = UnderlyingQuote(symbol="SPY", timestamp_ns=1)
    assert underlying.data_quality is DataQuality.PARTIAL

    values = (
        FeatureValue(name="return_1m", value="0.001", unit="fraction"),
        FeatureValue(name="volume_delta", value=None, unit="shares"),
    )
    snapshot = FeatureSnapshot(
        snapshot_id=uuid4(),
        instrument_id="SPY",
        as_of_ns=1,
        feature_version="test-v1",
        values=values,
        missing_feature_names=("volume_delta",),
    )
    assert snapshot.missing_feature_names == ("volume_delta",)

    with pytest.raises(ValidationError, match="exactly match"):
        FeatureSnapshot(
            snapshot_id=uuid4(),
            instrument_id="SPY",
            as_of_ns=1,
            feature_version="test-v1",
            values=values,
            missing_feature_names=(),
        )
