"""Explicit Arrow schemas for Parquet datasets (no pa.table inference)."""

from __future__ import annotations

import pyarrow as pa

_STRING = pa.string()
_I64 = pa.int64()
_I32 = pa.int32()


def _f(name: str, typ: pa.DataType, nullable: bool = False) -> pa.Field:
    return pa.field(name, typ, nullable=nullable)


UNDERLYING_SCHEMA = pa.schema(
    [
        _f("schema_version", _I32),
        _f("producer_version", _STRING),
        _f("dataset", _STRING),
        _f("run_id", _STRING),
        _f("clock_domain_id", _STRING),
        _f("sequence", _I64),
        _f("session_date", _STRING),
        _f("symbol", _STRING),
        _f("instrument_id", _STRING),
        _f("source_ns", _I64),
        _f("request_ns", _I64, nullable=True),
        _f("receipt_ns", _I64),
        _f("available_ns", _I64),
        _f("cutoff_ns", _I64),
        _f("provider_as_of_ns", _I64, nullable=True),
        _f("stream_generation", _I64, nullable=True),
        _f("state_generation", _I64, nullable=True),
        _f("polling_revision", _I64, nullable=True),
        _f("bid", _STRING, nullable=True),
        _f("ask", _STRING, nullable=True),
        _f("bid_size", _I64, nullable=True),
        _f("ask_size", _I64, nullable=True),
        _f("observation_kind", _STRING),
        _f("provenance", _STRING),
        _f("trust_token", _STRING, nullable=True),
        _f("mono_delta_ns", _I64, nullable=True),
        _f("gap_id", _STRING, nullable=True),
    ]
)

OPTION_SCHEMA = pa.schema(
    list(UNDERLYING_SCHEMA)
    + [
        _f("underlying", _STRING),
        _f("right", _STRING),
        _f("strike", _STRING),
        _f("expiration_ns", _I64),
        _f("contract_multiplier", _I32, nullable=True),
        _f("exercise_style", _STRING, nullable=True),
        _f("settlement_type", _STRING, nullable=True),
        _f("terms_effective_ns", _I64, nullable=True),
    ]
)

OPTION_SCHEMA_V2 = pa.schema(
    list(OPTION_SCHEMA)
    + [
        _f("implied_volatility", _STRING, nullable=True),
        _f("delta", _STRING, nullable=True),
        _f("gamma", _STRING, nullable=True),
        _f("theta", _STRING, nullable=True),
        _f("vega", _STRING, nullable=True),
        _f("rho", _STRING, nullable=True),
        _f("volume", _STRING, nullable=True),
        _f("open_interest", _I64, nullable=True),
        _f("last", _STRING, nullable=True),
        _f("last_trade_ns", _I64, nullable=True),
    ]
)


def expected_schema_for(dataset: str, schema_version: int) -> pa.Schema | None:
    if dataset == "underlying_quotes":
        return UNDERLYING_SCHEMA
    if dataset == "option_quotes":
        return OPTION_SCHEMA_V2 if schema_version >= 2 else OPTION_SCHEMA
    if dataset == "candles":
        return CANDLE_SCHEMA
    if dataset == "decision_frames":
        return DECISION_FRAME_SCHEMA
    return None

CANDLE_SCHEMA = pa.schema(
    [
        _f("schema_version", _I32),
        _f("producer_version", _STRING),
        _f("dataset", _STRING),
        _f("run_id", _STRING),
        _f("clock_domain_id", _STRING),
        _f("sequence", _I64),
        _f("session_date", _STRING),
        _f("symbol", _STRING),
        _f("instrument_id", _STRING),
        _f("start_ns", _I64),
        _f("end_ns", _I64),
        _f("open", _STRING),
        _f("high", _STRING),
        _f("low", _STRING),
        _f("close", _STRING),
        _f("volume", _STRING),
        _f("revision", _I64),
        _f("availability_ns", _I64),
        _f("receipt_ns", _I64),
        _f("available_ns", _I64),
        _f("cutoff_ns", _I64),
        _f("provider_as_of_ns", _I64, nullable=True),
        _f("observation_kind", _STRING),
        _f("provenance", _STRING),
        _f("trust_token", _STRING, nullable=True),
        _f("gap_id", _STRING, nullable=True),
    ]
)

DECISION_FRAME_SCHEMA = pa.schema(
    [
        _f("schema_version", _I32),
        _f("producer_version", _STRING),
        _f("dataset", _STRING),
        _f("run_id", _STRING),
        _f("clock_domain_id", _STRING),
        _f("sequence", _I64),
        _f("session_date", _STRING),
        _f("symbol", _STRING),
        _f("instrument_id", _STRING),
        _f("frame_kind", _STRING),
        _f("cutoff_ns", _I64),
        _f("mono_ns", _I64),
        _f("clock_ok", pa.bool_()),
        _f("receipt_ns", _I64),
        _f("available_ns", _I64),
        _f("stream_generation", _I64, nullable=True),
        _f("state_generation", _I64, nullable=True),
        _f("gap_id", _STRING, nullable=True),
        _f("expected_json", _STRING),
        _f("admitted_json", _STRING),
        _f("missing_json", _STRING),
        _f("candle_refs_json", _STRING),
        _f("lost_before_json", _STRING),
        _f("storage_loss_json", _STRING),
        _f("attempted_so_far", _I64),
        _f("run_closed", pa.bool_()),
        _f("observation_kind", _STRING),
        _f("provenance", _STRING),
        _f("trust_token", _STRING, nullable=True),
    ]
)


def schemas_types_equal(actual: pa.Schema, expected: pa.Schema) -> bool:
    """Compare field names and types (nullability-tolerant on readers)."""
    if actual.names != expected.names:
        return False
    for name in expected.names:
        a = actual.field(name).type
        e = expected.field(name).type
        if a != e:
            return False
    return True
