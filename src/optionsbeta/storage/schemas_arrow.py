"""Explicit Arrow schemas for Parquet datasets (no pa.table inference)."""

from __future__ import annotations

import pyarrow as pa

_STRING = pa.string()
_I64 = pa.int64()
_I32 = pa.int32()

UNDERLYING_SCHEMA = pa.schema(
    [
        ("schema_version", _I32),
        ("producer_version", _STRING),
        ("dataset", _STRING),
        ("run_id", _STRING),
        ("clock_domain_id", _STRING),
        ("sequence", _I64),
        ("session_date", _STRING),
        ("symbol", _STRING),
        ("instrument_id", _STRING),
        ("source_ns", _I64),
        ("request_ns", _I64),
        ("receipt_ns", _I64),
        ("available_ns", _I64),
        ("cutoff_ns", _I64),
        ("provider_as_of_ns", _I64),
        ("stream_generation", _I64),
        ("state_generation", _I64),
        ("polling_revision", _I64),
        ("bid", _STRING),
        ("ask", _STRING),
        ("bid_size", _I64),
        ("ask_size", _I64),
        ("observation_kind", _STRING),
        ("provenance", _STRING),
        ("trust_token", _STRING),
        ("mono_delta_ns", _I64),
        ("gap_id", _STRING),
    ]
)

OPTION_SCHEMA = pa.schema(
    list(UNDERLYING_SCHEMA)
    + [
        ("underlying", _STRING),
        ("right", _STRING),
        ("strike", _STRING),
        ("expiration_ns", _I64),
        ("contract_multiplier", _I32),
        ("exercise_style", _STRING),
        ("settlement_type", _STRING),
        ("terms_effective_ns", _I64),
    ]
)

CANDLE_SCHEMA = pa.schema(
    [
        ("schema_version", _I32),
        ("producer_version", _STRING),
        ("dataset", _STRING),
        ("run_id", _STRING),
        ("clock_domain_id", _STRING),
        ("sequence", _I64),
        ("session_date", _STRING),
        ("symbol", _STRING),
        ("instrument_id", _STRING),
        ("start_ns", _I64),
        ("end_ns", _I64),
        ("open", _STRING),
        ("high", _STRING),
        ("low", _STRING),
        ("close", _STRING),
        ("volume", _STRING),
        ("revision", _I64),
        ("availability_ns", _I64),
        ("receipt_ns", _I64),
        ("available_ns", _I64),
        ("cutoff_ns", _I64),
        ("provider_as_of_ns", _I64),
        ("observation_kind", _STRING),
        ("provenance", _STRING),
        ("trust_token", _STRING),
        ("gap_id", _STRING),
    ]
)
