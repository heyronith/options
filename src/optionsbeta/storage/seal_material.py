"""Canonical seal payloads for trusted-synthetic records (trust_token excluded)."""

from __future__ import annotations

from typing import Any

from optionsbeta.storage.records import (
    StoredCandle,
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredRecord,
    StoredUnderlyingQuote,
    decimal_to_str,
)


def seal_material(record: StoredRecord) -> dict[str, Any]:
    """Rebuild the exact payload that must hash to ``record.trust_token``."""
    if isinstance(record, StoredDecisionFrame):
        return {
            "schema_version": record.schema_version,
            "producer_version": record.producer_version,
            "dataset": record.dataset,
            "run_id": record.run_id,
            "clock_domain_id": record.clock_domain_id,
            "sequence": record.sequence,
            "session_date": record.session_date,
            "symbol": record.symbol,
            "instrument_id": record.instrument_id,
            "frame_kind": record.frame_kind.value,
            "cutoff_ns": record.cutoff_ns,
            "mono_ns": record.mono_ns,
            "clock_ok": record.clock_ok,
            "receipt_ns": record.receipt_ns,
            "available_ns": record.available_ns,
            "stream_generation": record.stream_generation,
            "state_generation": record.state_generation,
            "gap_id": record.gap_id,
            "expected_json": record.expected_json,
            "admitted_json": record.admitted_json,
            "missing_json": record.missing_json,
            "candle_refs_json": record.candle_refs_json,
            "lost_before_json": record.lost_before_json,
            "storage_loss_json": record.storage_loss_json,
            "attempted_so_far": record.attempted_so_far,
            "run_closed": record.run_closed,
            "observation_kind": record.observation_kind.value,
            "provenance": record.provenance.value,
        }
    if isinstance(record, StoredCandle):
        return {
            "schema_version": record.schema_version,
            "producer_version": record.producer_version,
            "dataset": record.dataset,
            "run_id": record.run_id,
            "clock_domain_id": record.clock_domain_id,
            "sequence": record.sequence,
            "session_date": record.session_date,
            "symbol": record.symbol,
            "instrument_id": record.instrument_id,
            "start_ns": record.start_ns,
            "end_ns": record.end_ns,
            "open": decimal_to_str(record.open),
            "high": decimal_to_str(record.high),
            "low": decimal_to_str(record.low),
            "close": decimal_to_str(record.close),
            "volume": decimal_to_str(record.volume),
            "revision": record.revision,
            "availability_ns": record.availability_ns,
            "receipt_ns": record.receipt_ns,
            "available_ns": record.available_ns,
            "cutoff_ns": record.cutoff_ns,
            "provider_as_of_ns": record.provider_as_of_ns,
            "observation_kind": record.observation_kind.value,
            "provenance": record.provenance.value,
            "gap_id": record.gap_id,
        }
    base: dict[str, Any] = {
        "schema_version": record.schema_version,
        "producer_version": record.producer_version,
        "dataset": record.dataset,
        "run_id": record.run_id,
        "clock_domain_id": record.clock_domain_id,
        "sequence": record.sequence,
        "session_date": record.session_date,
        "symbol": record.symbol,
        "instrument_id": record.instrument_id,
        "source_ns": record.source_ns,
        "request_ns": record.request_ns,
        "receipt_ns": record.receipt_ns,
        "available_ns": record.available_ns,
        "cutoff_ns": record.cutoff_ns,
        "provider_as_of_ns": record.provider_as_of_ns,
        "stream_generation": record.stream_generation,
        "state_generation": record.state_generation,
        "polling_revision": record.polling_revision,
        "bid": decimal_to_str(record.bid),
        "ask": decimal_to_str(record.ask),
        "bid_size": record.bid_size,
        "ask_size": record.ask_size,
        "observation_kind": record.observation_kind.value,
        "provenance": record.provenance.value,
        "mono_delta_ns": record.mono_delta_ns,
        "gap_id": record.gap_id,
    }
    if isinstance(record, StoredOptionQuote):
        base.update(
            {
                "underlying": record.underlying,
                "right": record.right.value,
                "strike": decimal_to_str(record.strike),
                "expiration_ns": record.expiration_ns,
                "contract_multiplier": record.contract_multiplier,
                "exercise_style": record.exercise_style,
                "settlement_type": record.settlement_type,
                "terms_effective_ns": record.terms_effective_ns,
            }
        )
        if record.schema_version >= 2:
            base.update(
                {
                    "implied_volatility": decimal_to_str(record.implied_volatility),
                    "delta": decimal_to_str(record.delta),
                    "gamma": decimal_to_str(record.gamma),
                    "theta": decimal_to_str(record.theta),
                    "vega": decimal_to_str(record.vega),
                    "rho": decimal_to_str(record.rho),
                    "volume": decimal_to_str(record.volume),
                    "open_interest": record.open_interest,
                    "last": decimal_to_str(record.last),
                    "last_trade_ns": record.last_trade_ns,
                }
            )
        # Match producer material keys exactly (including nullables).
    elif not isinstance(record, StoredUnderlyingQuote):
        raise TypeError(f"unsupported record type: {type(record)!r}")
    return base
