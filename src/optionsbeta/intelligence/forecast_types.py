"""Versioned forecast schemas. Distribution fields stay nullable when unavailable."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from enum import StrEnum

from pydantic import Field, model_validator

from optionsbeta.core.schemas import (
    Candle,
    DecimalValue,
    ImmutableModel,
    NonNegativeDecimal,
    TimestampNs,
)


class FrozenCandle(ImmutableModel):
    candle: Candle
    received_ns: TimestampNs
    available_ns: TimestampNs
    generation: int = Field(strict=True, ge=0)


class TargetKind(StrEnum):
    UNDERLYING_CLOSE = "underlying_close"
    IMPLIED_VOLATILITY = "implied_volatility"
    OBSERVED_MID = "observed_mid_not_executable"


class PointKind(StrEnum):
    SAMPLE_MEAN = "sample_mean"
    QUANTILE_0_5 = "quantile_0_5"
    BASELINE = "baseline"


class QuantileKind(StrEnum):
    UNCALIBRATED_EMPIRICAL = "uncalibrated_empirical_sample_paths"
    MODEL_QUANTILE = "uncalibrated_model_quantile"


class AmountSource(StrEnum):
    OBSERVED = "observed"
    ADAPTER_PROXY = "adapter_proxy_volume_times_mean_ohlc"


class IvUnit(StrEnum):
    ANNUALIZED_DECIMAL = "annualized_decimal"


class SeriesPoint(ImmutableModel):
    timestamp_ns: TimestampNs
    available_ns: TimestampNs
    value: NonNegativeDecimal
    instrument_id: str = Field(min_length=1)
    contract_id: str | None = None


class ForecastRequest(ImmutableModel):
    request_id: str = Field(min_length=1)
    cutoff_ns: TimestampNs
    mono_ns: int = Field(strict=True, ge=0)
    generation: int = Field(strict=True, ge=0)
    stream_generation: int = Field(strict=True, ge=0)
    revision: int = Field(strict=True, ge=0)
    run_id: str = Field(min_length=1)
    symbol: str = Field(min_length=1)
    candles: tuple[FrozenCandle, ...]
    iv_series: tuple[SeriesPoint, ...] = ()
    premium_series: tuple[SeriesPoint, ...] = ()
    contract_id: str | None = None
    option_expiration_ns: TimestampNs | None = None
    iv_unit: IvUnit | None = None
    synthetic: bool = True
    known_future_covariates: tuple[str, ...] = ()

    @model_validator(mode="after")
    def synthetic_only_and_units(self) -> ForecastRequest:
        if not self.synthetic:
            raise ValueError("Phase 4 requests must be marked synthetic")
        if self.iv_series and self.iv_unit is not IvUnit.ANNUALIZED_DECIMAL:
            raise ValueError("IV series requires iv_unit=annualized_decimal")
        if (self.iv_series or self.premium_series) and not self.contract_id:
            raise ValueError("option series require contract identity")
        return self

    def input_digest(self) -> str:
        payload = {
            "cutoff_ns": self.cutoff_ns,
            "generation": self.generation,
            "stream_generation": self.stream_generation,
            "revision": self.revision,
            "run_id": self.run_id,
            "symbol": self.symbol,
            "contract_id": self.contract_id,
            "candles": [
                {
                    "start_ns": item.candle.start_ns,
                    "end_ns": item.candle.end_ns,
                    "open": str(item.candle.open),
                    "high": str(item.candle.high),
                    "low": str(item.candle.low),
                    "close": str(item.candle.close),
                    "volume": str(item.candle.volume),
                    "amount": None if item.candle.amount is None else str(item.candle.amount),
                    "available_ns": item.available_ns,
                    "generation": item.generation,
                }
                for item in self.candles
            ],
            "iv": [(p.timestamp_ns, p.available_ns, str(p.value), p.contract_id) for p in self.iv_series],
            "premium": [
                (p.timestamp_ns, p.available_ns, str(p.value), p.contract_id) for p in self.premium_series
            ],
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


class Forecast(ImmutableModel):
    forecast_id: str = Field(min_length=1)
    model_name: str = Field(min_length=1)
    model_version: str = Field(min_length=1)
    model_revision: str = Field(min_length=1)
    tokenizer_revision: str | None = None
    instrument_id: str = Field(min_length=1)
    contract_id: str | None = None
    target_variable: TargetKind
    generated_timestamp_ns: TimestampNs
    input_cutoff_timestamp_ns: TimestampNs
    input_bar_end_ns: TimestampNs
    target_timestamp_ns: TimestampNs
    horizon_seconds: int = Field(strict=True, gt=0)
    predicted_mean: DecimalValue | None = None
    predicted_median: DecimalValue | None = None
    predicted_point: DecimalValue | None = None
    point_kind: PointKind
    quantile_levels: tuple[DecimalValue, ...] = ()
    quantile_values: tuple[DecimalValue, ...] = ()
    quantile_kind: QuantileKind | None = None
    calibration_version: str | None = None
    inference_latency_ms: NonNegativeDecimal
    valid_until_ns: TimestampNs
    sample_count: int | None = Field(default=None, strict=True, ge=1)
    sampling_temperature: DecimalValue | None = None
    sampling_top_p: DecimalValue | None = None
    seed: int | None = Field(default=None, strict=True)
    input_digest: str = Field(min_length=64, max_length=64)
    device: str = Field(min_length=1)
    model_weight_sha256: str | None = Field(default=None, min_length=64, max_length=64)
    tokenizer_weight_sha256: str | None = Field(default=None, min_length=64, max_length=64)
    amount_source: AmountSource | None = None
    synthetic: bool = True
    limitations: tuple[str, ...] = (
        "synthetic engineering output",
        "not a calibrated signal",
        "not executable premium",
    )

    @model_validator(mode="after")
    def distribution_consistency(self) -> Forecast:
        if not self.synthetic:
            raise ValueError("Phase 4 forecasts must be marked synthetic")
        if self.calibration_version is not None:
            raise ValueError("calibration_version stays unset until permitted history exists")
        if bool(self.quantile_levels) != bool(self.quantile_values):
            raise ValueError("quantile levels and values must both be present or both empty")
        if len(self.quantile_levels) != len(self.quantile_values):
            raise ValueError("quantile levels and values length mismatch")
        if self.quantile_levels and self.quantile_kind is None:
            raise ValueError("quantile_kind required when quantiles are present")
        if self.predicted_median is not None and self.point_kind is PointKind.SAMPLE_MEAN:
            if Decimal("0.5") not in {Decimal(str(level)) for level in self.quantile_levels}:
                raise ValueError("sample-mean point forecasts need empirical 0.5 quantile for median")
        if self.target_timestamp_ns <= self.input_bar_end_ns:
            raise ValueError("target timestamp must be after the last input bar end")
        if self.valid_until_ns < self.input_cutoff_timestamp_ns:
            raise ValueError("valid_until cannot precede the input cutoff")
        return self


def forecast_identity(
    *,
    model_name: str,
    model_revision: str,
    instrument_id: str,
    target: TargetKind,
    cutoff_ns: int,
    horizon_seconds: int,
    input_digest: str,
    seed: int | None,
    sample_count: int | None,
) -> str:
    material = "|".join(
        [
            model_name,
            model_revision,
            instrument_id,
            target.value,
            str(cutoff_ns),
            str(horizon_seconds),
            input_digest,
            "" if seed is None else str(seed),
            "" if sample_count is None else str(sample_count),
        ]
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest()
