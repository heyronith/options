"""Versioned forecast schemas. Distribution fields stay nullable when unavailable."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from enum import StrEnum

from collections.abc import Sequence

from pydantic import Field, ValidationError, model_validator

from optionsbeta.core.schemas import (
    Candle,
    DataQuality,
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


class SeriesProvenance(StrEnum):
    TRUSTED_SYNTHETIC_FIXTURE = "trusted_synthetic_fixture"
    REAL_WEBULL_OBSERVATION = "real_webull_observation"
    GATED_TEST_DOUBLE = "gated_test_double"


REAL_SERIES_PROVENANCES = frozenset(
    {
        SeriesProvenance.REAL_WEBULL_OBSERVATION,
        SeriesProvenance.GATED_TEST_DOUBLE,
    }
)


class InferencePolicy(StrEnum):
    SINGLE_HORIZON = "single_horizon_v1"
    OPERATIONAL_MAX_PATH = "operational_max_path_v1"


class SeriesPoint(ImmutableModel):
    timestamp_ns: TimestampNs
    available_ns: TimestampNs
    value: NonNegativeDecimal
    instrument_id: str = Field(min_length=1)
    contract_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    provenance: SeriesProvenance

    @model_validator(mode="after")
    def trusted_availability(self) -> SeriesPoint:
        if self.available_ns < self.timestamp_ns:
            raise ValueError("series availability cannot precede the observation timestamp")
        if self.provenance not in {
            SeriesProvenance.TRUSTED_SYNTHETIC_FIXTURE,
            *REAL_SERIES_PROVENANCES,
        }:
            raise ValueError("series provenance is not an admitted forecast source")
        return self


def trusted_synthetic_fixture_series(
    *,
    run_id: str,
    contract_id: str,
    timestamps_ns: Sequence[int],
    available_ns: Sequence[int],
    values: Sequence[Decimal],
) -> tuple[SeriesPoint, ...]:
    """Normal freeze/enqueue constructor. Caller labels alone are not trusted."""
    if not run_id or not contract_id:
        raise ValueError("trusted fixture series require run and contract identity")
    if not (len(timestamps_ns) == len(available_ns) == len(values)):
        raise ValueError("trusted fixture series lengths must match")
    points = []
    for stamp, available, value in zip(timestamps_ns, available_ns, values, strict=True):
        if available < stamp:
            raise ValueError("series availability cannot precede the observation timestamp")
        points.append(
            SeriesPoint(
                timestamp_ns=stamp,
                available_ns=available,
                value=value,
                instrument_id=contract_id,
                contract_id=contract_id,
                run_id=run_id,
                provenance=SeriesProvenance.TRUSTED_SYNTHETIC_FIXTURE,
            )
        )
    return tuple(points)


def trusted_real_observation_series(
    *,
    run_id: str,
    contract_id: str,
    timestamps_ns: Sequence[int],
    available_ns: Sequence[int],
    values: Sequence[Decimal],
    provenance: SeriesProvenance,
) -> tuple[SeriesPoint, ...]:
    """Constructor for admitted real or gated-test series. Caller labels alone are not trusted."""
    if provenance not in REAL_SERIES_PROVENANCES:
        raise ValueError("real observation series require an admitted real provenance")
    if not run_id or not contract_id:
        raise ValueError("real observation series require run and contract identity")
    if not (len(timestamps_ns) == len(available_ns) == len(values)):
        raise ValueError("real observation series lengths must match")
    points = []
    for stamp, available, value in zip(timestamps_ns, available_ns, values, strict=True):
        if available < stamp:
            raise ValueError("series availability cannot precede the observation timestamp")
        points.append(
            SeriesPoint(
                timestamp_ns=stamp,
                available_ns=available,
                value=value,
                instrument_id=contract_id,
                contract_id=contract_id,
                run_id=run_id,
                provenance=provenance,
            )
        )
    return tuple(points)


def forecast_limitations(*, synthetic: bool) -> tuple[str, ...]:
    prefix = "synthetic engineering output" if synthetic else "real-observation engineering output"
    return (
        prefix,
        "not a calibrated signal",
        "not executable premium",
        "nominal bar horizon is not elapsed cutoff-to-target time",
    )


class ForecastRequest(ImmutableModel):
    request_id: str = Field(min_length=1)
    cutoff_ns: TimestampNs
    mono_ns: int = Field(strict=True, ge=0)
    generation: int = Field(strict=True, ge=0)
    stream_generation: int = Field(strict=True, ge=0)
    revision: int = Field(strict=True, ge=0)
    run_id: str = Field(min_length=1)
    clock_domain: str = Field(min_length=1)
    health_epoch: int = Field(strict=True, ge=0)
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
        if self.iv_series and self.iv_unit is not IvUnit.ANNUALIZED_DECIMAL:
            raise ValueError("IV series requires iv_unit=annualized_decimal")
        if (self.iv_series or self.premium_series) and not self.contract_id:
            raise ValueError("option series require contract identity")
        if (self.iv_series or self.premium_series) and self.option_expiration_ns is None:
            raise ValueError("option series require contract expiration")
        if self.option_expiration_ns is not None and self.cutoff_ns >= self.option_expiration_ns:
            raise ValueError("contract expired at or before the decision cutoff")
        for item in self.candles:
            if item.generation != self.generation:
                raise ValueError("candle generation must match the request generation")
            if self.synthetic and item.candle.data_quality is not DataQuality.SYNTHETIC:
                raise ValueError("synthetic forecast requests deny non-synthetic candles")
            if not self.synthetic and item.candle.data_quality is DataQuality.SYNTHETIC:
                raise ValueError("real forecast requests deny synthetic candles")
        for point in (*self.iv_series, *self.premium_series):
            if point.run_id != self.run_id:
                raise ValueError("series run identity must match the request run")
            if self.contract_id is not None and point.contract_id != self.contract_id:
                raise ValueError("series contract identity mismatch")
            if self.synthetic and point.provenance is not SeriesProvenance.TRUSTED_SYNTHETIC_FIXTURE:
                raise ValueError("synthetic forecast requests require trusted fixture series")
            if not self.synthetic and point.provenance not in REAL_SERIES_PROVENANCES:
                raise ValueError("real forecast requests require admitted real series")
        return self

    def input_digest(self) -> str:
        payload = {
            "cutoff_ns": self.cutoff_ns,
            "mono_ns": self.mono_ns,
            "generation": self.generation,
            "stream_generation": self.stream_generation,
            "revision": self.revision,
            "run_id": self.run_id,
            "clock_domain": self.clock_domain,
            "health_epoch": self.health_epoch,
            "symbol": self.symbol,
            "contract_id": self.contract_id,
            "option_expiration_ns": self.option_expiration_ns,
            "iv_unit": None if self.iv_unit is None else self.iv_unit.value,
            "candles": [
                {
                    "instrument_id": item.candle.instrument_id,
                    "start_ns": item.candle.start_ns,
                    "end_ns": item.candle.end_ns,
                    "open": str(item.candle.open),
                    "high": str(item.candle.high),
                    "low": str(item.candle.low),
                    "close": str(item.candle.close),
                    "volume": str(item.candle.volume),
                    "amount": None if item.candle.amount is None else str(item.candle.amount),
                    "data_quality": item.candle.data_quality.value,
                    "received_ns": item.received_ns,
                    "available_ns": item.available_ns,
                    "generation": item.generation,
                }
                for item in self.candles
            ],
            "iv": [
                (
                    p.timestamp_ns,
                    p.available_ns,
                    str(p.value),
                    p.instrument_id,
                    p.contract_id,
                    p.run_id,
                    p.provenance.value,
                )
                for p in self.iv_series
            ],
            "premium": [
                (
                    p.timestamp_ns,
                    p.available_ns,
                    str(p.value),
                    p.instrument_id,
                    p.contract_id,
                    p.run_id,
                    p.provenance.value,
                )
                for p in self.premium_series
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
    generated_mono_ns: int = Field(strict=True, ge=0)
    inference_policy: InferencePolicy
    max_path_length: int = Field(strict=True, ge=1)
    compute_timestamp_ns: TimestampNs
    compute_mono_ns: int = Field(strict=True, ge=0)
    reuse_timestamp_ns: TimestampNs | None = None
    reuse_mono_ns: int | None = Field(default=None, strict=True, ge=0)
    publication_timestamp_ns: TimestampNs | None = None
    publication_mono_ns: int | None = Field(default=None, strict=True, ge=0)
    input_cutoff_timestamp_ns: TimestampNs
    input_bar_end_ns: TimestampNs
    target_timestamp_ns: TimestampNs
    horizon_seconds: int = Field(strict=True, gt=0)
    elapsed_to_target_ns: int = Field(strict=True, gt=0)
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
    valid_until_mono_ns: int = Field(strict=True, ge=0)
    sample_count: int | None = Field(default=None, strict=True, ge=1)
    sampling_temperature: DecimalValue | None = None
    sampling_top_p: DecimalValue | None = None
    seed: int | None = Field(default=None, strict=True)
    input_digest: str = Field(min_length=64, max_length=64)
    device: str = Field(min_length=1)
    model_weight_sha256: str | None = Field(default=None, min_length=64, max_length=64)
    tokenizer_weight_sha256: str | None = Field(default=None, min_length=64, max_length=64)
    amount_source: AmountSource | None = None
    option_expiration_ns: TimestampNs | None = None
    iv_unit: IvUnit | None = None
    synthetic: bool = True
    limitations: tuple[str, ...] = (
        "synthetic engineering output",
        "not a calibrated signal",
        "not executable premium",
        "nominal bar horizon is not elapsed cutoff-to-target time",
    )

    @model_validator(mode="after")
    def distribution_consistency(self) -> Forecast:
        if not isinstance(self.synthetic, bool):
            raise ValueError("forecast synthetic flag must be boolean")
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
        if self.target_timestamp_ns <= self.input_cutoff_timestamp_ns:
            raise ValueError("elapsed target must remain after the decision cutoff")
        if self.valid_until_ns > self.target_timestamp_ns:
            raise ValueError("valid_until cannot extend past the target timestamp")
        if self.valid_until_ns < self.input_cutoff_timestamp_ns:
            raise ValueError("valid_until cannot precede the input cutoff")
        if self.elapsed_to_target_ns != self.target_timestamp_ns - self.input_cutoff_timestamp_ns:
            raise ValueError("elapsed_to_target_ns must equal target minus cutoff")
        if (self.reuse_timestamp_ns is None) != (self.reuse_mono_ns is None):
            raise ValueError("reuse timestamps must both be present or both absent")
        if (self.publication_timestamp_ns is None) != (self.publication_mono_ns is None):
            raise ValueError("publication timestamps must both be present or both absent")
        return self


def identity_policy_fields(
    *,
    inference_policy: InferencePolicy,
    max_path_length: int,
) -> tuple[str, str]:
    if max_path_length < 1:
        raise ValueError("max_path_length must be positive")
    return inference_policy.value, str(max_path_length)


def policy_for_grids(prediction_lengths: tuple[int, ...]) -> tuple[InferencePolicy, int]:
    if not prediction_lengths or any(length < 1 for length in prediction_lengths):
        raise ValueError("prediction lengths must be positive")
    max_path = max(prediction_lengths)
    if len(prediction_lengths) == 1:
        return InferencePolicy.SINGLE_HORIZON, max_path
    return InferencePolicy.OPERATIONAL_MAX_PATH, max_path


def operational_max_path_length(horizons_seconds: tuple[int, ...], interval_seconds: int) -> int:
    if interval_seconds <= 0 or not horizons_seconds:
        raise ValueError("operational max path requires horizons and interval")
    return max(horizons_seconds) // interval_seconds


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
    temperature: Decimal | None = None,
    top_p: Decimal | None = None,
    tokenizer_revision: str | None = None,
    model_hash: str | None = None,
    tokenizer_hash: str | None = None,
    device: str | None = None,
    target_timestamp_ns: int | None = None,
    option_expiration_ns: int | None = None,
    iv_unit: str | None = None,
    contract_id: str | None = None,
    clock_domain: str | None = None,
    revision: int | None = None,
    inference_policy: InferencePolicy | str,
    max_path_length: int,
) -> str:
    policy = inference_policy.value if isinstance(inference_policy, InferencePolicy) else str(inference_policy)
    policy_name, path = identity_policy_fields(
        inference_policy=InferencePolicy(policy),
        max_path_length=max_path_length,
    )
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
            "" if temperature is None else str(temperature),
            "" if top_p is None else str(top_p),
            tokenizer_revision or "",
            model_hash or "",
            tokenizer_hash or "",
            device or "",
            "" if target_timestamp_ns is None else str(target_timestamp_ns),
            "" if option_expiration_ns is None else str(option_expiration_ns),
            iv_unit or "",
            contract_id or "",
            clock_domain or "",
            "" if revision is None else str(revision),
            policy_name,
            path,
        ]
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def recompute_forecast_id(
    forecast: Forecast,
    *,
    clock_domain: str,
    revision: int,
) -> str:
    return forecast_identity(
        model_name=forecast.model_name,
        model_revision=forecast.model_revision,
        instrument_id=forecast.instrument_id,
        target=forecast.target_variable,
        cutoff_ns=forecast.input_cutoff_timestamp_ns,
        horizon_seconds=forecast.horizon_seconds,
        input_digest=forecast.input_digest,
        seed=forecast.seed,
        sample_count=forecast.sample_count,
        temperature=forecast.sampling_temperature,
        top_p=forecast.sampling_top_p,
        tokenizer_revision=forecast.tokenizer_revision,
        model_hash=forecast.model_weight_sha256,
        tokenizer_hash=forecast.tokenizer_weight_sha256,
        device=forecast.device,
        target_timestamp_ns=forecast.target_timestamp_ns,
        option_expiration_ns=forecast.option_expiration_ns,
        iv_unit=None if forecast.iv_unit is None else forecast.iv_unit.value,
        contract_id=forecast.contract_id,
        clock_domain=clock_domain,
        revision=revision,
        inference_policy=forecast.inference_policy,
        max_path_length=forecast.max_path_length,
    )


def apply_operational_policy(
    forecast: Forecast,
    request: ForecastRequest,
    *,
    max_path_length: int,
) -> Forecast:
    updated = forecast.model_copy(
        update={
            "inference_policy": InferencePolicy.OPERATIONAL_MAX_PATH,
            "max_path_length": max_path_length,
        }
    )
    return updated.model_copy(
        update={"forecast_id": recompute_forecast_id(updated, clock_domain=request.clock_domain, revision=request.revision)}
    )


def revalidate_request(request: ForecastRequest) -> ForecastRequest:
    """Force schema validation so model_copy cannot bypass worker checks."""
    try:
        return ForecastRequest.model_validate(request.model_dump())
    except ValidationError as exc:
        raise ValueError("forecast request failed revalidation") from exc


def require_trusted_fixture_request(request: ForecastRequest) -> ForecastRequest:
    """Normal freeze/enqueue path: only generated synthetic fixture series."""
    checked = revalidate_request(request)
    if not checked.synthetic:
        raise ValueError("non-synthetic forecast request denied")
    return checked


def require_real_observation_request(request: ForecastRequest) -> ForecastRequest:
    """Admitted real or gated-test request. Fixture series stay denied."""
    checked = revalidate_request(request)
    if checked.synthetic:
        raise ValueError("synthetic forecast request denied on the real observation path")
    if not checked.candles:
        raise ValueError("real observation request requires complete candles")
    return checked


def require_admitted_request(request: ForecastRequest) -> ForecastRequest:
    """Dispatch fixture and real admission without mixing provenances."""
    checked = revalidate_request(request)
    if checked.synthetic:
        return require_trusted_fixture_request(checked)
    return require_real_observation_request(checked)
