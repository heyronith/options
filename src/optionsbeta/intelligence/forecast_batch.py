"""Complete operational forecast batches. Pricing may not read a partial registry."""

from __future__ import annotations

from optionsbeta.config import ForecastingConfig
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import (
    Forecast,
    ForecastRequest,
    InferencePolicy,
    TargetKind,
    operational_max_path_length,
)


def expected_operational_keys(
    config: ForecastingConfig,
    request: ForecastRequest,
    *,
    kronos: bool,
    chronos: bool,
) -> tuple[tuple[str, TargetKind, int, str], ...]:
    keys: list[tuple[str, TargetKind, int, str]] = []
    for horizon in config.horizons_seconds:
        for name in ("baseline-no-change", "baseline-drift"):
            keys.append((name, TargetKind.UNDERLYING_CLOSE, horizon, request.symbol))
        if kronos:
            keys.append((config.kronos_model, TargetKind.UNDERLYING_CLOSE, horizon, request.symbol))
        if request.iv_series:
            instrument = request.contract_id or request.symbol
            for name in ("baseline-no-change", "baseline-drift"):
                keys.append((name, TargetKind.IMPLIED_VOLATILITY, horizon, instrument))
            if chronos:
                keys.append((config.chronos_model, TargetKind.IMPLIED_VOLATILITY, horizon, instrument))
        if request.premium_series:
            instrument = request.contract_id or request.symbol
            for name in ("baseline-no-change", "baseline-drift"):
                keys.append((name, TargetKind.OBSERVED_MID, horizon, instrument))
            if chronos:
                keys.append((config.chronos_model, TargetKind.OBSERVED_MID, horizon, instrument))
    return tuple(keys)


def forecast_key(forecast: Forecast) -> tuple[str, TargetKind, int, str]:
    return (forecast.model_name, forecast.target_variable, forecast.horizon_seconds, forecast.instrument_id)


def require_complete_operational_batch(
    forecasts: tuple[Forecast, ...],
    request: ForecastRequest,
    config: ForecastingConfig,
    *,
    kronos: bool,
    chronos: bool,
) -> tuple[Forecast, ...]:
    expected = set(expected_operational_keys(config, request, kronos=kronos, chronos=chronos))
    observed = [forecast_key(item) for item in forecasts]
    if len(observed) != len(set(observed)):
        raise ForecastRejected("duplicate forecast records in operational batch")
    if set(observed) != expected:
        raise ForecastRejected("operational batch is incomplete")
    max_path = operational_max_path_length(config.horizons_seconds, config.candle_interval_seconds)
    digest = request.input_digest()
    policies = {(item.inference_policy, item.max_path_length) for item in forecasts}
    if policies != {(InferencePolicy.OPERATIONAL_MAX_PATH, max_path)}:
        raise ForecastRejected("mixed or non-operational inference policy")
    for item in forecasts:
        if item.input_digest != digest:
            raise ForecastRejected("operational batch digest mismatch")
        if item.input_cutoff_timestamp_ns != request.cutoff_ns:
            raise ForecastRejected("operational batch cutoff mismatch")
        if item.contract_id != request.contract_id:
            raise ForecastRejected("operational batch contract mismatch")
        if item.option_expiration_ns != request.option_expiration_ns:
            raise ForecastRejected("operational batch expiration mismatch")
    return forecasts
