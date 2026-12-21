"""Pricing consumes only a coherent complete operational forecast batch."""

from __future__ import annotations

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.core.decision_timing import computation_age_limit_ms
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_batch import (
    expected_operational_keys,
    forecast_key,
    require_complete_operational_batch,
)
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_types import (
    Forecast,
    ForecastRequest,
    InferencePolicy,
    operational_max_path_length,
)
from optionsbeta.pricing.errors import PricingRejected


def take_complete_forecast_batch(
    registry: ForecastRegistry,
    request: ForecastRequest,
    *,
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    kronos: bool,
    chronos: bool,
    now_ns: int,
    now_mono_ns: int,
) -> tuple[Forecast, ...]:
    max_path = operational_max_path_length(
        forecasting.horizons_seconds, forecasting.candle_interval_seconds
    )
    snapshot = registry.snapshot(now_ns=now_ns, now_mono_ns=now_mono_ns)
    digest_records = tuple(item for item in snapshot if item.input_digest == request.input_digest())
    keys = [forecast_key(item) for item in digest_records]
    if len(keys) != len(set(keys)):
        raise PricingRejected("partial or duplicate registry read")
    expected_keys = set(expected_operational_keys(forecasting, request, kronos=kronos, chronos=chronos))
    if set(keys) != expected_keys:
        raise PricingRejected("operational batch is incomplete")
    try:
        require_complete_operational_batch(
            digest_records,
            request,
            forecasting,
            kronos=kronos,
            chronos=chronos,
        )
        complete = registry.complete_batch(
            request,
            tuple(item.forecast_id for item in digest_records),
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            request_max_age_ms=min(
                computation_age_limit_ms(forecasting),
                computation_age_limit_ms(pricing),
            ),
            inference_policy=InferencePolicy.OPERATIONAL_MAX_PATH,
            max_path_length=max_path,
        )
        require_complete_operational_batch(
            complete,
            request,
            forecasting,
            kronos=kronos,
            chronos=chronos,
        )
        return complete
    except ForecastRejected as exc:
        raise PricingRejected(str(exc)) from exc
