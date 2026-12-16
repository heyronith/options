"""Final pricing publication identity against the revalidated forecast records."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.intelligence.forecast_types import (
    Forecast,
    ForecastRequest,
    InferencePolicy,
    TargetKind,
    operational_max_path_length,
)
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.scenarios import _quantile
from optionsbeta.pricing.types import PricingBatch

_MEDIAN = Decimal("0.5")


def _unique_forecast(
    forecasts: tuple[Forecast, ...],
    *,
    model_name: str,
    target: TargetKind,
    horizon_seconds: int,
    instrument_id: str,
    contract_id: str,
) -> Forecast:
    matches = [
        item
        for item in forecasts
        if item.model_name == model_name
        and item.target_variable is target
        and item.horizon_seconds == horizon_seconds
        and item.instrument_id == instrument_id
        and item.contract_id == contract_id
    ]
    if len(matches) != 1:
        raise PricingRejected("publication forecast identity is missing or duplicated")
    return matches[0]


def require_publication_request_binding(
    batch: PricingBatch,
    request: ForecastRequest,
    forecasts: tuple[Forecast, ...],
    *,
    kronos_model: str,
    chronos_model: str,
    horizons_seconds: tuple[int, ...],
    candle_interval_seconds: int,
) -> None:
    """Bind batch policy metadata to the revalidated request and operational config."""
    if batch.request_id != request.request_id:
        raise PricingRejected("pricing batch request identity does not match the revalidated request")
    if batch.request_digest != request.input_digest():
        raise PricingRejected("pricing batch request digest does not match the revalidated request")
    if batch.cutoff_ns != request.cutoff_ns or batch.request_mono_ns != request.mono_ns:
        raise PricingRejected("pricing batch clocks do not match the revalidated request")
    if batch.underlying_id != request.symbol:
        raise PricingRejected("pricing batch underlying does not match the revalidated request")
    if request.contract_id is not None and batch.contract_id != request.contract_id:
        raise PricingRejected("pricing batch contract does not match the revalidated request")
    max_path = operational_max_path_length(horizons_seconds, candle_interval_seconds)
    if batch.inference_policy is not InferencePolicy.OPERATIONAL_MAX_PATH:
        raise PricingRejected("pricing batch inference policy does not match the operational request policy")
    if batch.max_path_length != max_path:
        raise PricingRejected("pricing batch max path length does not match the operational request policy")
    if batch.kronos_model != kronos_model or batch.chronos_model != chronos_model:
        raise PricingRejected("pricing batch model identity does not match the operational forecast policy")
    if batch.scenarios and batch.expected_horizons != tuple(horizons_seconds):
        raise PricingRejected("pricing batch expected horizons do not match the operational request policy")
    for item in forecasts:
        if item.input_digest != request.input_digest():
            raise PricingRejected("revalidated forecast digest does not match the request")
        if item.inference_policy is not batch.inference_policy or item.max_path_length != batch.max_path_length:
            raise PricingRejected("revalidated forecast policy does not match the pricing batch")
        if item.horizon_seconds not in horizons_seconds:
            raise PricingRejected("revalidated forecast horizon is outside the operational request policy")


def require_publication_forecast_identity(
    batch: PricingBatch,
    forecasts: tuple[Forecast, ...],
) -> None:
    actual_ids = tuple(item.forecast_id for item in forecasts)
    if actual_ids != batch.forecast_ids:
        raise PricingRejected("forecast batch changed before pricing publication")
    if not batch.scenarios:
        return
    if not batch.expected_horizons:
        raise PricingRejected("valid scenario batch requires the expected horizon set")
    if {item.horizon_seconds for item in batch.scenarios} != set(batch.expected_horizons):
        raise PricingRejected("scenario horizon set does not match the expected forecast horizons")
    by_id = {item.forecast_id: item for item in forecasts}
    if len(by_id) != len(forecasts):
        raise PricingRejected("publication forecast identity is missing or duplicated")
    for horizon in batch.expected_horizons:
        spot = _unique_forecast(
            forecasts,
            model_name=batch.kronos_model,
            target=TargetKind.UNDERLYING_CLOSE,
            horizon_seconds=horizon,
            instrument_id=batch.underlying_id,
            contract_id=batch.contract_id,
        )
        iv = _unique_forecast(
            forecasts,
            model_name=batch.chronos_model,
            target=TargetKind.IMPLIED_VOLATILITY,
            horizon_seconds=horizon,
            instrument_id=batch.contract_id,
            contract_id=batch.contract_id,
        )
        premium = _unique_forecast(
            forecasts,
            model_name=batch.chronos_model,
            target=TargetKind.OBSERVED_MID,
            horizon_seconds=horizon,
            instrument_id=batch.contract_id,
            contract_id=batch.contract_id,
        )
        if spot.target_timestamp_ns != iv.target_timestamp_ns or spot.target_timestamp_ns != premium.target_timestamp_ns:
            raise PricingRejected("scenario source forecasts must share the actual target timestamp")
        horizon_scenarios = [item for item in batch.scenarios if item.horizon_seconds == horizon]
        for scenario in horizon_scenarios:
            if scenario.forecast_ids != (spot.forecast_id, iv.forecast_id):
                raise PricingRejected("scenario source forecast IDs do not match Kronos spot and Chronos IV")
            if scenario.target_timestamp_ns != spot.target_timestamp_ns:
                raise PricingRejected("scenario target does not match the source forecast target")
            if scenario.as_of_ns != spot.input_cutoff_timestamp_ns:
                raise PricingRejected("scenario as-of does not match the source forecast cutoff")
            if scenario.future_spot != _quantile(spot, scenario.spot_quantile):
                raise PricingRejected("scenario spot does not match the source Kronos quantile")
            if scenario.future_iv != _quantile(iv, scenario.iv_quantile):
                raise PricingRejected("scenario IV does not match the source Chronos quantile")
            for forecast_id in scenario.forecast_ids:
                if forecast_id not in by_id:
                    raise PricingRejected("scenario source forecast IDs do not match Kronos spot and Chronos IV")
        comparisons = [item for item in batch.comparisons if item.horizon_seconds == horizon]
        if len(comparisons) != 1:
            raise PricingRejected("publication requires one direct comparison per expected horizon")
        comparison = comparisons[0]
        if comparison.direct_forecast_id != premium.forecast_id:
            raise PricingRejected("comparison direct forecast identity is not the Chronos observed-mid record")
        if comparison.instrument_id != batch.contract_id:
            raise PricingRejected("comparison contract identity mismatch")
        if comparison.target_timestamp_ns != premium.target_timestamp_ns:
            raise PricingRejected("comparison target does not match the direct forecast target")
        if comparison.direct_chronos_premium != premium.predicted_point:
            raise PricingRejected("comparison direct premium does not match the Chronos observed-mid forecast")
        if comparison.structural_spot != _quantile(spot, _MEDIAN):
            raise PricingRejected("comparison structural spot does not match the source Kronos median")
        if comparison.structural_iv != _quantile(iv, _MEDIAN):
            raise PricingRejected("comparison structural IV does not match the source Chronos median")
