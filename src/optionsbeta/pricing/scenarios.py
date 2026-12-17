"""Unweighted 3x3 joint spot/IV sensitivity scenarios from a complete forecast batch."""

from __future__ import annotations

import hashlib
from decimal import Decimal

from optionsbeta.intelligence.forecast_types import Forecast, TargetKind
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.types import JointScenario, StructuralDirectComparison

GRID = (Decimal("0.1"), Decimal("0.5"), Decimal("0.9"))
DEPENDENCE_MODEL_VERSION = "unweighted_marginal_cross_grid_v1"
ASSUMPTIONS_VERSION = "synthetic_sensitivity_v1"


def _quantile(forecast: Forecast, level: Decimal) -> Decimal:
    mapping = {Decimal(str(item)): value for item, value in zip(forecast.quantile_levels, forecast.quantile_values, strict=True)}
    if level not in mapping:
        raise PricingRejected("required quantile missing from forecast")
    value = mapping[level]
    if value <= 0:
        raise PricingRejected("scenario quantile is not positive")
    return value


def _select(
    forecasts: tuple[Forecast, ...],
    *,
    target: TargetKind,
    horizon_seconds: int,
    model_name: str,
    instrument_id: str,
) -> Forecast:
    matches = [
        item
        for item in forecasts
        if item.target_variable is target
        and item.horizon_seconds == horizon_seconds
        and item.model_name == model_name
        and item.instrument_id == instrument_id
    ]
    if len(matches) != 1:
        raise PricingRejected("complete batch is missing a unique scenario forecast")
    return matches[0]


def generate_joint_scenarios(
    forecasts: tuple[Forecast, ...],
    *,
    symbol: str,
    contract_id: str,
    kronos_model: str,
    chronos_model: str,
    horizon_seconds: int,
    max_scenarios: int = 9,
) -> tuple[JointScenario, ...]:
    spot = _select(
        forecasts,
        target=TargetKind.UNDERLYING_CLOSE,
        horizon_seconds=horizon_seconds,
        model_name=kronos_model,
        instrument_id=symbol,
    )
    iv = _select(
        forecasts,
        target=TargetKind.IMPLIED_VOLATILITY,
        horizon_seconds=horizon_seconds,
        model_name=chronos_model,
        instrument_id=contract_id,
    )
    if spot.target_timestamp_ns != iv.target_timestamp_ns:
        raise PricingRejected("spot and IV scenarios must share the actual target timestamp")
    if spot.contract_id != iv.contract_id:
        raise PricingRejected("spot and IV scenarios must share contract identity")
    scenarios: list[JointScenario] = []
    for spot_level in GRID:
        for iv_level in GRID:
            scenario_id = hashlib.sha256(
                f"{spot.forecast_id}|{iv.forecast_id}|{spot_level}|{iv_level}|{DEPENDENCE_MODEL_VERSION}".encode()
            ).hexdigest()
            scenarios.append(
                JointScenario(
                    scenario_id=scenario_id,
                    forecast_ids=(spot.forecast_id, iv.forecast_id),
                    as_of_ns=spot.input_cutoff_timestamp_ns,
                    target_timestamp_ns=spot.target_timestamp_ns,
                    horizon_seconds=horizon_seconds,
                    future_spot=_quantile(spot, spot_level),
                    future_iv=_quantile(iv, iv_level),
                    spot_quantile=spot_level,
                    iv_quantile=iv_level,
                    dependence_model_version=DEPENDENCE_MODEL_VERSION,
                    probability_weight=None,
                    assumptions_version=ASSUMPTIONS_VERSION,
                    synthetic=spot.synthetic and iv.synthetic,
                )
            )
    if len(scenarios) > max_scenarios:
        raise PricingRejected("scenario count exceeds bound")
    return tuple(scenarios)


def median_scenario(scenarios: tuple[JointScenario, ...]) -> JointScenario:
    matches = [
        item
        for item in scenarios
        if item.spot_quantile == Decimal("0.5") and item.iv_quantile == Decimal("0.5")
    ]
    if len(matches) != 1:
        raise PricingRejected("median spot/IV scenario missing")
    return matches[0]


def direct_comparison(
    forecasts: tuple[Forecast, ...],
    *,
    contract_id: str,
    chronos_model: str,
    horizon_seconds: int,
    scenario: JointScenario,
    structural: Decimal | None,
) -> StructuralDirectComparison:
    premium = _select(
        forecasts,
        target=TargetKind.OBSERVED_MID,
        horizon_seconds=horizon_seconds,
        model_name=chronos_model,
        instrument_id=contract_id,
    )
    if premium.target_timestamp_ns != scenario.target_timestamp_ns:
        raise PricingRejected("direct comparison must share the scenario target timestamp")
    return StructuralDirectComparison(
        instrument_id=contract_id,
        horizon_seconds=horizon_seconds,
        target_timestamp_ns=scenario.target_timestamp_ns,
        comparison_kind="median_spot_median_iv_scenario_v1",
        structural_scenario_id=scenario.scenario_id,
        direct_forecast_id=premium.forecast_id,
        structural_spot=scenario.future_spot,
        structural_iv=scenario.future_iv,
        structural_theoretical=structural,
        direct_chronos_premium=premium.predicted_point,
        averaged=False,
    )
