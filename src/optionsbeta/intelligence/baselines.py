"""Simple no-change and historical-drift baselines. Not model substitutes."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import (
    Forecast,
    ForecastRequest,
    PointKind,
    InferencePolicy,
    TargetKind,
    forecast_identity,
    forecast_limitations,
)
from optionsbeta.intelligence.horizons import HorizonGrid


def _closes(request: ForecastRequest) -> tuple[Decimal, ...]:
    return tuple(item.candle.close for item in request.candles)


def no_change_value(values: tuple[Decimal, ...]) -> Decimal:
    if not values:
        raise ForecastRejected("baseline requires history")
    return values[-1]


def drift_value(values: tuple[Decimal, ...], prediction_length: int) -> Decimal:
    if len(values) < 2:
        raise ForecastRejected("drift baseline requires at least two observations")
    deltas = tuple(values[i] - values[i - 1] for i in range(1, len(values)))
    mean_delta = sum(deltas, Decimal("0")) / Decimal(len(deltas))
    result = values[-1] + (mean_delta * Decimal(prediction_length))
    if result < 0:
        raise ForecastRejected("drift baseline produced a negative value")
    return result


def baseline_forecasts(
    request: ForecastRequest,
    grid: HorizonGrid,
    *,
    target: TargetKind,
    values: tuple[Decimal, ...],
    generated_ns: int,
    generated_mono_ns: int,
    instrument_id: str,
) -> tuple[Forecast, Forecast]:
    digest = request.input_digest()
    outputs = []
    for name, value in (
        ("baseline-no-change", no_change_value(values)),
        ("baseline-drift", drift_value(values, grid.prediction_length)),
    ):
        outputs.append(
            Forecast(
                forecast_id=forecast_identity(
                    model_name=name,
                    model_revision="v1",
                    instrument_id=instrument_id,
                    target=target,
                    cutoff_ns=request.cutoff_ns,
                    horizon_seconds=grid.horizon_seconds,
                    input_digest=digest,
                    seed=None,
                    sample_count=None,
                    device="cpu",
                    target_timestamp_ns=grid.target_timestamp_ns,
                    option_expiration_ns=request.option_expiration_ns,
                    iv_unit=None if request.iv_unit is None else request.iv_unit.value,
                    contract_id=request.contract_id,
                    clock_domain=request.clock_domain,
                    revision=request.revision,
                    inference_policy=InferencePolicy.SINGLE_HORIZON,
                    max_path_length=grid.prediction_length,
                ),
                model_name=name,
                model_version="v1",
                model_revision="v1",
                instrument_id=instrument_id,
                contract_id=request.contract_id,
                target_variable=target,
                generated_timestamp_ns=generated_ns,
                generated_mono_ns=generated_mono_ns,
                inference_policy=InferencePolicy.SINGLE_HORIZON,
                max_path_length=grid.prediction_length,
                compute_timestamp_ns=generated_ns,
                compute_mono_ns=generated_mono_ns,
                input_cutoff_timestamp_ns=request.cutoff_ns,
                input_bar_end_ns=grid.input_bar_end_ns,
                target_timestamp_ns=grid.target_timestamp_ns,
                horizon_seconds=grid.horizon_seconds,
                elapsed_to_target_ns=grid.elapsed_to_target_ns,
                predicted_mean=None,
                predicted_median=None,
                predicted_point=value,
                point_kind=PointKind.BASELINE,
                inference_latency_ms=Decimal("0"),
                valid_until_ns=grid.target_timestamp_ns,
                valid_until_mono_ns=request.mono_ns + grid.elapsed_to_target_ns,
                input_digest=digest,
                device="cpu",
                option_expiration_ns=request.option_expiration_ns,
                iv_unit=request.iv_unit,
                synthetic=request.synthetic,
                limitations=forecast_limitations(synthetic=request.synthetic),
            )
        )
    return outputs[0], outputs[1]


def underlying_closes(request: ForecastRequest) -> tuple[Decimal, ...]:
    return _closes(request)
