"""Simple no-change and historical-drift baselines. Not model substitutes."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import (
    Forecast,
    ForecastRequest,
    PointKind,
    TargetKind,
    forecast_identity,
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
                ),
                model_name=name,
                model_version="v1",
                model_revision="v1",
                instrument_id=instrument_id,
                contract_id=request.contract_id,
                target_variable=target,
                generated_timestamp_ns=generated_ns,
                input_cutoff_timestamp_ns=request.cutoff_ns,
                input_bar_end_ns=grid.input_bar_end_ns,
                target_timestamp_ns=grid.target_timestamp_ns,
                horizon_seconds=grid.horizon_seconds,
                predicted_mean=None,
                predicted_median=None,
                predicted_point=value,
                point_kind=PointKind.BASELINE,
                inference_latency_ms=Decimal("0"),
                valid_until_ns=request.cutoff_ns + grid.horizon_seconds * 1_000_000_000,
                input_digest=digest,
                device="cpu",
                synthetic=True,
            )
        )
    return outputs[0], outputs[1]


def underlying_closes(request: ForecastRequest) -> tuple[Decimal, ...]:
    return _closes(request)
