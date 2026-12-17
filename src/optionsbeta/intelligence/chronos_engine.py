"""Chronos adapters for IV and direct observed-mid premium. No text steering."""

from __future__ import annotations

import time
from decimal import Decimal

import pandas as pd

from optionsbeta.config import ForecastingConfig
from optionsbeta.intelligence.candidates import CHRONOS_CANDIDATES
from optionsbeta.intelligence.convert import finite_decimal
from optionsbeta.intelligence.device import resolve_device
from optionsbeta.intelligence.errors import ForecastRejected, ForecastUnavailable
from optionsbeta.intelligence.forecast_types import (
    Forecast,
    ForecastRequest,
    PointKind,
    QuantileKind,
    SeriesPoint,
    TargetKind,
    forecast_identity,
    forecast_limitations,
    policy_for_grids,
)
from optionsbeta.intelligence.horizons import HorizonGrid
from optionsbeta.intelligence.weights import pinned_weight_hashes, require_local_weights

QUANTILES = (0.1, 0.5, 0.9)


class ChronosEngine:
    def __init__(self, config: ForecastingConfig, *, models_root=None) -> None:
        candidate = CHRONOS_CANDIDATES.get(config.chronos_model)
        if candidate is None:
            raise ForecastRejected("unsupported Chronos candidate")
        self._candidate = candidate
        self._config = config
        self._device = resolve_device(config.chronos_inference_device())
        directories = require_local_weights(models_root, chronos_model=candidate.name)
        if candidate.family == "chronos-2":
            from chronos import Chronos2Pipeline

            self._pipeline = Chronos2Pipeline.from_pretrained(
                str(directories["chronos_model"]),
                device_map=self._device,
                local_files_only=True,
            )
        else:
            from chronos import Chronos3Pipeline

            self._pipeline = Chronos3Pipeline.from_pretrained(
                str(directories["chronos_model"]),
                device_map=self._device,
                local_files_only=True,
            )
        self._model_hash = pinned_weight_hashes()[candidate.hash_key]

    @property
    def device(self) -> str:
        return self._device

    @property
    def dtype(self) -> str:
        model = getattr(self._pipeline, "model", None)
        parameter = None if model is None else next(model.parameters(), None)
        return "unknown" if parameter is None else str(parameter.dtype).replace("torch.", "")

    def forecast_iv(
        self,
        request: ForecastRequest,
        grid: HorizonGrid,
        *,
        generated_ns: int,
        generated_mono_ns: int,
    ) -> Forecast:
        return self.forecast_iv_horizons(
            request,
            (grid,),
            generated_ns=generated_ns,
            generated_mono_ns=generated_mono_ns,
        )[0]

    def forecast_premium(
        self,
        request: ForecastRequest,
        grid: HorizonGrid,
        *,
        generated_ns: int,
        generated_mono_ns: int,
    ) -> Forecast:
        return self.forecast_premium_horizons(
            request,
            (grid,),
            generated_ns=generated_ns,
            generated_mono_ns=generated_mono_ns,
        )[0]

    def forecast_iv_horizons(
        self,
        request: ForecastRequest,
        grids: tuple[HorizonGrid, ...],
        *,
        generated_ns: int,
        generated_mono_ns: int,
    ) -> tuple[Forecast, ...]:
        if not request.iv_series:
            raise ForecastRejected("IV series unavailable; refusing to reconstruct IV")
        return self._forecast_series_horizons(
            request,
            grids,
            generated_ns=generated_ns,
            generated_mono_ns=generated_mono_ns,
            target=TargetKind.IMPLIED_VOLATILITY,
            points=request.iv_series,
            instrument_id=request.contract_id or request.symbol,
        )

    def forecast_premium_horizons(
        self,
        request: ForecastRequest,
        grids: tuple[HorizonGrid, ...],
        *,
        generated_ns: int,
        generated_mono_ns: int,
    ) -> tuple[Forecast, ...]:
        if not request.premium_series:
            raise ForecastRejected("observed mid series unavailable")
        return self._forecast_series_horizons(
            request,
            grids,
            generated_ns=generated_ns,
            generated_mono_ns=generated_mono_ns,
            target=TargetKind.OBSERVED_MID,
            points=request.premium_series,
            instrument_id=request.contract_id or request.symbol,
        )

    def _forecast_series_horizons(
        self,
        request: ForecastRequest,
        grids: tuple[HorizonGrid, ...],
        *,
        generated_ns: int,
        generated_mono_ns: int,
        target: TargetKind,
        points: tuple[SeriesPoint, ...],
        instrument_id: str,
    ) -> tuple[Forecast, ...]:
        if not grids:
            raise ForecastRejected("Chronos multi-horizon inference requires at least one grid")
        if len(points) < self._config.min_context_bars:
            raise ForecastRejected("insufficient option context")
        max_grid = max(grids, key=lambda item: item.prediction_length)
        frame = pd.DataFrame(
            {
                "item_id": [instrument_id] * len(points),
                # Chronos-3.0.0 normalize_df views datetime64 as int64. Timezone-aware
                # stamps become object arrays, so convert UTC nanoseconds to naive UTC.
                "timestamp": pd.to_datetime(
                    [p.timestamp_ns for p in points], unit="ns", utc=True
                ).tz_convert("UTC").tz_localize(None),
                "target": [float(p.value) for p in points],
            }
        )
        started = time.perf_counter_ns()
        predict_kwargs = {
            "prediction_length": max_grid.prediction_length,
            "quantile_levels": list(QUANTILES),
            "id_column": "item_id",
            "timestamp_column": "timestamp",
            "target": "target",
            "batch_size": 1,
            "freq": "min",
        }
        if self._candidate.family == "chronos-3":
            predict_kwargs["cross_learning"] = False
            predict_kwargs["text"] = None
        try:
            pred = self._pipeline.predict_df(frame, **predict_kwargs)
        except Exception as exc:
            raise ForecastUnavailable(
                f"{self._candidate.name} inference failed on {self._device}: {type(exc).__name__}: {exc}"
            ) from exc
        latency_ms = Decimal(time.perf_counter_ns() - started) / Decimal(1_000_000)
        if pred.empty:
            raise ForecastUnavailable(f"{self._candidate.name} returned no rows")
        if len(pred) != max_grid.prediction_length:
            raise ForecastUnavailable(f"{self._candidate.name} prediction length mismatch")
        if "item_id" in pred.columns and any(str(value) != instrument_id for value in pred["item_id"]):
            raise ForecastUnavailable(f"{self._candidate.name} item_id mismatch")
        stamps = tuple(_timestamp_ns(value) for value in pred["timestamp"])
        if stamps != max_grid.y_end_ns:
            raise ForecastUnavailable(f"{self._candidate.name} forecast timestamps mismatch")
        policy, max_path_length = policy_for_grids(tuple(grid.prediction_length for grid in grids))
        outputs: list[Forecast] = []
        for grid in grids:
            if grid.y_end_ns != max_grid.y_end_ns[: grid.prediction_length]:
                raise ForecastRejected("Chronos horizon grid is not a prefix of the max-horizon path")
            row = pred.iloc[grid.prediction_length - 1]
            if _timestamp_ns(row["timestamp"]) != grid.target_timestamp_ns:
                raise ForecastUnavailable(f"{self._candidate.name} extracted horizon timestamp mismatch")
            outputs.append(
                self._forecast_from_row(
                    request,
                    grid,
                    row,
                    target=target,
                    instrument_id=instrument_id,
                    latency_ms=latency_ms,
                    generated_ns=generated_ns,
                    generated_mono_ns=generated_mono_ns,
                    columns=pred.columns,
                    inference_policy=policy,
                    max_path_length=max_path_length,
                )
            )
        return tuple(outputs)

    def _forecast_from_row(
        self,
        request: ForecastRequest,
        grid: HorizonGrid,
        row: object,
        *,
        target: TargetKind,
        instrument_id: str,
        latency_ms: Decimal,
        generated_ns: int,
        generated_mono_ns: int,
        columns: object,
        inference_policy,
        max_path_length: int,
    ) -> Forecast:
        # Library maps `predictions` to the 0.5 quantile, not an arithmetic mean.
        median = finite_decimal(row["0.5"] if "0.5" in columns else row["predictions"])
        quantile_values = tuple(finite_decimal(row[str(level)]) for level in QUANTILES)
        if any(value < 0 for value in quantile_values) or median < 0:
            raise ForecastUnavailable(f"{self._candidate.name} produced a negative forecast")
        if not (quantile_values[0] <= quantile_values[1] <= quantile_values[2]):
            raise ForecastUnavailable(f"{self._candidate.name} quantile order invalid")
        digest = request.input_digest()
        return Forecast(
            forecast_id=forecast_identity(
                model_name=self._candidate.name,
                model_revision=self._candidate.revision,
                instrument_id=instrument_id,
                target=target,
                cutoff_ns=request.cutoff_ns,
                horizon_seconds=grid.horizon_seconds,
                input_digest=digest,
                seed=None,
                sample_count=None,
                model_hash=self._model_hash,
                device=self._device,
                target_timestamp_ns=grid.target_timestamp_ns,
                option_expiration_ns=request.option_expiration_ns,
                iv_unit=None if request.iv_unit is None else request.iv_unit.value,
                contract_id=request.contract_id,
                clock_domain=request.clock_domain,
                revision=request.revision,
                inference_policy=inference_policy,
                max_path_length=max_path_length,
            ),
            model_name=self._candidate.name,
            model_version=self._candidate.package_version,
            model_revision=self._candidate.revision,
            instrument_id=instrument_id,
            contract_id=request.contract_id,
            target_variable=target,
            generated_timestamp_ns=generated_ns,
            generated_mono_ns=generated_mono_ns,
            inference_policy=inference_policy,
            max_path_length=max_path_length,
            compute_timestamp_ns=generated_ns,
            compute_mono_ns=generated_mono_ns,
            input_cutoff_timestamp_ns=request.cutoff_ns,
            input_bar_end_ns=grid.input_bar_end_ns,
            target_timestamp_ns=grid.target_timestamp_ns,
            horizon_seconds=grid.horizon_seconds,
            elapsed_to_target_ns=grid.elapsed_to_target_ns,
            predicted_mean=None,
            predicted_median=median,
            predicted_point=median,
            point_kind=PointKind.QUANTILE_0_5,
            quantile_levels=tuple(Decimal(str(level)) for level in QUANTILES),
            quantile_values=quantile_values,
            quantile_kind=QuantileKind.MODEL_QUANTILE,
            inference_latency_ms=latency_ms,
            valid_until_ns=grid.target_timestamp_ns,
            valid_until_mono_ns=request.mono_ns + grid.elapsed_to_target_ns,
            input_digest=digest,
            device=self._device,
            model_weight_sha256=self._model_hash,
            option_expiration_ns=request.option_expiration_ns,
            iv_unit=request.iv_unit,
            synthetic=request.synthetic,
            limitations=forecast_limitations(synthetic=request.synthetic),
        )


def _timestamp_ns(value: object) -> int:
    stamp = pd.Timestamp(value)
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize("UTC")
    else:
        stamp = stamp.tz_convert("UTC")
    return int(stamp.value)
