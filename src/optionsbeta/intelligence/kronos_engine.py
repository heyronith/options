"""Kronos adapters. Does not use upstream silent missing-value fills."""

from __future__ import annotations

import time
from decimal import Decimal

import numpy as np
import pandas as pd
import torch

from optionsbeta.config import ForecastingConfig
from optionsbeta.intelligence.convert import finite_decimal
from optionsbeta.intelligence.device import resolve_device
from optionsbeta.intelligence.errors import ForecastRejected, ForecastUnavailable
from optionsbeta.intelligence.forecast_types import (
    AmountSource,
    Forecast,
    ForecastRequest,
    PointKind,
    QuantileKind,
    TargetKind,
    forecast_identity,
    forecast_limitations,
    policy_for_grids,
)
from optionsbeta.intelligence.horizons import HorizonGrid
from optionsbeta.intelligence.candidates import KRONOS_CANDIDATES
from optionsbeta.intelligence.weights import load_pins, pinned_weight_hashes, require_local_weights
from optionsbeta.intelligence.vendor.kronos import Kronos, KronosPredictor, KronosTokenizer
from optionsbeta.intelligence.vendor.kronos.kronos import auto_regressive_inference, calc_time_stamps

SOURCE_COMMIT = "67b630e67f6a18c9e9be918d9b4337c960db1e9a"
QUANTILES = (Decimal("0.1"), Decimal("0.5"), Decimal("0.9"))


class KronosEngine:
    def __init__(self, config: ForecastingConfig, *, models_root=None) -> None:
        candidate = KRONOS_CANDIDATES.get(config.kronos_model)
        if candidate is None:
            raise ForecastRejected("unsupported Kronos candidate")
        self._candidate = candidate
        self._config = config
        self._device = resolve_device(config.kronos_inference_device())
        directories = require_local_weights(models_root, kronos_model=candidate.name)
        self._tokenizer = KronosTokenizer.from_pretrained(
            str(directories["kronos_tokenizer"]),
            local_files_only=True,
        )
        self._model = Kronos.from_pretrained(
            str(directories["kronos_model"]),
            local_files_only=True,
        )
        self._predictor = KronosPredictor(
            self._model,
            self._tokenizer,
            device=self._device,
            max_context=min(config.context_bars, candidate.max_context),
        )
        self._pins = load_pins()
        hashes = pinned_weight_hashes()
        self._model_hash = hashes[candidate.model_hash_key]
        self._tokenizer_hash = hashes[candidate.tokenizer_hash_key]

    @property
    def device(self) -> str:
        return self._device

    @property
    def dtype(self) -> str:
        parameter = next(self._model.parameters(), None)
        return "unknown" if parameter is None else str(parameter.dtype).replace("torch.", "")

    def forecast(
        self,
        request: ForecastRequest,
        grid: HorizonGrid,
        *,
        generated_ns: int,
        generated_mono_ns: int,
    ) -> Forecast:
        return self.forecast_horizons(
            request,
            (grid,),
            generated_ns=generated_ns,
            generated_mono_ns=generated_mono_ns,
        )[0]

    def forecast_horizons(
        self,
        request: ForecastRequest,
        grids: tuple[HorizonGrid, ...],
        *,
        generated_ns: int,
        generated_mono_ns: int,
    ) -> tuple[Forecast, ...]:
        if not grids:
            raise ForecastRejected("Kronos multi-horizon inference requires at least one grid")
        max_grid = max(grids, key=lambda item: item.prediction_length)
        frame, amount_source = _prepare_frame(
            request, allow_amount_proxy=self._config.allow_amount_proxy
        )
        x_timestamp = pd.to_datetime(
            [item.candle.start_ns for item in request.candles], unit="ns", utc=True
        ).tz_convert("America/New_York")
        y_timestamp = pd.to_datetime(
            [stamp - 60_000_000_000 for stamp in max_grid.y_end_ns], unit="ns", utc=True
        ).tz_convert("America/New_York")
        started = time.perf_counter_ns()
        samples = _sample_paths(
            self._predictor,
            frame,
            x_timestamp,
            y_timestamp,
            pred_len=max_grid.prediction_length,
            temperature=float(self._config.kronos_temperature),
            top_p=float(self._config.kronos_top_p),
            sample_count=self._config.sample_count,
            seed=self._config.seed,
        )
        latency_ms = Decimal(time.perf_counter_ns() - started) / Decimal(1_000_000)
        if samples.shape[1] != max_grid.prediction_length:
            raise ForecastUnavailable("Kronos prediction length mismatch")
        policy, max_path_length = policy_for_grids(tuple(grid.prediction_length for grid in grids))
        outputs: list[Forecast] = []
        for grid in grids:
            if grid.y_end_ns != max_grid.y_end_ns[: grid.prediction_length]:
                raise ForecastRejected("Kronos horizon grid is not a prefix of the max-horizon path")
            close_paths = samples[:, grid.prediction_length - 1, 3]
            outputs.append(
                self._forecast_from_close_paths(
                    request,
                    grid,
                    close_paths,
                    amount_source=amount_source,
                    latency_ms=latency_ms,
                    generated_ns=generated_ns,
                    generated_mono_ns=generated_mono_ns,
                    inference_policy=policy,
                    max_path_length=max_path_length,
                )
            )
        return tuple(outputs)

    def _forecast_from_close_paths(
        self,
        request: ForecastRequest,
        grid: HorizonGrid,
        close_paths: np.ndarray,
        *,
        amount_source: AmountSource,
        latency_ms: Decimal,
        generated_ns: int,
        generated_mono_ns: int,
        inference_policy,
        max_path_length: int,
    ) -> Forecast:
        if not np.isfinite(close_paths).all():
            raise ForecastUnavailable("Kronos produced non-finite close samples")
        if np.any(close_paths < 0):
            raise ForecastUnavailable("Kronos produced a negative close sample")
        sample_mean = finite_decimal(float(np.mean(close_paths)))
        digest = request.input_digest()
        quantile_values: tuple[Decimal, ...] = ()
        quantile_levels: tuple[Decimal, ...] = ()
        median = None
        kind = None
        if self._config.sample_count >= 2:
            quantile_levels = QUANTILES
            quantile_values = tuple(
                finite_decimal(float(np.quantile(close_paths, float(level)))) for level in QUANTILES
            )
            median = quantile_values[1]
            kind = QuantileKind.UNCALIBRATED_EMPIRICAL
            if not (quantile_values[0] <= quantile_values[1] <= quantile_values[2]):
                raise ForecastUnavailable("Kronos quantile order invalid")
        return Forecast(
            forecast_id=forecast_identity(
                model_name=self._candidate.name,
                model_revision=self._candidate.model_revision,
                instrument_id=request.symbol,
                target=TargetKind.UNDERLYING_CLOSE,
                cutoff_ns=request.cutoff_ns,
                horizon_seconds=grid.horizon_seconds,
                input_digest=digest,
                seed=self._config.seed,
                sample_count=self._config.sample_count,
                temperature=Decimal(str(self._config.kronos_temperature)),
                top_p=Decimal(str(self._config.kronos_top_p)),
                tokenizer_revision=self._candidate.tokenizer_revision,
                model_hash=self._model_hash,
                tokenizer_hash=self._tokenizer_hash,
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
            model_version=SOURCE_COMMIT,
            model_revision=self._candidate.model_revision,
            tokenizer_revision=self._candidate.tokenizer_revision,
            instrument_id=request.symbol,
            target_variable=TargetKind.UNDERLYING_CLOSE,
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
            predicted_mean=sample_mean,
            predicted_median=median,
            predicted_point=sample_mean,
            point_kind=PointKind.SAMPLE_MEAN,
            quantile_levels=quantile_levels,
            quantile_values=quantile_values,
            quantile_kind=kind,
            inference_latency_ms=latency_ms,
            valid_until_ns=grid.target_timestamp_ns,
            valid_until_mono_ns=request.mono_ns + grid.elapsed_to_target_ns,
            sample_count=self._config.sample_count,
            sampling_temperature=Decimal(str(self._config.kronos_temperature)),
            sampling_top_p=Decimal(str(self._config.kronos_top_p)),
            seed=self._config.seed,
            input_digest=digest,
            device=self._device,
            model_weight_sha256=self._model_hash,
            tokenizer_weight_sha256=self._tokenizer_hash,
            amount_source=amount_source,
            option_expiration_ns=request.option_expiration_ns,
            iv_unit=request.iv_unit,
            synthetic=request.synthetic,
            limitations=forecast_limitations(synthetic=request.synthetic),
        )


def _prepare_frame(request: ForecastRequest, *, allow_amount_proxy: bool) -> tuple[pd.DataFrame, AmountSource]:
    rows = []
    amount_source = AmountSource.OBSERVED
    for item in request.candles:
        candle = item.candle
        if candle.amount is None:
            if not allow_amount_proxy:
                raise ForecastRejected("missing amount is rejected unless adapter proxy is explicitly enabled")
            proxy = candle.volume * ((candle.open + candle.high + candle.low + candle.close) / Decimal(4))
            amount_source = AmountSource.ADAPTER_PROXY
            amount = proxy
        else:
            amount = candle.amount
        rows.append(
            {
                "open": float(candle.open),
                "high": float(candle.high),
                "low": float(candle.low),
                "close": float(candle.close),
                "volume": float(candle.volume),
                "amount": float(amount),
            }
        )
    frame = pd.DataFrame(rows)
    if frame.isnull().values.any():
        raise ForecastRejected("Kronos inputs contain missing values")
    return frame, amount_source


def _sample_paths(
    predictor: KronosPredictor,
    frame: pd.DataFrame,
    x_timestamp: pd.DatetimeIndex,
    y_timestamp: pd.DatetimeIndex,
    *,
    pred_len: int,
    temperature: float,
    top_p: float,
    sample_count: int,
    seed: int,
) -> np.ndarray:
    torch.manual_seed(seed)
    np.random.seed(seed)
    price_cols = predictor.price_cols
    values = frame[price_cols + [predictor.vol_col, predictor.amt_vol]].to_numpy(dtype=np.float32)
    x_stamp = calc_time_stamps(pd.Series(x_timestamp)).to_numpy(dtype=np.float32)
    y_stamp = calc_time_stamps(pd.Series(y_timestamp)).to_numpy(dtype=np.float32)
    mean = np.mean(values, axis=0)
    std = np.std(values, axis=0)
    scaled = np.clip((values - mean) / (std + 1e-5), -predictor.clip, predictor.clip)
    x_tensor = torch.from_numpy(scaled[np.newaxis, ...]).to(predictor.device)
    x_stamp_tensor = torch.from_numpy(x_stamp[np.newaxis, ...]).to(predictor.device)
    y_stamp_tensor = torch.from_numpy(y_stamp[np.newaxis, ...]).to(predictor.device)
    raw = auto_regressive_inference(
        predictor.tokenizer,
        predictor.model,
        x_tensor,
        x_stamp_tensor,
        y_stamp_tensor,
        predictor.max_context,
        pred_len,
        predictor.clip,
        temperature,
        0,
        top_p,
        sample_count,
        False,
        True,
    )
    # raw: [batch, sample, time, feat]
    paths = raw[0][:, -pred_len:, :]
    restored = paths * (std + 1e-5) + mean
    return restored
