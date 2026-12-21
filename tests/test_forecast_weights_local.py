"""Local actual-weight inference. Skipped unless explicitly enabled."""

from __future__ import annotations

import os
from decimal import Decimal
from pathlib import Path

import pytest
from forecast_support import synthetic_request

from optionsbeta.config import load_config
from optionsbeta.intelligence.chronos_engine import ChronosEngine
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.horizons import build_horizon_grid
from optionsbeta.intelligence.kronos_engine import KronosEngine
from optionsbeta.intelligence.weights import require_local_weights

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download",
)


def test_pinned_weights_match_hashes() -> None:
    directories = require_local_weights(ROOT)
    assert directories["chronos_model"].is_dir()
    from optionsbeta.intelligence.candidates import CHRONOS_CANDIDATES, KRONOS_CANDIDATES
    from optionsbeta.intelligence.errors import ForecastUnavailable

    for name, candidate in KRONOS_CANDIDATES.items():
        model_dir = ROOT / "models" / candidate.model_dir
        if model_dir.is_dir():
            loaded = require_local_weights(ROOT, kronos_model=name)
            assert loaded["kronos_model"].is_dir()
        else:
            with pytest.raises(ForecastUnavailable):
                require_local_weights(ROOT, kronos_model=name)
    for name, candidate in CHRONOS_CANDIDATES.items():
        model_dir = ROOT / "models" / candidate.model_dir
        if model_dir.is_dir():
            loaded = require_local_weights(ROOT, chronos_model=name)
            assert loaded["chronos_model"].is_dir()
        else:
            with pytest.raises(ForecastUnavailable):
                require_local_weights(ROOT, chronos_model=name)


def test_kronos_and_chronos_actual_inference_all_horizons() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    request = synthetic_request()
    kronos = KronosEngine(config, models_root=ROOT)
    chronos = ChronosEngine(config, models_root=ROOT)
    seen = set()
    for horizon in config.horizons_seconds:
        grid = build_horizon_grid(
            cutoff_ns=request.cutoff_ns,
            candles=request.candles,
            horizon_seconds=horizon,
            interval_seconds=config.candle_interval_seconds,
            expiration_ns=request.option_expiration_ns,
        )
        k1 = kronos.forecast(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
        assert k1.inference_policy.value == "single_horizon_v1"
        k2 = kronos.forecast(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
        assert k1.forecast_id == k2.forecast_id
        assert k1.point_kind.value == "sample_mean"
        assert k1.predicted_point is not None
        assert k1.predicted_median is not None
        assert k1.quantile_kind is not None
        assert k1.model_name == "Kronos-mini"
        assert k1.model_weight_sha256 == "a7d5f37e2e9fbd9891f7d7d4f72574512dd1f704fee14223e0a8cd0fbf54197c"
        assert k1.tokenizer_weight_sha256 == "b97ec46b3b72160509e289183eaf7bdf5f0dac5bb9b49522f6d46638a99a8717"
        assert k1.seed == config.seed
        assert k1.sample_count == config.sample_count
        assert abs(k1.predicted_point - k2.predicted_point) <= Decimal("0.05")
        iv = chronos.forecast_iv(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
        premium = chronos.forecast_premium(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
        assert iv.target_variable.value == "implied_volatility"
        assert premium.target_variable.value == "observed_mid_not_executable"
        assert iv.predicted_mean is None
        assert premium.point_kind.value == "quantile_0_5"
        assert iv.model_weight_sha256 == "ddcda3c7508bf2528087723e98a20707cc04b7f370ae275a9fd88078ddba4f42"
        assert premium.model_weight_sha256 == iv.model_weight_sha256
        seen.add(horizon)
    assert seen == set(config.horizons_seconds)


def test_missing_amount_rejected_without_proxy() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting.model_copy(
        update={"allow_amount_proxy": False}
    )
    request = synthetic_request(with_amount=False)
    engine = KronosEngine(config, models_root=ROOT)
    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=60,
        interval_seconds=60,
    )
    with pytest.raises(ForecastRejected, match="missing amount"):
        engine.forecast(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )


def test_single_pass_multi_horizon_timestamps_and_repeat_consistency() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    request = synthetic_request()
    kronos = KronosEngine(config, models_root=ROOT)
    chronos = ChronosEngine(config, models_root=ROOT)
    grids = tuple(
        build_horizon_grid(
            cutoff_ns=request.cutoff_ns,
            candles=request.candles,
            horizon_seconds=horizon,
            interval_seconds=config.candle_interval_seconds,
            expiration_ns=request.option_expiration_ns,
        )
        for horizon in config.horizons_seconds
    )
    first = kronos.forecast_horizons(
        request, grids, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
    )
    second = kronos.forecast_horizons(
        request, grids, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
    )
    assert {item.horizon_seconds for item in first} == set(config.horizons_seconds)
    single = kronos.forecast(
        request, grids[0], generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
    )
    assert first[0].inference_policy.value == "operational_max_path_v1"
    assert first[0].max_path_length == 15
    assert single.forecast_id != first[0].forecast_id
    for left, right, grid in zip(first, second, grids, strict=True):
        assert left.target_timestamp_ns == grid.target_timestamp_ns
        assert left.forecast_id == right.forecast_id
        assert abs(left.predicted_point - right.predicted_point) <= Decimal("0.05")
        assert left.quantile_values[0] <= left.quantile_values[1] <= left.quantile_values[2]
    iv = chronos.forecast_iv_horizons(
        request, grids, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
    )
    premium = chronos.forecast_premium_horizons(
        request, grids, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
    )
    assert [item.target_timestamp_ns for item in iv] == [grid.target_timestamp_ns for grid in grids]
    assert [item.target_timestamp_ns for item in premium] == [grid.target_timestamp_ns for grid in grids]
    for item in (*iv, *premium):
        assert item.quantile_values[0] <= item.quantile_values[1] <= item.quantile_values[2]


def test_missing_iv_is_not_reconstructed() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    request = synthetic_request(with_options=False)
    engine = ChronosEngine(config, models_root=ROOT)
    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=60,
        interval_seconds=60,
    )
    with pytest.raises(ForecastRejected, match="IV series unavailable"):
        engine.forecast_iv(
            request, grid, generated_ns=request.cutoff_ns, generated_mono_ns=request.mono_ns
        )
