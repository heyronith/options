"""Leakage, horizon, baseline, tap, and registry tests. Synthetic only."""

from __future__ import annotations

from decimal import Decimal

import pytest
from forecast_support import SESSION_DAY, synthetic_candles, synthetic_request

from optionsbeta.core.schemas import Candle, DataQuality
from optionsbeta.intelligence.baselines import baseline_forecasts, drift_value, no_change_value
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap, ForecastTapResult
from optionsbeta.intelligence.forecast_types import FrozenCandle, TargetKind
from optionsbeta.intelligence.horizons import build_horizon_grid
from optionsbeta.intelligence.leakage import reject_leaky_request
from optionsbeta.market_data.sessions import MINUTE, instant


def test_horizon_grid_uses_bar_end_not_cutoff() -> None:
    request = synthetic_request()
    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=60,
        interval_seconds=60,
    )
    assert grid.input_bar_end_ns == request.candles[-1].candle.end_ns
    assert grid.input_bar_end_ns != request.cutoff_ns
    assert grid.target_timestamp_ns == grid.input_bar_end_ns + MINUTE
    assert grid.target_timestamp_ns != request.cutoff_ns + 60_000_000_000


def test_stale_or_misaligned_bar_end_is_rejected() -> None:
    request = synthetic_request()
    with pytest.raises(ForecastRejected, match="misaligned or stale"):
        build_horizon_grid(
            cutoff_ns=request.cutoff_ns + MINUTE,
            candles=request.candles,
            horizon_seconds=60,
            interval_seconds=60,
        )


def test_session_crossing_horizon_is_rejected() -> None:
    close = instant(SESSION_DAY, 16, 0)
    last_end = close - MINUTE
    candles = synthetic_candles(count=32, start_ns=last_end - 32 * MINUTE)
    cutoff = last_end + 15_000_000_000
    with pytest.raises(ForecastRejected, match="session"):
        build_horizon_grid(
            cutoff_ns=cutoff,
            candles=candles,
            horizon_seconds=120,
            interval_seconds=60,
        )


def test_expiry_crossing_horizon_is_rejected() -> None:
    request = synthetic_request()
    with pytest.raises(ForecastRejected, match="expiration"):
        build_horizon_grid(
            cutoff_ns=request.cutoff_ns,
            candles=request.candles,
            horizon_seconds=900,
            interval_seconds=60,
            expiration_ns=request.candles[-1].candle.end_ns + MINUTE,
        )


def test_post_cutoff_availability_is_rejected() -> None:
    request = synthetic_request()
    leaky = request.model_copy(
        update={
            "candles": request.candles[:-1]
            + (
                FrozenCandle(
                    candle=request.candles[-1].candle,
                    received_ns=request.cutoff_ns + 1,
                    available_ns=request.cutoff_ns + 1,
                    generation=1,
                ),
            )
        }
    )
    with pytest.raises(ForecastRejected, match="leaks"):
        reject_leaky_request(leaky, min_context_bars=32)


def test_incomplete_candle_and_gap_are_rejected() -> None:
    request = synthetic_request()
    incomplete = request.candles[-1].candle.model_copy(update={"is_complete": False})
    leaky = request.model_copy(
        update={
            "candles": request.candles[:-1]
            + (
                FrozenCandle(
                    candle=incomplete,
                    received_ns=request.candles[-1].received_ns,
                    available_ns=request.candles[-1].available_ns,
                    generation=1,
                ),
            )
        }
    )
    with pytest.raises(ForecastRejected, match="incomplete"):
        reject_leaky_request(leaky, min_context_bars=32)

    gapped = synthetic_candles(count=33)
    gap_request = request.model_copy(update={"candles": gapped[:16] + gapped[17:]})
    with pytest.raises(ForecastRejected, match="gap"):
        reject_leaky_request(gap_request, min_context_bars=32)


def test_future_quote_covariate_is_rejected() -> None:
    request = synthetic_request().model_copy(update={"known_future_covariates": ("iv",)})
    with pytest.raises(ForecastRejected, match="calendar"):
        reject_leaky_request(request, min_context_bars=32)


def test_baselines_are_deterministic() -> None:
    values = (Decimal("1"), Decimal("2"), Decimal("4"))
    assert no_change_value(values) == Decimal("4")
    assert drift_value(values, 2) == Decimal("7")
    request = synthetic_request()
    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=60,
        interval_seconds=60,
    )
    first = baseline_forecasts(
        request,
        grid,
        target=TargetKind.UNDERLYING_CLOSE,
        values=tuple(item.candle.close for item in request.candles),
        generated_ns=request.cutoff_ns,
        instrument_id="SIM",
    )
    second = baseline_forecasts(
        request,
        grid,
        target=TargetKind.UNDERLYING_CLOSE,
        values=tuple(item.candle.close for item in request.candles),
        generated_ns=request.cutoff_ns,
        instrument_id="SIM",
    )
    assert first[0].forecast_id == second[0].forecast_id
    assert first[0].predicted_median is None
    assert first[0].point_kind.value == "baseline"


def test_post_cutoff_bar_does_not_change_frozen_digest() -> None:
    request = synthetic_request()
    digest = request.input_digest()
    later = Candle(
        instrument_id="SIM",
        start_ns=request.candles[-1].candle.end_ns,
        end_ns=request.candles[-1].candle.end_ns + MINUTE,
        open="103",
        high="104",
        low="102",
        close="103.5",
        volume="80",
        amount="8000",
        is_complete=True,
        data_quality=DataQuality.SYNTHETIC,
    )
    mutated = request.model_copy(
        update={
            "candles": request.candles
            + (
                FrozenCandle(
                    candle=later,
                    received_ns=later.end_ns,
                    available_ns=later.end_ns,
                    generation=1,
                ),
            )
        }
    )
    assert request.input_digest() == digest
    assert mutated.input_digest() != digest


def test_tap_is_nonblocking_and_bounded() -> None:
    tap = ForecastTap(max_items=1, max_bytes=1_000_000, max_request_bytes=1_000_000)
    first = synthetic_request()
    second = first.model_copy(update={"request_id": "synthetic-forecast-2", "cutoff_ns": first.cutoff_ns + 1})
    assert tap.try_enqueue(first) is ForecastTapResult.ACCEPTED
    result = tap.try_enqueue(second)
    assert result in {ForecastTapResult.ACCEPTED, ForecastTapResult.DROPPED_GAP}
    tap.close()
    assert tap.try_enqueue(first) is ForecastTapResult.CLOSED


def test_registry_fences_stale_generation_and_expiry() -> None:
    request = synthetic_request()
    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=60,
        interval_seconds=60,
    )
    forecast = baseline_forecasts(
        request,
        grid,
        target=TargetKind.UNDERLYING_CLOSE,
        values=tuple(item.candle.close for item in request.candles),
        generated_ns=request.cutoff_ns,
        instrument_id="SIM",
    )[0]
    registry = ForecastRegistry()
    registry.observe_runtime(generation=1, stream_generation=1, clock_ok=True)
    registry.publish(
        forecast,
        generation=1,
        stream_generation=1,
        now_ns=request.cutoff_ns,
        expected_digest=request.input_digest(),
    )
    assert registry.get(forecast.forecast_id, now_ns=request.cutoff_ns) == forecast
    with pytest.raises(ForecastRejected, match="generation"):
        registry.publish(
            forecast,
            generation=2,
            stream_generation=1,
            now_ns=request.cutoff_ns,
            expected_digest=request.input_digest(),
        )
    registry.observe_runtime(generation=1, stream_generation=1, clock_ok=False)
    assert registry.get(forecast.forecast_id, now_ns=request.cutoff_ns) is None
