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
from optionsbeta.intelligence.freeze import freeze_runtime_request
from optionsbeta.market_data.runtime import DualCoverage
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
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
    assert grid.elapsed_to_target_ns == grid.target_timestamp_ns - request.cutoff_ns
    assert grid.elapsed_to_target_ns != 60_000_000_000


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
    with pytest.raises(ForecastRejected, match="expiration"):
        build_horizon_grid(
            cutoff_ns=request.cutoff_ns,
            candles=request.candles,
            horizon_seconds=60,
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
        generated_mono_ns=request.mono_ns,
        instrument_id="SIM",
    )
    second = baseline_forecasts(
        request,
        grid,
        target=TargetKind.UNDERLYING_CLOSE,
        values=tuple(item.candle.close for item in request.candles),
        generated_ns=request.cutoff_ns,
        generated_mono_ns=request.mono_ns,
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
        generated_mono_ns=request.mono_ns,
        instrument_id="SIM",
    )[0]
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = ForecastHealth(
        epoch=1,
        generation=1,
        stream_generation=1,
        revision=1,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    fence.publish(health)
    registry.publish(
        forecast,
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
    )
    published = registry.get(forecast.forecast_id, now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns)
    assert published is not None
    assert published.forecast_id == forecast.forecast_id
    assert published.predicted_point == forecast.predicted_point
    assert published.publication_timestamp_ns == request.cutoff_ns
    assert published.compute_timestamp_ns == forecast.compute_timestamp_ns
    stale = ForecastHealth(
        epoch=1,
        generation=2,
        stream_generation=1,
        revision=1,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    with pytest.raises(ForecastRejected, match="generation"):
        registry.publish(
            forecast,
            health=stale,
            now_ns=request.cutoff_ns,
            now_mono_ns=request.mono_ns,
            expected_digest=request.input_digest(),
        )
    with pytest.raises(ValueError, match="monotonic"):
        fence.publish(
            ForecastHealth(
                epoch=0,
                generation=1,
                stream_generation=1,
                revision=1,
                clock_ok=True,
                clock_domain=request.clock_domain,
                run_id=request.run_id,
                utc_ns=request.cutoff_ns,
                mono_ns=request.mono_ns,
            )
        )
    fault = ForecastHealth(
        epoch=2,
        generation=1,
        stream_generation=1,
        revision=1,
        clock_ok=False,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    fence.publish(fault)
    assert registry.get(forecast.forecast_id, now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns) is None
    assert registry.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns) == ()
    conflict = forecast.model_copy(update={"predicted_point": forecast.predicted_point + Decimal("1")})
    recovered = ForecastHealth(
        epoch=3,
        generation=1,
        stream_generation=1,
        revision=1,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    fence.publish(recovered)
    registry.publish(
        forecast,
        health=recovered,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
    )
    with pytest.raises(ForecastRejected, match="conflicting"):
        registry.publish(
            conflict,
            health=recovered,
            now_ns=request.cutoff_ns,
            now_mono_ns=request.mono_ns,
            expected_digest=request.input_digest(),
        )
    assert (
        registry.snapshot(
            now_ns=forecast.valid_until_ns + 1,
            now_mono_ns=forecast.valid_until_mono_ns + 1,
        )
        == ()
    )


def test_gapped_stale_and_wrong_contract_option_history_are_rejected() -> None:
    request = synthetic_request(count=33)
    gapped = request.model_copy(update={"iv_series": request.iv_series[:10] + request.iv_series[11:]})
    with pytest.raises(ForecastRejected, match="gap"):
        reject_leaky_request(gapped, min_context_bars=32)
    stale_points = request.iv_series[:-1]
    stale = request.model_copy(update={"iv_series": stale_points})
    with pytest.raises(ForecastRejected, match="stale|insufficient|aligned"):
        reject_leaky_request(stale, min_context_bars=32)
    wrong = request.iv_series[-1].model_copy(update={"contract_id": "OTHER", "instrument_id": "OTHER"})
    mismatched = request.model_copy(update={"iv_series": request.iv_series[:-1] + (wrong,)})
    with pytest.raises(ForecastRejected, match="contract"):
        reject_leaky_request(mismatched, min_context_bars=32)
    missing_contract = request.model_copy(update={"contract_id": None})
    with pytest.raises(ForecastRejected, match="contract"):
        reject_leaky_request(missing_contract, min_context_bars=32)
    changed_revision = request.model_copy(update={"revision": 2})
    assert changed_revision.input_digest() != request.input_digest()
    non_synth = request.candles[-1].candle.model_copy(update={"data_quality": DataQuality.COMPLETE_FIELDS})
    real = request.model_copy(
        update={
            "candles": request.candles[:-1]
            + (
                FrozenCandle(
                    candle=non_synth,
                    received_ns=request.candles[-1].received_ns,
                    available_ns=request.candles[-1].available_ns,
                    generation=1,
                ),
            )
        }
    )
    with pytest.raises(ForecastRejected, match="non-synthetic"):
        reject_leaky_request(real, min_context_bars=32)
    with pytest.raises(Exception, match="generation"):
        request.model_copy(update={"generation": 2}).model_validate(
            request.model_copy(update={"generation": 2}).model_dump()
        )


def test_elapsed_target_and_valid_until_do_not_use_nominal_horizon() -> None:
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
        generated_mono_ns=request.mono_ns,
        instrument_id="SIM",
    )[0]
    assert forecast.valid_until_ns == grid.target_timestamp_ns
    assert forecast.valid_until_ns < request.cutoff_ns + 60_000_000_000
    assert forecast.elapsed_to_target_ns == 45_000_000_000


def test_non_synthetic_runtime_is_denied_before_freeze() -> None:
    class _State:
        synthetic = False

    class _Runtime:
        state = _State()

    coverage = DualCoverage(1, 0, (), (), True)
    with pytest.raises(ForecastRejected, match="non-synthetic runtime"):
        freeze_runtime_request(
            _Runtime(),  # type: ignore[arg-type]
            coverage,
            run_id="real",
            clock_domain="real-domain",
            symbol="SIM",
            context_bars=32,
            health_epoch=1,
        )
