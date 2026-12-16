"""Phase 5A-5C identity, operational replay equality, complete-batch, provenance."""

from __future__ import annotations

from pathlib import Path

import pytest
from forecast_support import synthetic_request

from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.intelligence.baselines import baseline_forecasts, underlying_closes
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_batch import expected_operational_keys
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap
from optionsbeta.intelligence.forecast_types import InferencePolicy, TargetKind, operational_max_path_length
from optionsbeta.intelligence.forecast_worker import ForecastWorker
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.intelligence.horizons import build_horizon_grid

ROOT = Path(__file__).resolve().parents[1]


def _health(request) -> ForecastHealth:
    return ForecastHealth(
        epoch=1,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )


def test_single_horizon_and_operational_identities_differ() -> None:
    request = synthetic_request()
    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=60,
        interval_seconds=60,
    )
    single = baseline_forecasts(
        request,
        grid,
        target=TargetKind.UNDERLYING_CLOSE,
        values=underlying_closes(request),
        generated_ns=request.cutoff_ns,
        generated_mono_ns=request.mono_ns,
        instrument_id="SIM",
    )[0]
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    tap = ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000)
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    fence.publish(_health(request))
    worker = ForecastWorker(
        config=config,
        tap=tap,
        registry=registry,
        health=fence,
        kronos=None,
        chronos=None,
        clock=ReplayClock(request.cutoff_ns),
    )
    operational = worker.process_request(request)
    match = [
        item
        for item in operational
        if item.model_name == single.model_name
        and item.horizon_seconds == 60
        and item.target_variable is TargetKind.UNDERLYING_CLOSE
    ][0]
    assert single.inference_policy is InferencePolicy.SINGLE_HORIZON
    assert match.inference_policy is InferencePolicy.OPERATIONAL_MAX_PATH
    assert match.max_path_length == operational_max_path_length(config.horizons_seconds, 60)
    assert single.forecast_id != match.forecast_id
    assert single.predicted_point == match.predicted_point


def test_mixed_policy_publish_fails_closed() -> None:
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
        values=underlying_closes(request),
        generated_ns=request.cutoff_ns,
        generated_mono_ns=request.mono_ns,
        instrument_id="SIM",
    )[0]
    mixed = first.model_copy(
        update={
            "forecast_id": "other-policy",
            "inference_policy": InferencePolicy.OPERATIONAL_MAX_PATH,
            "max_path_length": 15,
        }
    )
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = _health(request)
    fence.publish(health)
    registry.publish(
        first,
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    with pytest.raises(ForecastRejected, match="mixed inference policies"):
        registry.publish(
            mixed,
            health=health,
            now_ns=request.cutoff_ns,
            now_mono_ns=request.mono_ns,
            expected_digest=request.input_digest(),
            request=request,
        )


def test_complete_batch_and_provenance_split() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = _health(request)
    fence.publish(health)
    worker = ForecastWorker(
        config=config,
        tap=ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000),
        registry=registry,
        health=fence,
        kronos=None,
        chronos=None,
        clock=ReplayClock(request.cutoff_ns),
    )
    forecasts = worker.process_request(request)
    expected = expected_operational_keys(config, request, kronos=False, chronos=False)
    assert len(forecasts) == len(expected)
    registry.publish_batch(
        forecasts[:-1],
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    with pytest.raises(ForecastRejected, match="incomplete"):
        registry.complete_batch(
            request,
            tuple(item.forecast_id for item in forecasts),
            now_ns=request.cutoff_ns,
            now_mono_ns=request.mono_ns,
            request_max_age_ms=config.request_max_age_ms,
            inference_policy=InferencePolicy.OPERATIONAL_MAX_PATH,
            max_path_length=15,
        )
    registry.publish_batch(
        forecasts,
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    complete = registry.complete_batch(
        request,
        tuple(item.forecast_id for item in forecasts),
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        request_max_age_ms=config.request_max_age_ms,
        inference_policy=InferencePolicy.OPERATIONAL_MAX_PATH,
        max_path_length=15,
    )
    assert len(complete) == len(forecasts)
    for item in complete:
        assert item.compute_timestamp_ns == item.generated_timestamp_ns or item.compute_timestamp_ns > 0
        assert item.publication_timestamp_ns == request.cutoff_ns
        assert item.reuse_timestamp_ns is None
        assert item.compute_mono_ns == item.generated_mono_ns or item.compute_timestamp_ns > 0


def test_operational_worker_replay_equality() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    live = synthetic_request()
    replayed = live.model_copy(update={"request_id": "replay"})
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    fence.publish(_health(live))
    worker = ForecastWorker(
        config=config,
        tap=ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000),
        registry=registry,
        health=fence,
        kronos=None,
        chronos=None,
        clock=ReplayClock(live.cutoff_ns),
    )
    left = worker.process_request(live)
    right = worker.process_request(replayed)
    assert [item.forecast_id for item in left] == [item.forecast_id for item in right]
    assert [item.predicted_point for item in left] == [item.predicted_point for item in right]
    assert all(item.inference_policy is InferencePolicy.OPERATIONAL_MAX_PATH for item in left)
