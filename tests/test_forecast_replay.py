"""Phase 3 committed reconstruction feeds the same synthetic forecast input."""

from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path

from test_runtime import Feed, runtime, until

from optionsbeta.config import load_config
from optionsbeta.intelligence.baselines import baseline_forecasts, underlying_closes
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import TargetKind, trusted_synthetic_fixture_series
from optionsbeta.intelligence.freeze import freeze_reconstructed_request, freeze_runtime_request
from optionsbeta.intelligence.horizons import build_horizon_grid
from optionsbeta.market_data.runtime import Status
from optionsbeta.storage.analytics_tap import AnalyticsTap
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.decision_replay import reconstruct_all
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.publish_worker import seal_and_publish_partitioned
from optionsbeta.storage.records import StoredCandle, StoredOptionQuote
from optionsbeta.storage.replay_loader import load_committed
from optionsbeta.storage.runtime_bridge import RuntimeAnalyticsBridge

ROOT = Path(__file__).resolve().parents[1]


def test_reconstructed_frame_and_candles_match_runtime_forecast_input(tmp_path: Path) -> None:
    async def scenario() -> None:
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
        await asyncio.wait_for(until(engine, lambda: engine.candles("SIM")), timeout=5)
        if len(engine.candles("SIM")) < 32:
            feed.t.advance(60_000_000_000)
            feed.push()
            await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
            engine._bars.set()
            await asyncio.wait_for(until(engine, lambda: len(engine.candles("SIM")) >= 32), timeout=5)

        fence = make_fence(tmp_path / "catalog.json")
        publisher = LocalParquetPublisher(
            tmp_path / "data",
            fence=fence,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
        )

        def on_batch(batch) -> None:
            seal_and_publish_partitioned(batch, fence=fence, publisher=publisher)

        tap = AnalyticsTap(
            fence=fence,
            on_batch=on_batch,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
        )
        tap.start_worker()
        bridge = RuntimeAnalyticsBridge(
            fence=fence,
            tap=tap,
            run_id="synth-runtime",
            clock_domain_id="synth-domain",
        )
        coverage = engine.measure()
        snapshot = engine.snapshot(feed.symbol)
        if snapshot is None and coverage.observational:
            snapshot = coverage.observational[0]
        assert snapshot is not None
        config = load_config(ROOT / "config" / "system.yaml").forecasting
        live = freeze_runtime_request(
            engine,
            coverage,
            run_id="synth-runtime",
            clock_domain="synth-domain",
            symbol="SIM",
            context_bars=min(config.context_bars, len(engine.candles("SIM"))),
            health_epoch=1,
            contract_id=snapshot.contract.instrument_id,
            option_expiration_ns=snapshot.contract.decision_end_ns,
        )
        bridge.publish_measure(coverage, runtime=engine)
        bridge.close_run(runtime=engine, cutoff_ns=coverage.cutoff_ns + 1)
        tap.close(wait=True)
        engine.stop()
        await asyncio.wait_for(task, timeout=5)

        report = reconstruct_all(
            tmp_path / "data",
            fence=fence,
            run_id="synth-runtime",
            clock_domain_id="synth-domain",
        )
        assert report.views
        view = report.views[-1]
        loaded = load_committed(tmp_path / "data", fence=fence)
        candles = tuple(item.record for item in loaded if isinstance(item.record, StoredCandle))
        options = tuple(item.record for item in loaded if isinstance(item.record, StoredOptionQuote))
        replayed = freeze_reconstructed_request(
            view,
            candles,
            symbol="SIM",
            context_bars=len(live.candles),
            health_epoch=1,
            contract_id=snapshot.contract.instrument_id,
            option_quotes=options,
        )
        assert replayed.option_expiration_ns == live.option_expiration_ns
        assert replayed.input_digest() == live.input_digest()
        competing_run = candles + (
            candles[-1].model_copy(update={"run_id": "other-run", "sequence": candles[-1].sequence + 10_000}),
        )
        try:
            freeze_reconstructed_request(
                view,
                competing_run,
                symbol="SIM",
                context_bars=len(live.candles),
                health_epoch=1,
                contract_id=snapshot.contract.instrument_id,
                option_quotes=options,
            )
            raise AssertionError("mixed reconstructed run was accepted")
        except ForecastRejected:
            pass
        original = candles[-1]
        rival = original.model_copy(
            update={
                "sequence": original.sequence + 1,
                "revision": original.revision + 1,
                "close": original.close + Decimal("1"),
                "high": original.high + Decimal("1"),
            }
        )
        rival_only = tuple(item for item in candles if item.sequence != original.sequence) + (rival,)
        try:
            freeze_reconstructed_request(
                view,
                rival_only,
                symbol="SIM",
                context_bars=len(live.candles),
                health_epoch=1,
                contract_id=snapshot.contract.instrument_id,
                option_quotes=options,
            )
            raise AssertionError("competing candle revision was accepted")
        except ForecastRejected:
            pass
        extra_same_run = candles + (rival,)
        replay_with_rival = freeze_reconstructed_request(
            view,
            extra_same_run,
            symbol="SIM",
            context_bars=len(live.candles),
            health_epoch=1,
            contract_id=snapshot.contract.instrument_id,
            option_quotes=options,
        )
        assert replay_with_rival.input_digest() == live.input_digest()
        grid = build_horizon_grid(
            cutoff_ns=live.cutoff_ns,
            candles=live.candles,
            horizon_seconds=60,
            interval_seconds=60,
            expiration_ns=live.option_expiration_ns,
        )
        live_forecasts = baseline_forecasts(
            live,
            grid,
            target=TargetKind.UNDERLYING_CLOSE,
            values=underlying_closes(live),
            generated_ns=live.cutoff_ns,
            generated_mono_ns=live.mono_ns,
            instrument_id="SIM",
        )
        replay_forecasts = baseline_forecasts(
            replayed,
            grid,
            target=TargetKind.UNDERLYING_CLOSE,
            values=underlying_closes(replayed),
            generated_ns=replayed.cutoff_ns,
            generated_mono_ns=replayed.mono_ns,
            instrument_id="SIM",
        )
        assert live_forecasts[0].forecast_id == replay_forecasts[0].forecast_id
        assert live_forecasts[0].predicted_point == replay_forecasts[0].predicted_point
        assert live_forecasts[0].target_timestamp_ns == replay_forecasts[0].target_timestamp_ns

    asyncio.run(scenario())


def test_reconstructed_live_model_outputs_match_all_horizons(tmp_path: Path) -> None:
    import os

    if os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1":
        import pytest

        pytest.skip("set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")

    from optionsbeta.intelligence.chronos_engine import ChronosEngine
    from optionsbeta.intelligence.kronos_engine import KronosEngine

    async def scenario() -> None:
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
        await asyncio.wait_for(until(engine, lambda: engine.candles("SIM")), timeout=5)
        if len(engine.candles("SIM")) < 32:
            feed.t.advance(60_000_000_000)
            feed.push()
            await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
            engine._bars.set()
            await asyncio.wait_for(until(engine, lambda: len(engine.candles("SIM")) >= 32), timeout=5)

        fence = make_fence(tmp_path / "catalog.json")
        publisher = LocalParquetPublisher(
            tmp_path / "data",
            fence=fence,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
        )

        def on_batch(batch) -> None:
            seal_and_publish_partitioned(batch, fence=fence, publisher=publisher)

        tap = AnalyticsTap(
            fence=fence,
            on_batch=on_batch,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
        )
        tap.start_worker()
        bridge = RuntimeAnalyticsBridge(
            fence=fence,
            tap=tap,
            run_id="synth-runtime",
            clock_domain_id="synth-domain",
        )
        coverage = engine.measure()
        snapshot = engine.snapshot(feed.symbol)
        if snapshot is None and coverage.observational:
            snapshot = coverage.observational[0]
        assert snapshot is not None
        config = load_config(ROOT / "config" / "system.yaml").forecasting.model_copy(
            update={"allow_amount_proxy": True}
        )
        live = freeze_runtime_request(
            engine,
            coverage,
            run_id="synth-runtime",
            clock_domain="synth-domain",
            symbol="SIM",
            context_bars=min(config.context_bars, len(engine.candles("SIM"))),
            health_epoch=1,
            contract_id=snapshot.contract.instrument_id,
        )
        stamps = [item.candle.end_ns for item in live.candles]
        available = [item.available_ns for item in live.candles]
        iv = trusted_synthetic_fixture_series(
            run_id="synth-runtime",
            contract_id=snapshot.contract.instrument_id,
            timestamps_ns=stamps,
            available_ns=available,
            values=[Decimal("0.25") + Decimal(index) * Decimal("0.001") for index in range(len(stamps))],
        )
        premium = trusted_synthetic_fixture_series(
            run_id="synth-runtime",
            contract_id=snapshot.contract.instrument_id,
            timestamps_ns=stamps,
            available_ns=available,
            values=[Decimal("1.20") + Decimal(index) * Decimal("0.01") for index in range(len(stamps))],
        )
        live = freeze_runtime_request(
            engine,
            coverage,
            run_id="synth-runtime",
            clock_domain="synth-domain",
            symbol="SIM",
            context_bars=min(config.context_bars, len(engine.candles("SIM"))),
            health_epoch=1,
            contract_id=snapshot.contract.instrument_id,
            iv_series=iv,
            premium_series=premium,
        )
        bridge.publish_measure(coverage, runtime=engine)
        bridge.close_run(runtime=engine, cutoff_ns=coverage.cutoff_ns + 1)
        tap.close(wait=True)
        engine.stop()
        await asyncio.wait_for(task, timeout=5)

        report = reconstruct_all(
            tmp_path / "data",
            fence=fence,
            run_id="synth-runtime",
            clock_domain_id="synth-domain",
        )
        view = report.views[-1]
        loaded = load_committed(tmp_path / "data", fence=fence)
        candles = tuple(item.record for item in loaded if isinstance(item.record, StoredCandle))
        options = tuple(item.record for item in loaded if isinstance(item.record, StoredOptionQuote))
        replayed = freeze_reconstructed_request(
            view,
            candles,
            symbol="SIM",
            context_bars=len(live.candles),
            health_epoch=1,
            contract_id=snapshot.contract.instrument_id,
            option_quotes=options,
            iv_series=iv,
            premium_series=premium,
        )
        assert replayed.input_digest() == live.input_digest()
        kronos = KronosEngine(config, models_root=ROOT)
        chronos = ChronosEngine(config, models_root=ROOT)
        for horizon in config.horizons_seconds:
            grid = build_horizon_grid(
                cutoff_ns=live.cutoff_ns,
                candles=live.candles,
                horizon_seconds=horizon,
                interval_seconds=config.candle_interval_seconds,
                expiration_ns=live.option_expiration_ns,
            )
            live_k = kronos.forecast(
                live, grid, generated_ns=live.cutoff_ns, generated_mono_ns=live.mono_ns
            )
            replay_k = kronos.forecast(
                replayed, grid, generated_ns=replayed.cutoff_ns, generated_mono_ns=replayed.mono_ns
            )
            assert live_k.forecast_id == replay_k.forecast_id
            assert live_k.predicted_point == replay_k.predicted_point
            assert live_k.predicted_mean == replay_k.predicted_mean
            assert live_k.quantile_values == replay_k.quantile_values
            live_iv = chronos.forecast_iv(
                live, grid, generated_ns=live.cutoff_ns, generated_mono_ns=live.mono_ns
            )
            replay_iv = chronos.forecast_iv(
                replayed, grid, generated_ns=replayed.cutoff_ns, generated_mono_ns=replayed.mono_ns
            )
            live_px = chronos.forecast_premium(
                live, grid, generated_ns=live.cutoff_ns, generated_mono_ns=live.mono_ns
            )
            replay_px = chronos.forecast_premium(
                replayed, grid, generated_ns=replayed.cutoff_ns, generated_mono_ns=replayed.mono_ns
            )
            assert live_iv.predicted_median == replay_iv.predicted_median
            assert live_px.quantile_values == replay_px.quantile_values
            assert live_iv.forecast_id == replay_iv.forecast_id
            assert live_px.forecast_id == replay_px.forecast_id
            assert live_k.inference_policy.value == "single_horizon_v1"

        from optionsbeta.core.clock import ReplayClock
        from optionsbeta.intelligence.forecast_registry import ForecastRegistry
        from optionsbeta.intelligence.forecast_tap import ForecastTap
        from optionsbeta.intelligence.forecast_worker import ForecastWorker
        from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence

        fence_health = ForecastHealthFence()
        registry = ForecastRegistry(health=fence_health)
        health = ForecastHealth(
            epoch=live.health_epoch,
            generation=live.generation,
            stream_generation=live.stream_generation,
            revision=live.revision,
            clock_ok=True,
            clock_domain=live.clock_domain,
            run_id=live.run_id,
            utc_ns=live.cutoff_ns,
            mono_ns=live.mono_ns,
        )
        fence_health.publish(health)
        worker = ForecastWorker(
            config=config,
            tap=ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000),
            registry=registry,
            health=fence_health,
            kronos=kronos,
            chronos=chronos,
            clock=ReplayClock(live.cutoff_ns),
        )
        live_ops = worker.process_request(live)
        replay_ops = worker.process_request(replayed)
        assert [item.forecast_id for item in live_ops] == [item.forecast_id for item in replay_ops]
        assert [item.predicted_point for item in live_ops] == [item.predicted_point for item in replay_ops]
        assert all(item.inference_policy.value == "operational_max_path_v1" for item in live_ops)
        assert all(item.max_path_length == 15 for item in live_ops)
        single_ids = {
            kronos.forecast(
                live,
                build_horizon_grid(
                    cutoff_ns=live.cutoff_ns,
                    candles=live.candles,
                    horizon_seconds=60,
                    interval_seconds=config.candle_interval_seconds,
                    expiration_ns=live.option_expiration_ns,
                ),
                generated_ns=live.cutoff_ns,
                generated_mono_ns=live.mono_ns,
            ).forecast_id
        }
        operational_60 = [
            item.forecast_id
            for item in live_ops
            if item.model_name == "Kronos-mini" and item.horizon_seconds == 60
        ]
        assert operational_60 and operational_60[0] not in single_ids

    asyncio.run(scenario())
