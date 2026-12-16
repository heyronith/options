"""Phase 3 committed reconstruction feeds the same synthetic forecast input."""

from __future__ import annotations

import asyncio
from pathlib import Path

from test_runtime import Feed, runtime, until

from optionsbeta.config import load_config
from optionsbeta.intelligence.baselines import baseline_forecasts, underlying_closes
from optionsbeta.intelligence.forecast_types import TargetKind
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
            contract_id=snapshot.contract.instrument_id,
            option_expiration_ns=snapshot.contract.decision_end_ns,
            option_quotes=options,
        )
        assert replayed.input_digest() == live.input_digest()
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
