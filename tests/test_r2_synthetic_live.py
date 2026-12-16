"""G2 synthetic live R2 validation — minimal sealed synthetic objects only.

Skipped in CI (no credentials). Locally requires ignored `.env` with R2_* vars.
Never prints secret values. G1 pending: no real market data.
"""

from __future__ import annotations

import asyncio
import json
import os
import resource
import time
from pathlib import Path

import pytest
from test_decision_frame_replay import _live_candle_refs
from test_runtime import Feed, runtime, until

from optionsbeta.market_data.runtime import Status
from optionsbeta.storage.analytics_tap import AnalyticsTap
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.decision_replay import (
    live_view_from_coverage,
    reconstruct_from_observations,
    views_equivalent,
)
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.r2_analytics import R2DuckDBAnalytics, load_r2_committed
from optionsbeta.storage.r2_client import (
    R2Budgets,
    build_live_r2_client,
    estimate_standard_cost_usd,
    load_dotenv_presence,
)
from optionsbeta.storage.r2_publisher import SyntheticR2Publisher, seal_and_publish_r2_partitioned
from optionsbeta.storage.records import FrameKind
from optionsbeta.storage.runtime_bridge import RuntimeAnalyticsBridge

ROOT = Path(__file__).resolve().parents[1]


def _env_ready() -> bool:
    env = load_dotenv_presence(str(ROOT / ".env"))
    required = (
        "R2_ACCOUNT_ID",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "R2_BUCKET",
        "R2_ENDPOINT",
    )
    return all(bool(env.get(name)) for name in required)


pytestmark = pytest.mark.skipif(
    not _env_ready() or os.environ.get("OPTIONSBETA_R2_LIVE") != "1",
    reason="set OPTIONSBETA_R2_LIVE=1 with local ignored .env for G2 synthetic live test",
)


def _live_client(tmp_path: Path):
    del tmp_path  # catalog/cache stay per-test; ledger is the authorized-bucket allocation
    env = load_dotenv_presence(str(ROOT / ".env"))
    assert all(
        env.get(name)
        for name in (
            "R2_ACCOUNT_ID",
            "R2_ACCESS_KEY_ID",
            "R2_SECRET_ACCESS_KEY",
            "R2_BUCKET",
            "R2_ENDPOINT",
        )
    )
    budgets = R2Budgets(
        max_storage_bytes=2 * 1024 * 1024 * 1024,
        max_class_a_ops=50_000,
        max_class_b_ops=500_000,
        soft_cost_usd=2.0,
        hard_cost_usd=5.0,
        max_object_bytes=1 * 1024 * 1024,
        ledger_path=str(ROOT / ".local" / "r2_usage_ledger.json"),
    )
    return build_live_r2_client(
        owner_authorized=True,
        env=env,
        budgets=budgets,
        ledger_path=ROOT / ".local" / "r2_usage_ledger.json",
    ), budgets


def test_g2_synthetic_live_publish_duckdb_replay(tmp_path: Path) -> None:
    client, budgets = _live_client(tmp_path)
    fence = make_fence(tmp_path / "catalog.json")
    publisher = SyntheticR2Publisher(client, fence=fence)
    producer = TrustedSyntheticProducer(fence)
    run_id = f"g2-synth-{int(time.time())}"

    started = time.perf_counter_ns()
    under = producer.underlying(sequence=1, available_ns=10_000, run_id=run_id)
    option = producer.option(sequence=1, available_ns=10_500, run_id=run_id)
    frame = producer.decision_frame(
        sequence=1,
        cutoff_ns=11_000,
        mono_ns=11_000,
        run_id=run_id,
    )

    async def publish_all() -> list:
        results = []
        for batch in ([under], [option], [frame]):
            results.append(
                await asyncio.get_running_loop().run_in_executor(None, publisher.publish, batch)
            )
        return results

    results = asyncio.run(publish_all())
    elapsed_ns = time.perf_counter_ns() - started
    assert all(item.bytes_uploaded >= 0 for item in results)
    again = publisher.publish([under])
    assert again.reused_existing is True

    # Inject orphan under this run prefix; cleanup must not touch committed keys.
    orphan_key = (
        f"datasets/underlying_quotes/session_date={under.session_date}/"
        f"run={run_id}/orphan-live.parquet"
    )
    client.put_bytes(orphan_key, b"orphan-not-committed", immutable=True)
    orphans = publisher.orphan_keys(run_id=run_id)
    assert orphan_key in orphans
    assert publisher.cleanup_orphans(run_id=run_id) >= 1
    assert orphan_key not in publisher.orphan_keys(run_id=run_id)
    assert client.head(again.object_key) is not None

    with R2DuckDBAnalytics(
        client, cache_dir=tmp_path / "r2-cache", fence=fence, max_rows=1000
    ) as analytics:
        assert analytics.count_committed_rows("underlying_quotes", run_id=run_id) >= 1
        assert analytics.count_committed_rows("option_quotes", run_id=run_id) >= 1
        assert analytics.count_committed_rows("decision_frames", run_id=run_id) >= 1
        bounds = analytics.available_ns_bounds("underlying_quotes", run_id=run_id)
        assert bounds is not None and bounds[0] <= bounds[1]

    observations = load_r2_committed(
        client, fence=fence, cache_dir=tmp_path / "r2-replay", run_id=run_id
    )
    assert len(observations) >= 3
    assert observations == sorted(
        observations,
        key=lambda item: (item.replay_available_ns, item.record.dataset, item.record.sequence),
    )

    stats = client.stats
    cost = estimate_standard_cost_usd(
        storage_bytes=stats.bytes_put, class_a=stats.class_a, class_b=stats.class_b
    )
    report = {
        "bytes_put": stats.bytes_put,
        "class_a": stats.class_a,
        "class_b": stats.class_b,
        "puts": stats.puts,
        "gets": stats.gets,
        "heads": stats.heads,
        "retries": stats.retries,
        "latency_ms": round(elapsed_ns / 1_000_000, 3),
        "estimated_standard_usd": round(cost, 6),
        "soft_alert_usd": budgets.soft_cost_usd,
        "hard_review_usd": budgets.hard_cost_usd,
        "within_soft_alert": cost <= budgets.soft_cost_usd,
        "within_hard_review": cost <= budgets.hard_cost_usd,
        "within_class_a": stats.class_a <= budgets.max_class_a_ops,
        "within_class_b": stats.class_b <= budgets.max_class_b_ops,
        "within_storage": stats.bytes_put <= budgets.max_storage_bytes,
    }
    (tmp_path / "r2_usage_report.json").write_text(
        json.dumps(report, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    evidence = {
        **report,
        "run_id": run_id,
        "committed_entries_this_run": 3,
        "idempotent_reuse": True,
        "minimal_bytes_put_lt_512kb": report["bytes_put"] < 512_000,
        "within_storage_2gb": report["within_storage"],
    }
    artifacts = ROOT / "artifacts"
    artifacts.mkdir(parents=True, exist_ok=True)
    (artifacts / "r2_g2_synth_usage.json").write_text(
        json.dumps(evidence, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    assert report["within_soft_alert"]
    assert report["within_hard_review"]
    assert report["within_class_a"]
    assert report["within_class_b"]
    assert report["within_storage"]
    assert report["bytes_put"] < 512_000
    client.close()


def test_g2_cumulative_runtime_r2_replay(tmp_path: Path) -> None:
    """MarketRuntime → AnalyticsTap → sealed Parquet → R2 → DuckDB → frame replay."""

    async def scenario() -> None:
        client, budgets = _live_client(tmp_path)
        catalog_path = tmp_path / "catalog.json"
        fence = make_fence(catalog_path)
        publisher = SyntheticR2Publisher(client, fence=fence)
        run_id = f"g2-cum-{int(time.time())}"

        published_rows = 0

        def on_batch(batch) -> None:
            nonlocal published_rows
            sealed = seal_and_publish_r2_partitioned(batch, fence=fence, publisher=publisher)
            published_rows += len(sealed)

        tap = AnalyticsTap(
            fence=fence,
            on_batch=on_batch,
            budgets=StorageBudgets(
                analytics_queue_max_items=256,
                analytics_frame_reserve_items=32,
                free_space_reserve_bytes=1,
                shutdown_drain_timeout_ms=120_000,
            ),
        )
        tap.start_worker()
        bridge = RuntimeAnalyticsBridge(fence=fence, tap=tap, run_id=run_id)

        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)

        live_views = []
        loop_samples: list[float] = []
        rss_start = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

        for _ in range(3):
            t0 = time.perf_counter_ns()
            coverage = engine.measure()
            expected = list(engine.poller.contracts.keys())
            if not coverage.clock_ok:
                kind = FrameKind.CLOCK_FAULT
            elif coverage.observational:
                kind = FrameKind.PAIRED
            else:
                kind = FrameKind.NO_PAIR
            live_views.append(
                live_view_from_coverage(
                    coverage,
                    frame_seq=bridge.stats.frames_attempted + 1,
                    run_id=run_id,
                    clock_domain_id="synth-domain",
                    frame_kind=kind,
                    expected_symbols=expected,
                    candle_refs=_live_candle_refs(engine, coverage),
                )
            )
            bridge.publish_measure(coverage, runtime=engine)
            loop_samples.append((time.perf_counter_ns() - t0) / 1e6)
            feed.push()
            await asyncio.sleep(0)

        bridge.close_run(runtime=engine, cutoff_ns=live_views[-1].cutoff_ns + 1)
        tap.close(wait=True)
        assert tap.stats.worker_failed == 0, (tap.stats.failure_summary(), list(tap.stats.failed_sequences))
        assert tap.stats.undrained == 0, (
            f"undrained={tap.stats.undrained} accepted={tap.stats.accepted} "
            f"dropped={tap.stats.dropped_gap} denied={tap.stats.denied}"
        )
        assert published_rows > 0, (
            f"accepted={tap.stats.accepted} bridge_enqueued={bridge.stats.enqueued}"
        )
        assert bridge.stats.frames_attempted == 3

        # Selected-run DuckDB bounds without full corpus dump.
        with R2DuckDBAnalytics(
            client, cache_dir=tmp_path / "cum-cache", fence=fence, max_rows=10_000
        ) as analytics:
            assert analytics.count_committed_rows("decision_frames", run_id=run_id) >= 3
            assert analytics.count_committed_rows("candles", run_id=run_id) >= 0
            bounds = analytics.available_ns_bounds("decision_frames", run_id=run_id)
            assert bounds is not None

        # Fresh fence from durable catalog — no newly minted seals required.
        fence2 = make_fence(catalog_path)
        observations = load_r2_committed(
            client, fence=fence2, cache_dir=tmp_path / "cum-replay", run_id=run_id
        )
        assert observations
        report = reconstruct_from_observations(
            observations,
            run_id=run_id,
            clock_domain_id="synth-domain",
        )
        assert report.termination == "closed"
        assert report.sequence_complete
        assert len(report.views) == 3
        for live, recon in zip(live_views, report.views, strict=True):
            assert views_equivalent(live, recon), (live, recon)

        # Duplicate publish of already-committed rows is idempotent.
        frames = [
            item.record
            for item in observations
            if item.record.dataset == "decision_frames" and not getattr(item.record, "run_closed", False)
        ]
        if frames:
            dup = publisher.publish(frames[:1])
            assert dup.reused_existing is True

        # Orphan recovery scoped to this run.
        orphan_key = f"datasets/decision_frames/session_date={frames[0].session_date}/run={run_id}/orphan.parquet"
        client.put_bytes(orphan_key, b"orphan-cum", immutable=True)
        assert orphan_key in publisher.orphan_keys(run_id=run_id)
        publisher.cleanup_orphans(run_id=run_id)
        assert orphan_key not in publisher.orphan_keys(run_id=run_id)

        rss_end = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        ordered = sorted(loop_samples)
        metrics = {
            "run_id": run_id,
            "published_rows": published_rows,
            "loop_p50_ms": ordered[len(ordered) // 2],
            "loop_p95_ms": ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))],
            "rss_max_delta": rss_end - rss_start,
            "bytes_put": client.stats.bytes_put,
            "class_a": client.stats.class_a,
            "class_b": client.stats.class_b,
            "within_soft_alert": estimate_standard_cost_usd(
                storage_bytes=client.stats.bytes_put,
                class_a=client.stats.class_a,
                class_b=client.stats.class_b,
            )
            <= budgets.soft_cost_usd,
        }
        (tmp_path / "r2_cumulative_metrics.json").write_text(
            json.dumps(metrics, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
        artifacts = ROOT / "artifacts"
        artifacts.mkdir(parents=True, exist_ok=True)
        (artifacts / "r2_g2_cumulative_metrics.json").write_text(
            json.dumps(metrics, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
        assert metrics["within_soft_alert"]

        engine.stop()
        await asyncio.wait_for(task, timeout=5)
        client.close()

    asyncio.run(scenario())
