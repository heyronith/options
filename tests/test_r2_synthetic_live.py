"""G2 synthetic live R2 validation — minimal sealed synthetic objects only.

Skipped in CI (no credentials). Locally requires ignored `.env` with R2_* vars.
Never prints secret values. G1 pending: no real market data.
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import pytest

from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.r2_analytics import R2DuckDBAnalytics, load_r2_committed
from optionsbeta.storage.r2_client import (
    R2Budgets,
    build_live_r2_client,
    estimate_standard_cost_usd,
    load_dotenv_presence,
)
from optionsbeta.storage.r2_publisher import SyntheticR2Publisher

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


def test_g2_synthetic_live_publish_duckdb_replay(tmp_path: Path) -> None:
    env = load_dotenv_presence(str(ROOT / ".env"))
    # Presence-only assertion (no values).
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
    )
    client = build_live_r2_client(owner_authorized=True, env=env, budgets=budgets)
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
            results.append(await asyncio.to_thread(publisher.publish, batch))
        return results

    results = asyncio.run(publish_all())
    elapsed_ns = time.perf_counter_ns() - started
    assert all(item.bytes_uploaded >= 0 for item in results)
    # Idempotent retry
    again = publisher.publish([under])
    assert again.reused_existing is True

    with R2DuckDBAnalytics(
        client, cache_dir=tmp_path / "r2-cache", fence=fence, max_rows=1000
    ) as analytics:
        assert analytics.count_committed_rows("underlying_quotes") >= 1
        assert analytics.count_committed_rows("option_quotes") >= 1
        assert analytics.count_committed_rows("decision_frames") >= 1
        bounds = analytics.available_ns_bounds("underlying_quotes")
        assert bounds is not None and bounds[0] <= bounds[1]

    observations = load_r2_committed(client, fence=fence, cache_dir=tmp_path / "r2-replay")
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
    # Write metrics without secrets for PROGRESS/review evidence.
    (tmp_path / "r2_usage_report.json").write_text(
        __import__("json").dumps(report, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    assert report["within_soft_alert"]
    assert report["within_hard_review"]
    assert report["within_class_a"]
    assert report["within_class_b"]
    assert report["within_storage"]
    assert report["bytes_put"] < 512_000  # minimal synthetic corpus
    client.close()
