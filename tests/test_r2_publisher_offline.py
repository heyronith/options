"""Offline G2 publisher / manifest / DuckDB materialization — no network."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.r2_analytics import R2DuckDBAnalytics, load_r2_committed
from optionsbeta.storage.r2_client import FakeObjectStore, assert_g2_synthetic_authorized
from optionsbeta.storage.r2_publisher import SyntheticR2Publisher
from optionsbeta.storage.rights import RightsDenied


def test_offline_publish_manifest_idempotent_orphan_and_duckdb(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    store = FakeObjectStore()
    publisher = SyntheticR2Publisher(store, fence=fence)
    producer = TrustedSyntheticProducer(fence)
    row = producer.underlying(sequence=1, available_ns=1_000)

    first = publisher.publish([row])
    assert first.bytes_uploaded > 0
    second = publisher.publish([row])
    assert second.reused_existing is True
    assert second.object_key == first.object_key

    # Orphan part not in manifest.
    store.put_bytes("datasets/underlying_quotes/orphan.parquet", b"orphan-bytes", immutable=True)
    assert publisher.orphan_keys()
    assert publisher.cleanup_orphans() == 1
    assert not publisher.orphan_keys()

    with R2DuckDBAnalytics(store, cache_dir=tmp_path / "cache", fence=fence) as analytics:
        assert analytics.count_committed_rows("underlying_quotes") == 1
        bounds = analytics.available_ns_bounds("underlying_quotes")
        assert bounds == (1_000, 1_000)

    observations = load_r2_committed(store, fence=fence, cache_dir=tmp_path / "replay")
    assert len(observations) == 1
    assert observations[0].replay_available_ns == 1_000


def test_async_put_on_fake_via_live_pattern() -> None:
    store = FakeObjectStore()

    async def run() -> None:
        # Fake has no aput; emulate async boundary used by LiveR2Client.
        await asyncio.to_thread(store.put_bytes, "k", b"v", content_type="application/octet-stream")
        assert store.get_bytes("k") == b"v"

    asyncio.run(run())


def test_rejects_unauthorized_and_bad_endpoint_host() -> None:
    with pytest.raises(RightsDenied):
        assert_g2_synthetic_authorized(owner_authorized=False)
    from optionsbeta.storage.r2_client import require_synthetic_only_env

    with pytest.raises(RightsDenied, match="exactly https"):
        require_synthetic_only_env(
            {
                "R2_ACCOUNT_ID": "a" * 32,
                "R2_ACCESS_KEY_ID": "key",
                "R2_SECRET_ACCESS_KEY": "secret",
                "R2_BUCKET": "optionsbeta-synth-dev",
                "R2_ENDPOINT": "https://evil.example.com",
            }
        )
    with pytest.raises(RightsDenied, match="authorized synthetic bucket"):
        require_synthetic_only_env(
            {
                "R2_ACCOUNT_ID": "a" * 32,
                "R2_ACCESS_KEY_ID": "key",
                "R2_SECRET_ACCESS_KEY": "secret",
                "R2_BUCKET": "wrong-bucket",
                "R2_ENDPOINT": f"https://{'a'*32}.r2.cloudflarestorage.com",
            }
        )
