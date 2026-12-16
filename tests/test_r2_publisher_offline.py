"""Offline G2 publisher / manifest / DuckDB materialization — no network."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.r2_analytics import R2DuckDBAnalytics, load_r2_committed
from optionsbeta.storage.r2_client import FakeObjectStore, assert_g2_synthetic_authorized
from optionsbeta.storage.r2_publisher import RemoteManifestStore, SyntheticR2Publisher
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

    # Orphan part not in manifest — discovered via bounded list_keys.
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


def test_partial_overlap_row_dedup(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    store = FakeObjectStore()
    publisher = SyntheticR2Publisher(store, fence=fence)
    producer = TrustedSyntheticProducer(fence)
    a = producer.underlying(sequence=1, available_ns=1_000)
    b = producer.underlying(sequence=2, available_ns=2_000)
    c = producer.underlying(sequence=3, available_ns=3_000)

    first = publisher.publish([a, b])
    assert first.entry.row_count == 2
    # Partial overlap: only novel row C is written under a new batch key.
    second = publisher.publish([b, c])
    assert second.reused_existing is False
    assert second.entry.row_count == 1
    assert second.object_key != first.object_key
    with R2DuckDBAnalytics(store, cache_dir=tmp_path / "cache", fence=fence) as analytics:
        assert analytics.count_committed_rows("underlying_quotes") == 3


def test_head_digest_and_cas(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    store = FakeObjectStore()
    publisher = SyntheticR2Publisher(store, fence=fence)
    producer = TrustedSyntheticProducer(fence)
    publisher.publish([producer.underlying(sequence=1, available_ns=1_000)])

    manifests = RemoteManifestStore(store)
    loaded = manifests.load()
    assert loaded is not None
    pointer_raw = store.get_bytes("commits/HEAD.json")
    assert pointer_raw is not None
    pointer = json.loads(pointer_raw.decode("utf-8"))
    # Tamper HEAD sha256 → fail closed on load.
    bad = dict(pointer)
    bad["sha256"] = "0" * 64
    store.put_bytes("commits/HEAD.json", json.dumps(bad).encode("utf-8"), immutable=False)
    with pytest.raises(ValueError, match="manifest_key does not match|digest mismatch"):
        manifests.load()

    # Restore valid HEAD then CAS-protect update against stale etag.
    store.put_bytes(
        "commits/HEAD.json",
        json.dumps(pointer, sort_keys=True, separators=(",", ":")).encode("utf-8"),
        immutable=False,
    )
    head = store.head("commits/HEAD.json")
    assert head is not None
    with pytest.raises(RightsDenied, match="CAS precondition"):
        store.put_bytes(
            "commits/HEAD.json",
            b'{"manifest_key":"x","sha256":"y"}',
            immutable=False,
            if_match="not-the-etag",
        )


def test_async_put_on_fake_via_live_pattern() -> None:
    store = FakeObjectStore()

    async def run() -> None:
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


def test_budget_ledger_persists(tmp_path: Path) -> None:
    from optionsbeta.storage.r2_budget_ledger import R2BudgetLedger
    from optionsbeta.storage.r2_client import estimate_standard_cost_usd

    path = tmp_path / "ledger.json"
    ledger = R2BudgetLedger(
        path,
        max_class_a=10,
        max_class_b=10,
        max_bytes=1000,
        soft_cost_usd=2.0,
        hard_cost_usd=5.0,
        estimate_cost=estimate_standard_cost_usd,
    )
    ledger.charge(class_a=3, class_b=1, bytes_put=10)
    again = R2BudgetLedger(
        path,
        max_class_a=10,
        max_class_b=10,
        max_bytes=1000,
        soft_cost_usd=2.0,
        hard_cost_usd=5.0,
        estimate_cost=estimate_standard_cost_usd,
    )
    snap = again.load()
    assert snap.class_a == 3
    assert snap.class_b == 1
    assert snap.bytes_put == 10
