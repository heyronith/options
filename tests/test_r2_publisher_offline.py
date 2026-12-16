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


def test_head_cas_rejects_stale_snapshot_interleaving(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    store = FakeObjectStore()
    lock = tmp_path / "publisher.lock"
    pub = SyntheticR2Publisher(store, fence=fence, lock_path=lock)
    producer = TrustedSyntheticProducer(fence)
    pub.publish([producer.underlying(sequence=1, available_ns=1_000, run_id="race")])
    competing = SyntheticR2Publisher(store, fence=fence, lock_path=lock)
    row2 = producer.underlying(sequence=2, available_ns=2_000, run_id="race")
    row3 = producer.underlying(sequence=3, available_ns=3_000, run_id="race")

    def race() -> None:
        competing.publish([row2])

    pub._manifests._after_snapshot = race
    with pytest.raises(RightsDenied, match="CAS|immutable|precondition"):
        pub.publish([row3])
    pub._manifests._after_snapshot = None
    observations = load_r2_committed(store, fence=fence, run_id="race")
    seqs = {item.record.sequence for item in observations}
    assert 1 in seqs and 2 in seqs
    assert 3 not in seqs


def test_head_first_create_is_conditional() -> None:
    store = FakeObjectStore()
    store.put_bytes(
        "commits/HEAD.json",
        b'{"manifest_key":"commits/manifest-aa.json","sha256":"aa"}',
        immutable=True,
        if_none_match=True,
    )
    with pytest.raises(RightsDenied, match="CAS precondition|immutable"):
        store.put_bytes(
            "commits/HEAD.json",
            b'{"manifest_key":"commits/manifest-bb.json","sha256":"bb"}',
            immutable=True,
            if_none_match=True,
        )


def test_ledger_month_rollover_keeps_retained_bytes(tmp_path: Path) -> None:
    from optionsbeta.storage.r2_budget_ledger import R2BudgetLedger
    from optionsbeta.storage.r2_client import estimate_standard_cost_usd

    path = tmp_path / "ledger.json"
    path.write_text(
        json.dumps({"month": "1999-01", "class_a": 9, "class_b": 8, "bytes_put": 1234}),
        encoding="utf-8",
    )
    ledger = R2BudgetLedger(
        path,
        max_class_a=100,
        max_class_b=100,
        max_bytes=10_000,
        soft_cost_usd=2.0,
        hard_cost_usd=5.0,
        estimate_cost=estimate_standard_cost_usd,
    )
    snap = ledger.load()
    assert snap.class_a == 0
    assert snap.class_b == 0
    assert snap.bytes_put == 1234
    ledger.reserve(class_a=1, bytes_put=10)
    again = ledger.load()
    assert again.class_a == 1
    assert again.bytes_put == 1244


def test_ledger_exact_limit_fail_closed(tmp_path: Path) -> None:
    from optionsbeta.storage.r2_budget_ledger import R2BudgetLedger
    from optionsbeta.storage.r2_client import estimate_standard_cost_usd

    path = tmp_path / "ledger.json"
    ledger = R2BudgetLedger(
        path,
        max_class_a=1,
        max_class_b=1,
        max_bytes=10,
        soft_cost_usd=2.0,
        hard_cost_usd=5.0,
        estimate_cost=estimate_standard_cost_usd,
    )
    ledger.reserve(class_a=1)
    with pytest.raises(RightsDenied, match="Class A"):
        ledger.reserve(class_a=1)
    ledger.reserve(class_b=1)
    with pytest.raises(RightsDenied, match="Class B"):
        ledger.reserve(class_b=1)
    ledger.reserve(bytes_put=10)
    with pytest.raises(RightsDenied, match="storage"):
        ledger.reserve(bytes_put=1)


def test_live_client_no_network_after_budget_exhaustion(tmp_path: Path) -> None:
    from optionsbeta.storage.r2_client import LiveR2Client, R2Budgets

    class _Missing(Exception):
        def __init__(self) -> None:
            self.response = {
                "Error": {"Code": "404"},
                "ResponseMetadata": {"HTTPStatusCode": 404},
            }

    class Stub:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def head_object(self, **kwargs):
            del kwargs
            self.calls.append("head")
            raise _Missing()

        def get_object(self, **kwargs):
            del kwargs
            self.calls.append("get")
            raise AssertionError("network get after exhaustion")

        def put_object(self, **kwargs):
            del kwargs
            self.calls.append("put")
            raise AssertionError("network put after exhaustion")

        def list_objects_v2(self, **kwargs):
            del kwargs
            self.calls.append("list")
            raise AssertionError("network list after exhaustion")

        def delete_object(self, **kwargs):
            del kwargs
            self.calls.append("delete")
            raise AssertionError("network delete after exhaustion")

    budgets = R2Budgets(
        max_class_a_ops=0,
        max_class_b_ops=0,
        max_storage_bytes=0,
        ledger_path=str(tmp_path / "ledger.json"),
    )
    client = LiveR2Client(
        endpoint="https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
        bucket="optionsbeta-synth-dev",
        key_id="k" * 32,
        key_secret="s" * 64,
        budgets=budgets,
    )
    stub = Stub()
    client._ClientError = _Missing
    client._client = stub
    with pytest.raises(RightsDenied, match="Class B"):
        client.head("commits/HEAD.json")
    with pytest.raises(RightsDenied, match="Class B"):
        client.put_bytes("datasets/x.parquet", b"abc", immutable=True)
    with pytest.raises(RightsDenied, match="Class A"):
        client.list_keys(prefix="datasets/", max_keys=10)
    assert stub.calls == []
    client.close()


def test_live_put_reserves_failed_attempts(tmp_path: Path) -> None:
    from optionsbeta.storage.r2_client import LiveR2Client, R2Budgets

    class _Missing(Exception):
        def __init__(self) -> None:
            self.response = {
                "Error": {"Code": "404"},
                "ResponseMetadata": {"HTTPStatusCode": 404},
            }

    class _Transient(Exception):
        def __init__(self) -> None:
            self.response = {
                "Error": {"Code": "InternalError"},
                "ResponseMetadata": {"HTTPStatusCode": 500},
            }

    class Stub:
        def __init__(self) -> None:
            self.puts = 0

        def head_object(self, **kwargs):
            del kwargs
            raise _Missing()

        def put_object(self, **kwargs):
            del kwargs
            self.puts += 1
            raise _Transient()

    budgets = R2Budgets(
        max_attempts=2,
        max_class_a_ops=10,
        max_class_b_ops=10,
        ledger_path=str(tmp_path / "ledger.json"),
    )
    client = LiveR2Client(
        endpoint="https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
        bucket="optionsbeta-synth-dev",
        key_id="k" * 32,
        key_secret="s" * 64,
        budgets=budgets,
    )
    stub = Stub()
    client._ClientError = Exception
    client._client = stub
    with pytest.raises(RightsDenied, match="put failed after retries"):
        client.put_bytes("datasets/x.parquet", b"payload", immutable=True)
    snap = client._ledger.load()
    assert snap.class_a == 2
    assert snap.bytes_put == 2 * len(b"payload")
    assert stub.puts == 2
    client.close()


def test_analytics_and_replay_row_caps(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    store = FakeObjectStore()
    publisher = SyntheticR2Publisher(store, fence=fence, lock_path=tmp_path / "lock")
    producer = TrustedSyntheticProducer(fence)
    publisher.publish(
        [
            producer.underlying(sequence=1, available_ns=1_000, run_id="cap"),
            producer.underlying(sequence=2, available_ns=2_000, run_id="cap"),
        ]
    )
    with R2DuckDBAnalytics(
        store, cache_dir=tmp_path / "cache", fence=fence, max_rows=1
    ) as analytics:
        with pytest.raises(ValueError, match="row budget"):
            analytics.count_committed_rows("underlying_quotes", run_id="cap")
        with pytest.raises(ValueError, match="row budget"):
            analytics.available_ns_bounds("underlying_quotes", run_id="cap")
    with pytest.raises(ValueError, match="row budget"):
        load_r2_committed(store, fence=fence, run_id="cap", max_rows=1)
    # Spill route removed: analytics has no refresh/materialize writer.
    assert not hasattr(R2DuckDBAnalytics, "refresh")
    cache = tmp_path / "cache"
    assert list(cache.rglob("*.parquet")) == []


def test_sdk_retry_config_is_one_total_attempt(tmp_path: Path) -> None:
    from optionsbeta.storage.r2_client import LiveR2Client, R2Budgets

    client = LiveR2Client(
        endpoint="https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
        bucket="optionsbeta-synth-dev",
        key_id="k" * 32,
        key_secret="s" * 64,
        budgets=R2Budgets(ledger_path=str(tmp_path / "ledger.json")),
    )
    retries = dict(client._client.meta.config.retries or {})
    assert retries.get("total_max_attempts") == 1
    # Config max_attempts is retries-after-initial; must not be the sole limiter.
    assert retries.get("max_attempts") in (None, 0) or retries.get("total_max_attempts") == 1
    client.close()


def test_row_cap_rejects_before_parquet_decode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import pyarrow.parquet as pq

    fence = make_fence(tmp_path / "catalog.json")
    store = FakeObjectStore()
    publisher = SyntheticR2Publisher(store, fence=fence, lock_path=tmp_path / "lock")
    producer = TrustedSyntheticProducer(fence)
    publisher.publish(
        [
            producer.underlying(sequence=1, available_ns=1_000, run_id="footer"),
            producer.underlying(sequence=2, available_ns=2_000, run_id="footer"),
        ]
    )

    def boom(self, *args, **kwargs):
        del self, args, kwargs
        raise AssertionError("decoded parquet before footer row-cap check")

    monkeypatch.setattr(pq.ParquetFile, "read", boom)
    with R2DuckDBAnalytics(
        store, cache_dir=tmp_path / "cache", fence=fence, max_rows=1
    ) as analytics:
        with pytest.raises(ValueError, match="row budget"):
            analytics.count_committed_rows("underlying_quotes", run_id="footer")
        with pytest.raises(ValueError, match="row budget"):
            analytics.available_ns_bounds("underlying_quotes", run_id="footer")
    with pytest.raises(ValueError, match="row budget"):
        load_r2_committed(store, fence=fence, run_id="footer", max_rows=1)


def test_stable_ledger_floor_covers_pre_ledger_objects(tmp_path: Path) -> None:
    from optionsbeta.storage.r2_budget_ledger import R2BudgetLedger
    from optionsbeta.storage.r2_client import (
        PRE_LEDGER_SYNTHETIC_RETAINED_BYTES,
        LiveR2Client,
        R2Budgets,
    )

    path = tmp_path / ".local" / "r2_usage_ledger.json"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps({"month": "2026-12", "class_a": 4, "class_b": 5, "bytes_put": 320977}),
        encoding="utf-8",
    )
    ledger = R2BudgetLedger(
        path,
        max_class_a=50_000,
        max_class_b=500_000,
        max_bytes=2 * 1024 * 1024 * 1024,
        soft_cost_usd=2.0,
        hard_cost_usd=5.0,
        estimate_cost=lambda **_: 0.0,
        retained_floor_bytes=PRE_LEDGER_SYNTHETIC_RETAINED_BYTES,
    )
    snap = ledger.load()
    assert snap.bytes_put == PRE_LEDGER_SYNTHETIC_RETAINED_BYTES
    assert snap.class_a == 4
    client = LiveR2Client(
        endpoint="https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
        bucket="optionsbeta-synth-dev",
        key_id="k" * 32,
        key_secret="s" * 64,
        budgets=R2Budgets(ledger_path=str(path)),
    )
    assert client._ledger.load().bytes_put >= PRE_LEDGER_SYNTHETIC_RETAINED_BYTES
    client.close()
    # Isolated tmp ledgers stay unfloored so exact-limit tests remain valid.
    isolated = R2BudgetLedger(
        tmp_path / "isolated.json",
        max_class_a=10,
        max_class_b=10,
        max_bytes=1000,
        soft_cost_usd=2.0,
        hard_cost_usd=5.0,
        estimate_cost=lambda **_: 0.0,
    )
    assert isolated.load().bytes_put == 0


