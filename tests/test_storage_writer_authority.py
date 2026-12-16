from __future__ import annotations

import hashlib
import threading
import time
from pathlib import Path

from optionsbeta.storage.analytics_tap import AnalyticsTap
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher, row_content_digest, row_identity
from optionsbeta.storage.publish_worker import seal_and_publish_partitioned
from optionsbeta.storage.replay_loader import load_committed
from optionsbeta.storage.writer_authority import authority_for, hold_writer


def _publisher(tmp_path: Path):
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    return fence, publisher


def _start_tap(fence, publisher, records, barrier: threading.Barrier) -> AnalyticsTap:
    def on_batch(batch) -> None:
        barrier.wait(timeout=5)
        seal_and_publish_partitioned(batch, fence=fence, publisher=publisher)

    tap = AnalyticsTap(
        fence=fence,
        on_batch=on_batch,
        budgets=StorageBudgets(analytics_queue_max_items=32, free_space_reserve_bytes=1),
    )
    tap.start_worker()
    for record in records:
        tap.try_enqueue(record)
    return tap


def test_overlapping_disjoint_publication_preserves_both_commits(tmp_path: Path) -> None:
    fence, publisher = _publisher(tmp_path)
    left = [
        make_trusted_underlying(fence, sequence=i, available_ns=10_000 + i, run_id="run-a")
        for i in range(1, 5)
    ]
    right = [
        make_trusted_underlying(fence, sequence=i, available_ns=20_000 + i, run_id="run-b")
        for i in range(1, 5)
    ]
    barrier = threading.Barrier(2)
    first = _start_tap(fence, publisher, left, barrier)
    second = _start_tap(fence, publisher, right, barrier)
    first.close(wait=True)
    second.close(wait=True)

    assert first.stats.worker_failed == 0, first.stats.failure_summary()
    assert second.stats.worker_failed == 0, second.stats.failure_summary()
    assert first.stats.undrained == 0
    assert second.stats.undrained == 0
    assert authority_for(publisher.root).max_occupancy == 1
    assert authority_for(publisher.root).occupancy == 0

    loaded = load_committed(tmp_path / "data", fence=fence)
    identities = {row_identity(item.record) for item in loaded}
    assert {row_identity(item) for item in left + right} <= identities
    for record in left + right:
        assert fence.catalog.contains(record.trust_token)
    paths = publisher.verified_paths()
    assert len(paths) == 2
    manifest = publisher.manifests.load()
    assert manifest is not None
    assert {entry.producer_run_id for entry in manifest.entries} == {"run-a", "run-b"}
    for entry in manifest.entries:
        path = publisher.root / entry.object_key
        assert path.is_file()
        assert hashlib.sha256(path.read_bytes()).hexdigest() == entry.checksum_sha256


def test_overlapping_duplicate_publication_is_idempotent(tmp_path: Path) -> None:
    fence, publisher = _publisher(tmp_path)
    rows = [
        make_trusted_underlying(fence, sequence=i, available_ns=30_000 + i, run_id="run-dup")
        for i in range(1, 4)
    ]
    barrier = threading.Barrier(2)
    first = _start_tap(fence, publisher, rows, barrier)
    second = _start_tap(fence, publisher, rows, barrier)
    first.close(wait=True)
    second.close(wait=True)

    assert first.stats.worker_failed == 0, first.stats.failure_summary()
    assert second.stats.worker_failed == 0, second.stats.failure_summary()
    assert authority_for(publisher.root).max_occupancy == 1
    loaded = load_committed(tmp_path / "data", fence=fence)
    assert len({row_identity(item.record) for item in loaded}) == len(rows)
    assert len({row_content_digest(item.record) for item in loaded}) == len(rows)
    assert len(publisher.verified_paths()) == 1
    for record in rows:
        assert fence.catalog.contains(record.trust_token)
    publisher.publish(rows)
    assert len(publisher.verified_paths()) == 1


def test_owner_loop_enqueue_does_not_wait_on_writer_lock(tmp_path: Path) -> None:
    fence, publisher = _publisher(tmp_path)
    tap = AnalyticsTap(
        fence=fence,
        on_batch=lambda batch: seal_and_publish_partitioned(batch, fence=fence, publisher=publisher),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    held = threading.Event()
    release = threading.Event()

    def holder() -> None:
        with hold_writer(publisher.root):
            held.set()
            release.wait(timeout=5)

    thread = threading.Thread(target=holder)
    thread.start()
    assert held.wait(timeout=2)
    record = make_trusted_underlying(fence, sequence=1, available_ns=40_000)
    started = time.perf_counter()
    result = tap.try_enqueue(record)
    elapsed = time.perf_counter() - started
    release.set()
    thread.join(timeout=2)
    assert result.value == "accepted"
    assert elapsed < 0.05
    tap.start_worker()
    tap.close(wait=True)
    assert tap.stats.worker_failed == 0, tap.stats.failure_summary()
    assert tap.stats.undrained == 0
    assert publisher.verified_paths()


def test_worker_failure_captures_bounded_diagnostics(tmp_path: Path) -> None:
    fence, _publisher_obj = _publisher(tmp_path)

    def boom(_batch) -> None:
        raise RuntimeError("synthetic worker boom")

    tap = AnalyticsTap(fence=fence, on_batch=boom)
    tap.start_worker()
    tap.try_enqueue(make_trusted_underlying(fence, sequence=1, available_ns=50_000))
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline and tap.stats.worker_failed == 0:
        time.sleep(0.01)
    tap.close(wait=True)
    assert tap.stats.worker_failed >= 1
    failure = tap.stats.last_worker_failure
    assert failure is not None
    assert failure.error_type == "RuntimeError"
    assert "synthetic worker boom" in failure.message
    assert "RuntimeError" in failure.traceback
    assert len(failure.message) <= 512
    assert len(failure.traceback) <= 4096


def test_targeted_isolation_under_repeated_concurrency(tmp_path: Path) -> None:
    for index in range(8):
        run_root = tmp_path / f"repeat-{index}"
        fence, publisher = _publisher(run_root)
        barrier = threading.Barrier(2)
        left = [
            make_trusted_underlying(fence, sequence=i, available_ns=60_000 + i, run_id="left")
            for i in range(1, 3)
        ]
        right = [
            make_trusted_underlying(fence, sequence=i, available_ns=70_000 + i, run_id="right")
            for i in range(1, 3)
        ]
        first = _start_tap(fence, publisher, left, barrier)
        second = _start_tap(fence, publisher, right, barrier)
        first.close(wait=True)
        second.close(wait=True)
        assert first.stats.worker_failed == 0, first.stats.failure_summary()
        assert second.stats.worker_failed == 0, second.stats.failure_summary()
        loaded = load_committed(run_root / "data", fence=fence)
        assert len(loaded) == 4
        assert len(publisher.verified_paths()) == 2
