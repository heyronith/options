from __future__ import annotations

from pathlib import Path

import pytest

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.manifest import CommitManifest, ManifestEntry
from optionsbeta.storage.parquet_writer import LocalParquetPublisher, batch_content_hash
from optionsbeta.storage.records import ObservationKind
from optionsbeta.storage.rights import Provenance, RightsDenied


def test_atomic_publish_idempotent_and_verified_reads(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    rows = [
        make_trusted_underlying(fence, sequence=1, available_ns=1000, observation_kind=ObservationKind.SOURCE_CHANGE),
        make_trusted_underlying(fence, sequence=2, available_ns=2000, observation_kind=ObservationKind.REOBSERVATION),
    ]
    first = publisher.publish(rows)
    second = publisher.publish(rows)  # retry same batch
    assert first.object_key == second.object_key
    assert first.content_hash == second.content_hash == batch_content_hash(rows)
    paths = publisher.verified_paths(dataset="underlying_quotes")
    assert len(paths) == 1
    orphan = (
        tmp_path
        / "data"
        / "datasets"
        / "underlying_quotes"
        / "session_date=2026-12-15"
        / "run=synth-run"
        / "orphan.parquet"
    )
    orphan.parent.mkdir(parents=True, exist_ok=True)
    orphan.write_bytes(b"not-a-real-parquet")
    assert publisher.cleanup_orphans() >= 1
    assert not orphan.exists()
    assert publisher.verified_paths() == paths


def test_denies_real_provenance(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    from optionsbeta.storage.records import StoredUnderlyingQuote
    from optionsbeta.storage.parquet_writer import PRODUCER_VERSION

    bad = StoredUnderlyingQuote(
        producer_version=PRODUCER_VERSION,
        run_id="run-1",
        clock_domain_id="domain-a",
        sequence=1,
        session_date="2026-12-15",
        symbol="SIM",
        instrument_id="SIM-1",
        source_ns=1,
        request_ns=1,
        receipt_ns=2,
        available_ns=3,
        cutoff_ns=3,
        bid="1.00",
        ask="1.05",
        observation_kind=ObservationKind.SOURCE_CHANGE,
        provenance=Provenance.REAL,
    )
    with pytest.raises(RightsDenied):
        publisher.publish([bad])


def test_conflicting_checksum_rejected(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    first = publisher.publish(
        [make_trusted_underlying(fence, sequence=1, available_ns=1000)]
    )
    conflict = ManifestEntry(
        object_key=first.object_key,
        checksum_sha256="0" * 64,
        schema_version=1,
        dataset=first.dataset,
        session_date=first.session_date,
        row_count=1,
        producer_run_id=first.producer_run_id,
        byte_size=1,
        content_hash="different",
    )
    with pytest.raises(ValueError, match="conflicting"):
        publisher.manifests.publish(
            CommitManifest(manifest_id="x", schema_version=1, entries=(conflict,))
        )
