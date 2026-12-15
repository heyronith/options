from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq
import pytest

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.parquet_writer import LocalParquetPublisher, PRODUCER_VERSION
from optionsbeta.storage.records import ObservationKind, StoredUnderlyingQuote
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence


def _quote(fence: RightsFence, *, sequence: int, kind: ObservationKind) -> StoredUnderlyingQuote:
    token = fence.mark_trusted_synthetic(f"trusted-synthetic:q{sequence}")
    return StoredUnderlyingQuote(
        producer_version=PRODUCER_VERSION,
        run_id="run-1",
        clock_domain_id="domain-a",
        sequence=sequence,
        session_date="2026-12-15",
        symbol="SIM",
        instrument_id="SIM-1",
        source_ns=1_000 + sequence,
        request_ns=1_100 + sequence,
        receipt_ns=1_200 + sequence,
        available_ns=1_300 + sequence,
        cutoff_ns=1_300 + sequence,
        provider_as_of_ns=None,
        bid="1.00",
        ask="1.05",
        bid_size=1,
        ask_size=2,
        observation_kind=kind,
        provenance=Provenance.TRUSTED_SYNTHETIC,
        trust_token=token,
        mono_delta_ns=10,
    )


def test_atomic_publish_and_manifest_only_reads(tmp_path: Path) -> None:
    fence = RightsFence()
    publisher = LocalParquetPublisher(tmp_path, fence=fence)
    entry = publisher.publish(
        [
            _quote(fence, sequence=1, kind=ObservationKind.SOURCE_CHANGE),
            _quote(fence, sequence=2, kind=ObservationKind.REOBSERVATION),
        ]
    )
    assert entry.row_count == 2
    paths = publisher.manifests.committed_paths(dataset="underlying_quotes")
    assert len(paths) == 1
    assert paths[0].exists()
    table = pq.ParquetFile(paths[0]).read()
    assert table.num_rows == 2
    # Uncommitted orphan is invisible to manifest readers.
    orphan = tmp_path / "datasets" / "underlying_quotes" / "session_date=2026-12-15" / "orphan.parquet"
    orphan.parent.mkdir(parents=True, exist_ok=True)
    orphan.write_bytes(b"not-a-real-parquet")
    assert publisher.manifests.committed_paths() == paths


def test_denies_real_provenance(tmp_path: Path) -> None:
    fence = RightsFence()
    publisher = LocalParquetPublisher(tmp_path, fence=fence)
    bad = StoredUnderlyingQuote(
        producer_version=PRODUCER_VERSION,
        run_id="run-1",
        clock_domain_id="domain-a",
        sequence=1,
        session_date="2026-12-15",
        symbol="SIM",
        instrument_id="SIM-1",
        source_ns=1,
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
    fence = RightsFence()
    budgets = StorageBudgets(free_space_reserve_bytes=1)
    publisher = LocalParquetPublisher(tmp_path, fence=fence, budgets=budgets)
    first = publisher.publish([_quote(fence, sequence=1, kind=ObservationKind.SOURCE_CHANGE)])
    # Force a conflicting re-publish of the same object key via manifest API.
    from optionsbeta.storage.manifest import CommitManifest, ManifestEntry

    conflict = ManifestEntry(
        object_key=first.object_key,
        checksum_sha256="0" * 64,
        schema_version=1,
        dataset=first.dataset,
        session_date=first.session_date,
        row_count=1,
        producer_run_id=first.producer_run_id,
        byte_size=1,
    )
    with pytest.raises(ValueError, match="conflicting checksum"):
        publisher.manifests.publish(
            CommitManifest(manifest_id="x", schema_version=1, entries=(conflict,))
        )
