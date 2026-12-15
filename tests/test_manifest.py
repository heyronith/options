from __future__ import annotations

from pathlib import Path

from optionsbeta.storage.manifest import CommitManifest, ManifestEntry, ManifestStore


def test_manifest_atomic_merge(tmp_path: Path) -> None:
    store = ManifestStore(tmp_path)
    first = ManifestEntry(
        object_key="datasets/a/part-1.parquet",
        checksum_sha256="a" * 64,
        schema_version=1,
        dataset="a",
        session_date="2026-12-15",
        row_count=3,
        producer_run_id="run",
        byte_size=10,
    )
    store.publish(CommitManifest(manifest_id="m1", schema_version=1, entries=(first,)))
    second = ManifestEntry(
        object_key="datasets/a/part-2.parquet",
        checksum_sha256="b" * 64,
        schema_version=1,
        dataset="a",
        session_date="2026-12-15",
        row_count=4,
        producer_run_id="run",
        byte_size=11,
    )
    store.publish(CommitManifest(manifest_id="m2", schema_version=1, entries=(second,)))
    loaded = store.load()
    assert loaded is not None
    assert len(loaded.entries) == 2
    assert store.committed_paths("a") == [
        tmp_path / "datasets/a/part-1.parquet",
        tmp_path / "datasets/a/part-2.parquet",
    ]
