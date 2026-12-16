"""Synthetic-only R2 publisher: sealed parts then manifest-last commit.

Uploads only ``Provenance.TRUSTED_SYNTHETIC`` records that pass the rights fence.
Readers must use the remote commit manifest — never raw key globs.
"""

from __future__ import annotations

import io
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

import pyarrow.parquet as pq

from optionsbeta.storage.manifest import CommitManifest, ManifestEntry
from optionsbeta.storage.parquet_writer import PRODUCER_VERSION, batch_content_hash
from optionsbeta.storage.r2_client import ObjectStore, R2UsageStats, _sha256_hex
from optionsbeta.storage.records import (
    StoredCandle,
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredRecord,
    StoredUnderlyingQuote,
)
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, Sink
from optionsbeta.storage.schemas_arrow import (
    CANDLE_SCHEMA,
    DECISION_FRAME_SCHEMA,
    OPTION_SCHEMA,
    UNDERLYING_SCHEMA,
    schemas_types_equal,
)
from optionsbeta.storage.seal_material import seal_material

_HEAD_KEY = "commits/HEAD.json"
_MANIFEST_PREFIX = "commits/manifest-"


@dataclass(frozen=True, slots=True)
class RemotePublishResult:
    entry: ManifestEntry
    object_key: str
    checksum_sha256: str
    bytes_uploaded: int
    reused_existing: bool
    manifest_key: str


def head_key() -> str:
    return _HEAD_KEY


class RemoteManifestStore:
    """Immutable content-addressed manifests + mutable HEAD pointer (single publisher)."""

    def __init__(self, store: ObjectStore) -> None:
        self._store = store

    def _read_head(self) -> str | None:
        raw = self._store.get_bytes(_HEAD_KEY)
        if raw is None:
            return None
        payload = json.loads(raw.decode("utf-8"))
        key = str(payload.get("manifest_key", ""))
        return key or None

    def load(self) -> CommitManifest | None:
        manifest_key = self._read_head()
        if manifest_key is None:
            return None
        raw = self._store.get_bytes(manifest_key)
        if raw is None:
            raise ValueError("HEAD points to missing manifest object")
        return CommitManifest.from_dict(json.loads(raw.decode("utf-8")))

    def find(self, object_key: str) -> ManifestEntry | None:
        manifest = self.load()
        if manifest is None:
            return None
        for entry in manifest.entries:
            if entry.object_key == object_key:
                return entry
        return None

    def publish(self, manifest: CommitManifest) -> tuple[CommitManifest, str]:
        existing = self.load()
        merged: dict[str, ManifestEntry] = {}
        if existing is not None:
            for entry in existing.entries:
                merged[entry.object_key] = entry
        for entry in manifest.entries:
            prior = merged.get(entry.object_key)
            if prior is not None:
                if (
                    prior.checksum_sha256 != entry.checksum_sha256
                    or prior.content_hash != entry.content_hash
                    or prior.row_count != entry.row_count
                ):
                    raise ValueError(
                        f"duplicate object_key with conflicting identity: {entry.object_key}"
                    )
                continue
            for other in merged.values():
                if (
                    other.content_hash
                    and entry.content_hash
                    and other.content_hash == entry.content_hash
                    and other.object_key != entry.object_key
                ):
                    raise ValueError("content_hash already committed under another key")
            merged[entry.object_key] = entry
        final = CommitManifest(
            manifest_id=manifest.manifest_id,
            schema_version=manifest.schema_version,
            entries=tuple(sorted(merged.values(), key=lambda item: item.object_key)),
        )
        payload = json.dumps(final.to_dict(), sort_keys=True, separators=(",", ":")).encode("utf-8")
        digest = _sha256_hex(payload)
        manifest_key = f"{_MANIFEST_PREFIX}{digest}.json"
        if self._store.head(manifest_key) is None:
            self._store.put_bytes(
                manifest_key,
                payload,
                content_type="application/json",
                immutable=True,
            )
        head_payload = json.dumps(
            {"manifest_key": manifest_key, "sha256": digest},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        self._store.put_bytes(
            _HEAD_KEY,
            head_payload,
            content_type="application/json",
            immutable=False,
        )
        return final, manifest_key


def _table_for(records: Sequence[StoredRecord]):
    from optionsbeta.storage import parquet_writer as pw

    if isinstance(records[0], StoredDecisionFrame):
        assert all(isinstance(item, StoredDecisionFrame) for item in records)
        return pw._decision_frame_table(records), DECISION_FRAME_SCHEMA
    if isinstance(records[0], StoredCandle):
        assert all(isinstance(item, StoredCandle) for item in records)
        return pw._candle_table(records), CANDLE_SCHEMA  # type: ignore[arg-type]
    if isinstance(records[0], StoredOptionQuote):
        assert all(isinstance(item, StoredOptionQuote) for item in records)
        return pw._option_table(records), OPTION_SCHEMA  # type: ignore[arg-type]
    assert all(isinstance(item, StoredUnderlyingQuote) for item in records)
    return pw._underlying_table(records), UNDERLYING_SCHEMA  # type: ignore[arg-type]


class SyntheticR2Publisher:
    """Encode sealed synthetic batches to Parquet and commit via remote manifest."""

    def __init__(self, store: ObjectStore, *, fence: RightsFence) -> None:
        self._store = store
        self._fence = fence
        self._manifests = RemoteManifestStore(store)

    @property
    def stats(self) -> R2UsageStats | None:
        return getattr(self._store, "stats", None)

    def publish(self, records: Sequence[StoredRecord]) -> RemotePublishResult:
        if not records:
            raise ValueError("records must be non-empty")
        dataset = records[0].dataset
        session_date = records[0].session_date
        run_id = records[0].run_id
        if any(
            item.dataset != dataset
            or item.session_date != session_date
            or item.run_id != run_id
            or item.producer_version != PRODUCER_VERSION
            for item in records
        ):
            raise ValueError("inconsistent dataset/session/run/version in batch")

        for item in records:
            if item.provenance is not Provenance.TRUSTED_SYNTHETIC:
                raise RightsDenied("R2 synthetic publisher rejects non-trusted_synthetic provenance")
            self._fence.allow_persist(
                item.provenance,
                Sink.PARQUET,
                trust_token=item.trust_token,
                payload=seal_material(item),
            )

        content_hash = batch_content_hash(records)
        object_key = (
            f"datasets/{dataset}/session_date={session_date}/"
            f"run={run_id}/batch-{content_hash}.parquet"
        )
        existing = self._manifests.find(object_key)
        if existing is not None:
            head = self._store.head(object_key)
            if head is None:
                raise ValueError("manifest entry missing in R2; run orphan recovery")
            if head.checksum_sha256 and head.checksum_sha256 != existing.checksum_sha256:
                raise ValueError("committed R2 object checksum mismatch")
            return RemotePublishResult(
                entry=existing,
                object_key=object_key,
                checksum_sha256=existing.checksum_sha256,
                bytes_uploaded=0,
                reused_existing=True,
                manifest_key=self._manifests._read_head() or "",
            )

        table, expected_schema = _table_for(records)
        if not schemas_types_equal(table.schema, expected_schema):
            raise ValueError("arrow schema mismatch against explicit dataset schema")
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="zstd")
        raw = buf.getvalue()
        reopened = pq.ParquetFile(io.BytesIO(raw))
        if not schemas_types_equal(reopened.schema_arrow, expected_schema):
            raise ValueError("parquet footer schema type validation failed")
        if reopened.metadata.num_rows != len(records):
            raise ValueError("parquet row count mismatch after encode")
        file_digest = _sha256_hex(raw)

        prior = self._store.head(object_key)
        uploaded = 0
        if prior is not None:
            if prior.checksum_sha256 and prior.checksum_sha256 != file_digest:
                raise RightsDenied(f"immutable key conflict with different content: {object_key}")
        else:
            self._store.put_bytes(
                object_key,
                raw,
                content_type="application/vnd.apache.parquet",
                immutable=True,
            )
            uploaded = len(raw)

        entry = ManifestEntry(
            object_key=object_key,
            checksum_sha256=file_digest,
            schema_version=int(records[0].schema_version),
            dataset=dataset,
            session_date=session_date,
            row_count=len(records),
            producer_run_id=run_id,
            byte_size=len(raw),
            content_hash=content_hash,
        )
        _, manifest_key = self._manifests.publish(
            CommitManifest(manifest_id=f"r2-{run_id}", schema_version=1, entries=(entry,))
        )
        head = self._store.head(object_key)
        if head is None:
            raise ValueError("part missing after manifest publish")
        return RemotePublishResult(
            entry=entry,
            object_key=object_key,
            checksum_sha256=file_digest,
            bytes_uploaded=uploaded,
            reused_existing=prior is not None,
            manifest_key=manifest_key,
        )

    def orphan_keys(self, *, prefix: str = "datasets/") -> list[str]:
        committed = {
            entry.object_key
            for entry in (self._manifests.load().entries if self._manifests.load() else ())
        }
        if hasattr(self._store, "_objects"):
            return sorted(
                key
                for key in self._store._objects  # type: ignore[attr-defined]
                if key.startswith(prefix) and key.endswith(".parquet") and key not in committed
            )
        return []

    def cleanup_orphans(self) -> int:
        removed = 0
        for key in self.orphan_keys():
            self._store.delete(key)
            removed += 1
        return removed


def materialize_committed(
    store: ObjectStore,
    *,
    dest: Path,
    dataset: str | None = None,
) -> list[Path]:
    """Download committed parquet objects for DuckDB / replay (checksum verified)."""
    manifests = RemoteManifestStore(store)
    manifest = manifests.load()
    if manifest is None:
        return []
    dest.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    for entry in manifest.entries:
        if dataset is not None and entry.dataset != dataset:
            continue
        raw = store.get_bytes(entry.object_key)
        if raw is None:
            raise ValueError(f"missing committed object: {entry.object_key}")
        if _sha256_hex(raw) != entry.checksum_sha256:
            raise ValueError(f"checksum mismatch for {entry.object_key}")
        local = dest / entry.object_key
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_bytes(raw)
        paths.append(local)
    return paths
