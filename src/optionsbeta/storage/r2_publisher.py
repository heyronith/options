"""Synthetic-only R2 publisher: sealed parts then manifest-last commit.

Uploads only ``Provenance.TRUSTED_SYNTHETIC`` records that pass the rights fence.
Readers must use the remote commit manifest — never raw key globs.
"""

from __future__ import annotations

import fcntl
import io
import json
import threading
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, Sequence

import pyarrow.parquet as pq

from optionsbeta.storage.analytics_tap import TapItem
from optionsbeta.storage.manifest import CommitManifest, ManifestEntry
from optionsbeta.storage.parquet_writer import (
    PRODUCER_VERSION,
    batch_content_hash,
    row_content_digest,
    row_identity,
)
from optionsbeta.storage.pending import PendingCapture
from optionsbeta.storage.producer import TrustedSyntheticProducer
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
_DEFAULT_LIST_CAP = 500
_DEFAULT_OBJECT_BYTES = 8 * 1024 * 1024
_DEFAULT_PUBLISHER_LOCK = Path(".local/r2_publisher.lock")
_PUBLISHER_THREAD_LOCK = threading.RLock()
_PUBLISHER_LOCK_DEPTH = threading.local()


@contextmanager
def exclusive_publisher_lock(path: Path | None = None) -> Iterator[None]:
    """Serialize manifest CAS, publish, and orphan cleanup across threads/processes."""
    depth = int(getattr(_PUBLISHER_LOCK_DEPTH, "n", 0))
    if depth:
        _PUBLISHER_LOCK_DEPTH.n = depth + 1
        try:
            yield
        finally:
            _PUBLISHER_LOCK_DEPTH.n = depth
        return
    lock_path = Path(path) if path is not None else _DEFAULT_PUBLISHER_LOCK
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with _PUBLISHER_THREAD_LOCK:
        handle = open(lock_path, "a+", encoding="utf-8")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            _PUBLISHER_LOCK_DEPTH.n = 1
            yield
        finally:
            _PUBLISHER_LOCK_DEPTH.n = 0
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()


def assert_safe_object_key(object_key: str) -> None:
    if not object_key or object_key.startswith("/") or ".." in object_key.split("/"):
        raise ValueError(f"unsafe object key: {object_key}")


@dataclass(frozen=True, slots=True)
class RemotePublishResult:
    entry: ManifestEntry
    object_key: str
    checksum_sha256: str
    bytes_uploaded: int
    reused_existing: bool
    manifest_key: str


@dataclass(frozen=True, slots=True)
class _HeadPointer:
    manifest_key: str
    sha256: str
    etag: str | None


class RemoteManifestStore:
    """Immutable content-addressed manifests + CAS-protected HEAD pointer."""

    def __init__(self, store: ObjectStore, *, lock_path: Path | None = None) -> None:
        self._store = store
        self._lock_path = lock_path

    def snapshot_head(self) -> _HeadPointer | None:
        """One coherent HEAD body+etag snapshot (head/get/head must agree)."""
        first = self._store.head(_HEAD_KEY)
        raw = self._store.get_bytes(_HEAD_KEY, max_bytes=_DEFAULT_OBJECT_BYTES)
        second = self._store.head(_HEAD_KEY)
        if first is None and raw is None and second is None:
            return None
        if first is None or raw is None or second is None:
            raise ValueError("HEAD snapshot incoherent")
        if first.etag != second.etag:
            raise ValueError("HEAD changed during snapshot")
        payload = json.loads(raw.decode("utf-8"))
        key = str(payload.get("manifest_key", ""))
        digest = str(payload.get("sha256", ""))
        if not key or not digest:
            raise ValueError("HEAD missing manifest_key/sha256")
        expected_key = f"{_MANIFEST_PREFIX}{digest}.json"
        if key != expected_key:
            raise ValueError("HEAD manifest_key does not match sha256 digest")
        if not second.etag:
            raise ValueError("HEAD etag missing")
        return _HeadPointer(manifest_key=key, sha256=digest, etag=second.etag)

    def _read_head(self) -> _HeadPointer | None:
        return self.snapshot_head()

    def load_snapshot(self) -> tuple[CommitManifest | None, _HeadPointer | None]:
        pointer = self.snapshot_head()
        if pointer is None:
            return None, None
        raw = self._store.get_bytes(pointer.manifest_key, max_bytes=_DEFAULT_OBJECT_BYTES)
        if raw is None:
            raise ValueError("HEAD points to missing manifest object")
        if _sha256_hex(raw) != pointer.sha256:
            raise ValueError("manifest body digest mismatch vs HEAD sha256")
        return CommitManifest.from_dict(json.loads(raw.decode("utf-8"))), pointer

    def load(self) -> CommitManifest | None:
        manifest, _pointer = self.load_snapshot()
        return manifest

    def find(self, object_key: str) -> ManifestEntry | None:
        manifest = self.load()
        if manifest is None:
            return None
        for entry in manifest.entries:
            if entry.object_key == object_key:
                return entry
        return None

    def publish(self, manifest: CommitManifest) -> tuple[CommitManifest, str]:
        with exclusive_publisher_lock(self._lock_path):
            return self._publish_locked(manifest)

    def _publish_locked(self, manifest: CommitManifest) -> tuple[CommitManifest, str]:
        existing, pointer = self.load_snapshot()
        # Test hook: inject a competing commit after the coherent snapshot.
        hook = getattr(self, "_after_snapshot", None)
        if callable(hook):
            hook()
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
        existing_manifest = self._store.head(manifest_key)
        if existing_manifest is None:
            self._store.put_bytes(
                manifest_key,
                payload,
                content_type="application/json",
                immutable=True,
            )
        else:
            body = self._store.get_bytes(manifest_key, max_bytes=_DEFAULT_OBJECT_BYTES)
            if body is None or _sha256_hex(body) != digest:
                raise ValueError("content-addressed manifest key conflict")
        head_payload = json.dumps(
            {"manifest_key": manifest_key, "sha256": digest},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        # CAS against the snapshot used to load ``existing`` — never a later HEAD reread.
        if pointer is None:
            self._store.put_bytes(
                _HEAD_KEY,
                head_payload,
                content_type="application/json",
                immutable=True,
                if_none_match=True,
            )
        else:
            if not pointer.etag:
                raise ValueError("HEAD etag missing; refusing CAS")
            self._store.put_bytes(
                _HEAD_KEY,
                head_payload,
                content_type="application/json",
                immutable=False,
                if_match=pointer.etag,
            )
        verified = self.snapshot_head()
        if verified is None or verified.sha256 != digest or verified.manifest_key != manifest_key:
            raise ValueError("HEAD verification failed after CAS")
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


def _identity_key(identity: tuple[str, str, str, int]) -> str:
    return "|".join(str(part) for part in identity)


def fetch_verified_object(
    store: ObjectStore,
    entry: ManifestEntry,
    *,
    max_bytes: int = _DEFAULT_OBJECT_BYTES,
) -> bytes:
    """HEAD-bound get with checksum verification before any caller spill."""
    assert_safe_object_key(entry.object_key)
    meta = store.head(entry.object_key)
    if meta is None:
        raise ValueError(f"missing committed object: {entry.object_key}")
    if meta.size_bytes > max_bytes:
        raise RightsDenied("committed object exceeds max_bytes bound")
    if entry.byte_size and meta.size_bytes != entry.byte_size:
        raise ValueError(f"size mismatch for {entry.object_key}")
    raw = store.get_bytes(entry.object_key, max_bytes=max_bytes)
    if raw is None:
        raise ValueError(f"missing committed object: {entry.object_key}")
    if _sha256_hex(raw) != entry.checksum_sha256:
        raise ValueError(f"checksum mismatch for {entry.object_key}")
    return raw


class SyntheticR2Publisher:
    """Encode sealed synthetic batches to Parquet and commit via remote manifest."""

    def __init__(
        self,
        store: ObjectStore,
        *,
        fence: RightsFence,
        lock_path: Path | None = None,
    ) -> None:
        self._store = store
        self._fence = fence
        self._lock_path = lock_path
        self._manifests = RemoteManifestStore(store, lock_path=lock_path)
        # Lazy per-run identity — never fetch the whole shared-bucket corpus on init.
        self._identity_index: dict[str, str] = {}
        self._loaded_runs: set[str] = set()
        self._identity_dirty_runs: set[str] = set()

    @property
    def stats(self) -> R2UsageStats | None:
        return getattr(self._store, "stats", None)

    def _ensure_run_identity(self, run_id: str) -> None:
        if run_id in self._identity_dirty_runs or run_id not in self._loaded_runs:
            # Drop prior rows for this run, then reload from selected manifest entries.
            drop = [key for key in self._identity_index if key.split("|", 2)[1] == run_id]
            for key in drop:
                del self._identity_index[key]
            self._identity_index.update(self._rebuild_identity_index(run_id=run_id))
            self._loaded_runs.add(run_id)
            self._identity_dirty_runs.discard(run_id)

    def _rebuild_identity_index(self, *, run_id: str | None = None) -> dict[str, str]:
        from optionsbeta.storage.replay_loader import (
            _row_to_candle,
            _row_to_decision_frame,
            _row_to_option,
            _row_to_underlying,
        )

        builders = {
            "underlying_quotes": _row_to_underlying,
            "option_quotes": _row_to_option,
            "candles": _row_to_candle,
            "decision_frames": _row_to_decision_frame,
        }
        index: dict[str, str] = {}
        manifest = self._manifests.load()
        if manifest is None:
            return index
        for entry in manifest.entries:
            if run_id is not None and entry.producer_run_id != run_id:
                continue
            builder = builders.get(entry.dataset)
            if builder is None:
                raise ValueError(f"unknown dataset in manifest: {entry.dataset}")
            raw = fetch_verified_object(self._store, entry)
            for row in pq.ParquetFile(io.BytesIO(raw)).read().to_pylist():
                record = builder(row)
                index[_identity_key(row_identity(record))] = row_content_digest(record)
        return index

    def publish(self, records: Sequence[StoredRecord]) -> RemotePublishResult:
        with exclusive_publisher_lock(self._lock_path):
            return self._publish_locked(records)

    def _publish_locked(self, records: Sequence[StoredRecord]) -> RemotePublishResult:
        if not records:
            raise ValueError("records must be non-empty")
        dataset = records[0].dataset
        session_date = records[0].session_date
        run_id = records[0].run_id
        self._ensure_run_identity(run_id)
        if any(
            item.dataset != dataset
            or item.session_date != session_date
            or item.run_id != run_id
            or item.producer_version != PRODUCER_VERSION
            for item in records
        ):
            raise ValueError("inconsistent dataset/session/run/version in batch")

        seen_seq: set[tuple[str, int]] = set()
        new_records: list[StoredRecord] = []
        for item in records:
            if item.provenance is not Provenance.TRUSTED_SYNTHETIC:
                raise RightsDenied("R2 synthetic publisher rejects non-trusted_synthetic provenance")
            self._fence.allow_persist(
                item.provenance,
                Sink.PARQUET,
                trust_token=item.trust_token,
                payload=seal_material(item),
            )
            key = (item.symbol, item.sequence)
            if key in seen_seq:
                raise ValueError(f"conflicting sequence reuse in batch: {key}")
            seen_seq.add(key)
            identity = row_identity(item)
            digest = row_content_digest(item)
            prior = self._identity_index.get(_identity_key(identity))
            if prior is not None and prior != digest:
                raise ValueError(f"conflicting committed identity: {identity}")
            if prior is None:
                new_records.append(item)

        content_hash = batch_content_hash(records)
        object_key = (
            f"datasets/{dataset}/session_date={session_date}/"
            f"run={run_id}/batch-{content_hash}.parquet"
        )
        existing = self._manifests.find(object_key)
        if existing is not None:
            fetch_verified_object(self._store, existing)
            self._identity_dirty_runs.add(run_id)
            self._ensure_run_identity(run_id)
            pointer = self._manifests._read_head()
            return RemotePublishResult(
                entry=existing,
                object_key=object_key,
                checksum_sha256=existing.checksum_sha256,
                bytes_uploaded=0,
                reused_existing=True,
                manifest_key=pointer.manifest_key if pointer else "",
            )

        if not new_records:
            # Entire batch already durable under prior parts — idempotent no-op.
            for entry in self._manifests.load().entries if self._manifests.load() else ():
                if entry.dataset == dataset and entry.producer_run_id == run_id:
                    pointer = self._manifests._read_head()
                    return RemotePublishResult(
                        entry=entry,
                        object_key=entry.object_key,
                        checksum_sha256=entry.checksum_sha256,
                        bytes_uploaded=0,
                        reused_existing=True,
                        manifest_key=pointer.manifest_key if pointer else "",
                    )
            raise ValueError("identity index claims rows committed but manifest missing")

        # Publish only novel rows (partial-overlap dedup).
        records = tuple(new_records)
        content_hash = batch_content_hash(records)
        object_key = (
            f"datasets/{dataset}/session_date={session_date}/"
            f"run={run_id}/batch-{content_hash}.parquet"
        )
        existing = self._manifests.find(object_key)
        if existing is not None:
            self._identity_dirty_runs.add(run_id)
            self._ensure_run_identity(run_id)
            pointer = self._manifests._read_head()
            return RemotePublishResult(
                entry=existing,
                object_key=object_key,
                checksum_sha256=existing.checksum_sha256,
                bytes_uploaded=0,
                reused_existing=True,
                manifest_key=pointer.manifest_key if pointer else "",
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
            body = self._store.get_bytes(object_key, max_bytes=_DEFAULT_OBJECT_BYTES)
            if body is None or _sha256_hex(body) != file_digest:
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
        self._fence.allow_persist(
            Provenance.TRUSTED_SYNTHETIC,
            Sink.MANIFEST,
            trust_token=records[0].trust_token,
            payload=seal_material(records[0]),
        )
        _, manifest_key = self._manifests._publish_locked(
            CommitManifest(manifest_id=f"r2-{run_id}", schema_version=1, entries=(entry,))
        )
        self._identity_dirty_runs.add(run_id)
        self._ensure_run_identity(run_id)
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

    def orphan_keys(
        self,
        *,
        prefix: str = "datasets/",
        run_id: str | None = None,
        max_keys: int = _DEFAULT_LIST_CAP,
    ) -> list[str]:
        """Bounded listing of parquet keys not present in the committed manifest."""
        with exclusive_publisher_lock(self._lock_path):
            return self._orphan_keys_locked(prefix=prefix, run_id=run_id, max_keys=max_keys)

    def _orphan_keys_locked(
        self,
        *,
        prefix: str,
        run_id: str | None,
        max_keys: int,
    ) -> list[str]:
        if ".." in prefix or prefix.startswith("/"):
            raise ValueError(f"unsafe list prefix: {prefix}")
        committed = {
            entry.object_key
            for entry in (self._manifests.load().entries if self._manifests.load() else ())
        }
        for key in committed:
            assert_safe_object_key(key)
        listed = self._store.list_keys(prefix=prefix, max_keys=max_keys)
        out: list[str] = []
        for key in listed:
            if not key.endswith(".parquet"):
                continue
            if key in committed:
                continue
            if run_id is not None and f"/run={run_id}/" not in key:
                continue
            out.append(key)
        return sorted(out)

    def cleanup_orphans(
        self,
        *,
        prefix: str = "datasets/",
        run_id: str | None = None,
        max_keys: int = _DEFAULT_LIST_CAP,
    ) -> int:
        with exclusive_publisher_lock(self._lock_path):
            removed = 0
            for key in self._orphan_keys_locked(prefix=prefix, run_id=run_id, max_keys=max_keys):
                self._store.delete(key)
                removed += 1
            return removed



@dataclass(slots=True)
class R2PartitionPublishResult:
    sealed: list[StoredRecord] = field(default_factory=list)
    committed_partitions: int = 0
    committed_rows: int = 0


def seal_and_publish_r2_partitioned(
    items: Sequence[TapItem],
    *,
    fence: RightsFence,
    publisher: SyntheticR2Publisher,
) -> list[StoredRecord]:
    """Seal pending captures and publish partitions to synthetic R2."""
    producer = TrustedSyntheticProducer(fence)
    result = R2PartitionPublishResult()
    for item in items:
        if isinstance(item, PendingCapture):
            result.sealed.append(producer.materialize(item, persist_catalog=False))
        else:
            result.sealed.append(item)
    fence.catalog.flush()
    partitions: dict[tuple[str, str, str, int, str], list[StoredRecord]] = defaultdict(list)
    for record in result.sealed:
        key = (
            record.dataset,
            record.session_date,
            record.run_id,
            record.schema_version,
            record.producer_version,
        )
        partitions[key].append(record)
    for group in partitions.values():
        publisher.publish(group)
        result.committed_partitions += 1
        result.committed_rows += len(group)
    return result.sealed
