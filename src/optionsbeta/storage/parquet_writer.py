"""Local atomic Parquet publisher with stable batch identity and verified manifests."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from optionsbeta.storage.budgets import (
    BudgetExceeded,
    DurableCommitPressure,
    StorageBudgets,
    directory_byte_size,
    ensure_free_space,
)
from optionsbeta.storage.manifest import CommitManifest, ManifestEntry, ManifestStore
from optionsbeta.storage.records import (
    StoredCandle,
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredRecord,
    StoredUnderlyingQuote,
    decimal_to_str,
)
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, Sink, feed_for_record
from optionsbeta.storage.root_lock import (
    OwnershipError,
    RootLock,
    acquire_root_ownership,
    release_root_ownership,
)
from optionsbeta.storage.schemas_arrow import (
    CANDLE_SCHEMA,
    DECISION_FRAME_SCHEMA,
    OPTION_SCHEMA,
    OPTION_SCHEMA_V2,
    UNDERLYING_SCHEMA,
    expected_schema_for,
    schemas_types_equal,
)
from optionsbeta.storage.seal_material import seal_material
from optionsbeta.storage.writer_authority import hold_writer

PRODUCER_VERSION = "phase3-synthetic-1"

RowIdentity = tuple[str, str, str, int]  # dataset, run_id, symbol, sequence


def batch_content_hash(records: Sequence[StoredRecord]) -> str:
    """Stable identity for a batch: sorted canonical row digests."""
    digests = []
    for record in records:
        payload = record.model_dump(mode="json")
        digests.append(
            hashlib.sha256(
                json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest()
        )
    digests.sort()
    return hashlib.sha256("|".join(digests).encode("utf-8")).hexdigest()


def row_identity(record: StoredRecord) -> RowIdentity:
    return (record.dataset, record.run_id, record.symbol, int(record.sequence))


def row_content_digest(record: StoredRecord) -> str:
    payload = record.model_dump(mode="json")
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _safe_join(root: Path, object_key: str) -> Path:
    if object_key.startswith("/") or ".." in object_key.split("/"):
        raise ValueError(f"unsafe object key: {object_key}")
    path = (root / object_key).resolve()
    root_resolved = root.resolve()
    if root_resolved not in path.parents and path != root_resolved:
        raise ValueError(f"path escapes storage root: {object_key}")
    return path


def _i64(value: int | None) -> int | None:
    return None if value is None else int(value)


def _underlying_table(records: Sequence[StoredUnderlyingQuote]) -> pa.Table:
    arrays = {
        "schema_version": [r.schema_version for r in records],
        "producer_version": [r.producer_version for r in records],
        "dataset": [r.dataset for r in records],
        "run_id": [r.run_id for r in records],
        "clock_domain_id": [r.clock_domain_id for r in records],
        "sequence": [r.sequence for r in records],
        "session_date": [r.session_date for r in records],
        "symbol": [r.symbol for r in records],
        "instrument_id": [r.instrument_id for r in records],
        "source_ns": [r.source_ns for r in records],
        "request_ns": [_i64(r.request_ns) for r in records],
        "receipt_ns": [r.receipt_ns for r in records],
        "available_ns": [r.available_ns for r in records],
        "cutoff_ns": [r.cutoff_ns for r in records],
        "provider_as_of_ns": [_i64(r.provider_as_of_ns) for r in records],
        "stream_generation": [_i64(r.stream_generation) for r in records],
        "state_generation": [_i64(r.state_generation) for r in records],
        "polling_revision": [_i64(r.polling_revision) for r in records],
        "bid": [decimal_to_str(r.bid) for r in records],
        "ask": [decimal_to_str(r.ask) for r in records],
        "bid_size": [_i64(r.bid_size) for r in records],
        "ask_size": [_i64(r.ask_size) for r in records],
        "observation_kind": [r.observation_kind.value for r in records],
        "provenance": [r.provenance.value for r in records],
        "trust_token": [r.trust_token for r in records],
        "mono_delta_ns": [_i64(r.mono_delta_ns) for r in records],
        "gap_id": [r.gap_id for r in records],
    }
    return pa.Table.from_pydict(arrays, schema=UNDERLYING_SCHEMA)


def _option_table(records: Sequence[StoredOptionQuote]) -> pa.Table:
    base = _underlying_table(records)  # type: ignore[arg-type]
    extras = {
        "underlying": [r.underlying for r in records],
        "right": [r.right.value for r in records],
        "strike": [decimal_to_str(r.strike) for r in records],
        "expiration_ns": [r.expiration_ns for r in records],
        "contract_multiplier": [r.contract_multiplier for r in records],
        "exercise_style": [r.exercise_style for r in records],
        "settlement_type": [r.settlement_type for r in records],
        "terms_effective_ns": [r.terms_effective_ns for r in records],
    }
    schema_version = records[0].schema_version
    schema = OPTION_SCHEMA_V2 if schema_version >= 2 else OPTION_SCHEMA
    if schema_version >= 2:
        extras.update(
            {
                "implied_volatility": [decimal_to_str(r.implied_volatility) for r in records],
                "delta": [decimal_to_str(r.delta) for r in records],
                "gamma": [decimal_to_str(r.gamma) for r in records],
                "theta": [decimal_to_str(r.theta) for r in records],
                "vega": [decimal_to_str(r.vega) for r in records],
                "rho": [decimal_to_str(r.rho) for r in records],
                "volume": [decimal_to_str(r.volume) for r in records],
                "open_interest": [_i64(r.open_interest) for r in records],
                "last": [decimal_to_str(r.last) for r in records],
                "last_trade_ns": [_i64(r.last_trade_ns) for r in records],
            }
        )
    combined = {name: base.column(name).to_pylist() for name in base.schema.names}
    combined.update(extras)
    return pa.Table.from_pydict(combined, schema=schema)


def _candle_table(records: Sequence[StoredCandle]) -> pa.Table:
    arrays = {
        "schema_version": [r.schema_version for r in records],
        "producer_version": [r.producer_version for r in records],
        "dataset": [r.dataset for r in records],
        "run_id": [r.run_id for r in records],
        "clock_domain_id": [r.clock_domain_id for r in records],
        "sequence": [r.sequence for r in records],
        "session_date": [r.session_date for r in records],
        "symbol": [r.symbol for r in records],
        "instrument_id": [r.instrument_id for r in records],
        "start_ns": [r.start_ns for r in records],
        "end_ns": [r.end_ns for r in records],
        "open": [decimal_to_str(r.open) for r in records],
        "high": [decimal_to_str(r.high) for r in records],
        "low": [decimal_to_str(r.low) for r in records],
        "close": [decimal_to_str(r.close) for r in records],
        "volume": [decimal_to_str(r.volume) for r in records],
        "revision": [r.revision for r in records],
        "availability_ns": [r.availability_ns for r in records],
        "receipt_ns": [r.receipt_ns for r in records],
        "available_ns": [r.available_ns for r in records],
        "cutoff_ns": [r.cutoff_ns for r in records],
        "provider_as_of_ns": [_i64(r.provider_as_of_ns) for r in records],
        "observation_kind": [r.observation_kind.value for r in records],
        "provenance": [r.provenance.value for r in records],
        "trust_token": [r.trust_token for r in records],
        "gap_id": [r.gap_id for r in records],
    }
    return pa.Table.from_pydict(arrays, schema=CANDLE_SCHEMA)


def _decision_frame_table(records: Sequence[StoredDecisionFrame]) -> pa.Table:
    arrays = {
        "schema_version": [r.schema_version for r in records],
        "producer_version": [r.producer_version for r in records],
        "dataset": [r.dataset for r in records],
        "run_id": [r.run_id for r in records],
        "clock_domain_id": [r.clock_domain_id for r in records],
        "sequence": [r.sequence for r in records],
        "session_date": [r.session_date for r in records],
        "symbol": [r.symbol for r in records],
        "instrument_id": [r.instrument_id for r in records],
        "frame_kind": [r.frame_kind.value for r in records],
        "cutoff_ns": [r.cutoff_ns for r in records],
        "mono_ns": [r.mono_ns for r in records],
        "clock_ok": [r.clock_ok for r in records],
        "receipt_ns": [r.receipt_ns for r in records],
        "available_ns": [r.available_ns for r in records],
        "stream_generation": [_i64(r.stream_generation) for r in records],
        "state_generation": [_i64(r.state_generation) for r in records],
        "gap_id": [r.gap_id for r in records],
        "expected_json": [r.expected_json for r in records],
        "admitted_json": [r.admitted_json for r in records],
        "missing_json": [r.missing_json for r in records],
        "candle_refs_json": [r.candle_refs_json for r in records],
        "lost_before_json": [r.lost_before_json for r in records],
        "storage_loss_json": [r.storage_loss_json for r in records],
        "attempted_so_far": [r.attempted_so_far for r in records],
        "run_closed": [r.run_closed for r in records],
        "observation_kind": [r.observation_kind.value for r in records],
        "provenance": [r.provenance.value for r in records],
        "trust_token": [r.trust_token for r in records],
    }
    return pa.Table.from_pydict(arrays, schema=DECISION_FRAME_SCHEMA)


class LocalParquetPublisher:
    def __init__(
        self,
        root: Path,
        *,
        fence: RightsFence,
        budgets: StorageBudgets | None = None,
    ) -> None:
        self._root = Path(root)
        self._fence = fence
        self._budgets = budgets or StorageBudgets()
        self._closed = False
        # Exclusive OS lock before dataset/manifest/identity mutation.
        self._ownership: RootLock = acquire_root_ownership(self._root)
        try:
            self._fence.catalog.bind_owner(self._root)
            self._manifests = ManifestStore(self._root)
            # Manifests are authoritative; rebuild identity from committed parts on every open.
            with hold_writer(self._root):
                from optionsbeta.storage.retention import recover_retention_tombstone

                recover_retention_tombstone(self)
                self._identity_index = self._rebuild_identity_index()
                self._identity_dirty = False
                if self._fence.catalog.seal_count or self._fence.catalog._dirty:
                    self._fence.catalog.flush()
        except Exception:
            try:
                self._fence.catalog.unbind_owner()
            finally:
                release_root_ownership(self._ownership)
            raise

    def close(self) -> None:
        """Release exclusive ownership. The lock file is not unlinked."""
        with hold_writer(self._root):
            if self._closed:
                return
            self._closed = True
            try:
                self._fence.catalog.flush()
            except Exception:
                pass
            self._fence.catalog.unbind_owner()
            release_root_ownership(self._ownership)

    def _require_open(self) -> None:
        if self._closed or not self._ownership.held:
            raise OwnershipError("writer is closed or no longer owns the storage root")

    @property
    def root(self) -> Path:
        return self._root

    @property
    def manifests(self) -> ManifestStore:
        return self._manifests

    @property
    def budgets(self) -> StorageBudgets:
        return self._budgets

    def _ensure_identity_fresh(self) -> None:
        """Rebuild from manifests after ambiguous post-manifest failures (same publisher)."""
        if self._identity_dirty:
            self._identity_index = self._rebuild_identity_index()
            self._identity_dirty = False

    @staticmethod
    def _identity_key(identity: RowIdentity) -> str:
        return "|".join(str(part) for part in identity)

    def _rebuild_identity_index(self) -> dict[str, str]:
        """Derive row identities from committed manifest parts only."""
        index: dict[str, str] = {}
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
        for dataset, builder in builders.items():
            for path in self._verified_paths_locked(dataset=dataset, skip_expired_real=True):
                for row in pq.ParquetFile(path).read().to_pylist():
                    record = builder(row)
                    try:
                        self._fence.allow_read(
                            record.provenance,
                            trust_token=record.trust_token,
                            payload=seal_material(record),
                            session_date=record.session_date,
                            dataset=record.dataset,
                            feed=feed_for_record(record),
                        )
                        self._fence.require_frame_bindings(record)
                    except RightsDenied as exc:
                        message = str(exc).lower()
                        if record.provenance is Provenance.REAL and (
                            "retention" in message or "expired" in message or "revoked" in message
                        ):
                            continue
                        raise
                    index[self._identity_key(row_identity(record))] = row_content_digest(record)
        return index

    def cleanup_orphans(self) -> int:
        """Remove temp/partial parts not listed in the committed manifest."""
        self._require_open()
        with hold_writer(self._root):
            return self._cleanup_orphans_locked()

    def _cleanup_orphans_locked(self) -> int:
        committed = {
            entry.object_key
            for entry in (self._manifests.load().entries if self._manifests.load() else ())
        }
        removed = 0
        datasets = self._root / "datasets"
        if not datasets.exists():
            return 0
        for path in datasets.rglob("*"):
            if not path.is_file():
                continue
            rel = path.relative_to(self._root).as_posix()
            if path.name.startswith(".") or path.suffix.endswith(".tmp") or rel.endswith(".parquet.tmp"):
                path.unlink(missing_ok=True)
                removed += 1
                continue
            if rel.endswith(".parquet") and rel not in committed:
                path.unlink(missing_ok=True)
                removed += 1
            if rel.endswith(".parquet.sha256") and rel[: -len(".sha256")] not in committed:
                path.unlink(missing_ok=True)
                removed += 1
        return removed

    def publish(self, records: Sequence[StoredRecord]) -> ManifestEntry:
        with hold_writer(self._root):
            self._require_open()
            return self._publish_locked(records)

    def _publish_locked(self, records: Sequence[StoredRecord]) -> ManifestEntry:
        if not records:
            raise ValueError("records must be non-empty")
        self._ensure_identity_fresh()
        dataset = records[0].dataset
        session_date = records[0].session_date
        run_id = records[0].run_id
        schema_version = records[0].schema_version
        if any(
            item.dataset != dataset
            or item.session_date != session_date
            or item.run_id != run_id
            or item.schema_version != schema_version
            or item.producer_version != records[0].producer_version
            or item.provenance != records[0].provenance
            for item in records
        ):
            raise ValueError("inconsistent dataset/session/run/version/provenance in batch")

        seen_seq: set[tuple[str, int]] = set()
        new_records: list[StoredRecord] = []
        for item in records:
            key = (item.symbol, item.sequence)
            if key in seen_seq:
                raise ValueError(f"conflicting sequence reuse in batch: {key}")
            seen_seq.add(key)
            material = seal_material(item)
            feed = feed_for_record(item)
            self._fence.allow_persist(
                item.provenance,
                Sink.PARQUET,
                trust_token=item.trust_token,
                payload=material,
                session_date=item.session_date,
                dataset=item.dataset,
                feed=feed,
            )
            self._fence.require_frame_bindings(item)
            identity = row_identity(item)
            digest = row_content_digest(item)
            prior = self._identity_index.get(self._identity_key(identity))
            if prior is not None and prior != digest:
                raise ValueError(f"conflicting committed identity: {identity}")
            if prior is None:
                new_records.append(item)
            # prior == digest: exact duplicate already committed — dedup, do not rewrite.

        content_hash = batch_content_hash(records)
        object_key = (
            f"datasets/{dataset}/session_date={session_date}/"
            f"run={run_id}/batch-{content_hash}.parquet"
        )
        existing = self._manifests.find(object_key)
        if existing is not None:
            final_path = _safe_join(self._root, object_key)
            if not final_path.exists():
                raise ValueError("manifest entry missing on disk; run orphan recovery")
            digest = hashlib.sha256(final_path.read_bytes()).hexdigest()
            if digest != existing.checksum_sha256:
                raise ValueError("committed object checksum mismatch")
            # Repair identity from manifests if a prior crash skipped index update.
            self._identity_index = self._rebuild_identity_index()
            return existing

        if not new_records:
            # Entire batch already durable under prior parts — idempotent no-op.
            for entry in self._manifests.load().entries if self._manifests.load() else ():
                if entry.dataset == dataset and entry.producer_run_id == run_id:
                    return entry
            raise ValueError("identity index claims rows committed but manifest missing")

        # Publish only novel rows (partial-overlap dedup). Batch key uses novel content.
        records = tuple(new_records)
        content_hash = batch_content_hash(records)
        object_key = (
            f"datasets/{dataset}/session_date={session_date}/"
            f"run={run_id}/batch-{content_hash}.parquet"
        )
        existing = self._manifests.find(object_key)
        if existing is not None:
            self._identity_index = self._rebuild_identity_index()
            return existing

        catalog_bytes = self._fence.catalog.projected_persist_bytes()
        projected = self._budgets.batch_max_bytes + catalog_bytes + 65_536
        ensure_free_space(self._root, self._budgets, projected_write_bytes=projected)
        current = directory_byte_size(self._root) + catalog_bytes
        if current + self._budgets.batch_max_bytes > self._budgets.staging_max_bytes:
            raise BudgetExceeded(
                f"parquet staging reservation would exceed cap "
                f"({current}+{self._budgets.batch_max_bytes}>{self._budgets.staging_max_bytes})"
            )

        if isinstance(records[0], StoredDecisionFrame):
            assert all(isinstance(item, StoredDecisionFrame) for item in records)
            table = _decision_frame_table(records)
            expected_schema = DECISION_FRAME_SCHEMA
        elif isinstance(records[0], StoredCandle):
            assert all(isinstance(item, StoredCandle) for item in records)
            table = _candle_table(records)  # type: ignore[arg-type]
            expected_schema = CANDLE_SCHEMA
        elif isinstance(records[0], StoredOptionQuote):
            assert all(isinstance(item, StoredOptionQuote) for item in records)
            table = _option_table(records)  # type: ignore[arg-type]
            expected_schema = OPTION_SCHEMA_V2 if int(schema_version) >= 2 else OPTION_SCHEMA
        else:
            assert all(isinstance(item, StoredUnderlyingQuote) for item in records)
            table = _underlying_table(records)  # type: ignore[arg-type]
            expected_schema = UNDERLYING_SCHEMA
        if not schemas_types_equal(table.schema, expected_schema):
            raise ValueError("arrow schema mismatch against explicit dataset schema")

        final_path = _safe_join(self._root, object_key)
        final_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=".part.",
            suffix=".parquet.tmp",
            dir=str(final_path.parent),
        )
        os.close(fd)
        tmp_path = Path(tmp_name)
        try:
            pq.write_table(table, tmp_path, compression="zstd")
            reopened = pq.ParquetFile(tmp_path)
            if not schemas_types_equal(reopened.schema_arrow, expected_schema):
                raise ValueError("parquet footer schema type validation failed")
            if reopened.metadata.num_rows != len(records):
                raise ValueError("parquet row count mismatch after write")
            raw = tmp_path.read_bytes()
            if current + len(raw) > self._budgets.staging_max_bytes:
                raise BudgetExceeded("parquet part exceeds staging cap before commit")
            file_digest = hashlib.sha256(raw).hexdigest()
            with open(tmp_path, "rb") as handle:
                os.fsync(handle.fileno())
            os.replace(tmp_path, final_path)
            dir_fd = os.open(str(final_path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            raise
        finally:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)

        entry = ManifestEntry(
            object_key=object_key,
            checksum_sha256=file_digest,
            schema_version=int(schema_version),
            dataset=dataset,
            session_date=session_date,
            row_count=len(records),
            producer_run_id=run_id,
            byte_size=final_path.stat().st_size,
            content_hash=content_hash,
        )
        self._fence.allow_persist(
            records[0].provenance,
            Sink.MANIFEST,
            trust_token=records[0].trust_token,
            payload=seal_material(records[0]),
            session_date=records[0].session_date,
            dataset=records[0].dataset,
            feed=feed_for_record(records[0]),
        )
        if directory_byte_size(self._root) + catalog_bytes > self._budgets.staging_max_bytes:
            final_path.unlink(missing_ok=True)
            raise BudgetExceeded("staging cap exceeded before manifest commit")

        # Crash injection hooks for tests (no-ops unless attributes set).
        if getattr(self, "_crash_before_manifest", False):
            raise RuntimeError("injected crash before manifest")

        self._manifests.publish(
            CommitManifest(
                manifest_id=f"commit-{content_hash}",
                schema_version=1,
                entries=(entry,),
            )
        )
        (final_path.with_suffix(final_path.suffix + ".sha256")).write_text(
            json.dumps(
                {"sha256": file_digest, "rows": len(records), "content_hash": content_hash},
                sort_keys=True,
            ),
            encoding="utf-8",
        )

        # Durable manifest exists; identity must be refreshed before further writes.
        self._identity_dirty = True
        # Crash between durable manifest and identity refresh (tests).
        if getattr(self, "_crash_after_manifest", False):
            raise RuntimeError("injected crash after manifest before identity rebuild")

        self._identity_index = self._rebuild_identity_index()
        self._identity_dirty = False

        if directory_byte_size(self._root) + catalog_bytes > self._budgets.staging_max_bytes:
            raise DurableCommitPressure(
                "staging pressure after durable manifest commit",
                durable=True,
            )
        return entry

    def verified_paths(self, dataset: str | None = None) -> list[Path]:
        """Return committed paths after checksum/schema/path validation."""
        self._require_open()
        with hold_writer(self._root):
            return self._verified_paths_locked(dataset)

    def _verified_paths_locked(
        self, dataset: str | None = None, *, skip_expired_real: bool = False
    ) -> list[Path]:
        manifest = self._manifests.load()
        if manifest is None:
            return []
        out: list[Path] = []
        for entry in manifest.entries:
            if dataset is not None and entry.dataset != dataset:
                continue
            path = _safe_join(self._root, entry.object_key)
            if not path.is_file():
                raise ValueError(f"committed object missing: {entry.object_key}")
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            if digest != entry.checksum_sha256:
                raise ValueError(f"checksum mismatch for {entry.object_key}")
            opened = pq.ParquetFile(path)
            expected = expected_schema_for(entry.dataset, int(entry.schema_version))
            if expected is not None and not schemas_types_equal(opened.schema_arrow, expected):
                raise ValueError(f"footer schema type mismatch for {entry.object_key}")
            try:
                self._authorize_committed_file(entry.dataset, path)
            except RightsDenied as exc:
                message = str(exc).lower()
                if skip_expired_real and (
                    "retention" in message or "expired" in message or "revoked" in message
                ):
                    continue
                raise
            out.append(path)
        return out

    def _authorize_committed_file(self, dataset: str, path: Path) -> None:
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
        builder = builders.get(dataset)
        if builder is None:
            return
        for row in pq.ParquetFile(path).read().to_pylist():
            record = builder(row)
            self._fence.allow_read(
                record.provenance,
                trust_token=record.trust_token,
                payload=seal_material(record),
                session_date=record.session_date,
                dataset=record.dataset,
                feed=feed_for_record(record),
            )
            self._fence.require_frame_bindings(record)
