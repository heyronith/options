"""Local atomic Parquet publisher with checksums and manifest commits."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Sequence
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from optionsbeta.storage.budgets import (
    StorageBudgets,
    ensure_free_space,
    ensure_path_within_cap,
)
from optionsbeta.storage.manifest import CommitManifest, ManifestEntry, ManifestStore
from optionsbeta.storage.records import (
    StoredCandle,
    StoredOptionQuote,
    StoredRecord,
    StoredUnderlyingQuote,
    decimal_to_str,
)
from optionsbeta.storage.rights import Provenance, RightsFence, Sink

PRODUCER_VERSION = "phase3-synthetic-1"


def _quote_rows(records: Sequence[StoredUnderlyingQuote | StoredOptionQuote]) -> dict[str, list]:
    columns: dict[str, list] = {
        "schema_version": [],
        "producer_version": [],
        "dataset": [],
        "run_id": [],
        "clock_domain_id": [],
        "sequence": [],
        "session_date": [],
        "symbol": [],
        "instrument_id": [],
        "source_ns": [],
        "request_ns": [],
        "receipt_ns": [],
        "available_ns": [],
        "cutoff_ns": [],
        "provider_as_of_ns": [],
        "stream_generation": [],
        "state_generation": [],
        "polling_revision": [],
        "bid": [],
        "ask": [],
        "bid_size": [],
        "ask_size": [],
        "observation_kind": [],
        "provenance": [],
        "trust_token": [],
        "mono_delta_ns": [],
        "gap_id": [],
    }
    option_extra = {
        "underlying": [],
        "right": [],
        "strike": [],
        "expiration_ns": [],
        "contract_multiplier": [],
        "exercise_style": [],
        "settlement_type": [],
        "terms_effective_ns": [],
    }
    is_option = isinstance(records[0], StoredOptionQuote) if records else False
    if is_option:
        columns.update(option_extra)
    for record in records:
        columns["schema_version"].append(record.schema_version)
        columns["producer_version"].append(record.producer_version)
        columns["dataset"].append(record.dataset)
        columns["run_id"].append(record.run_id)
        columns["clock_domain_id"].append(record.clock_domain_id)
        columns["sequence"].append(record.sequence)
        columns["session_date"].append(record.session_date)
        columns["symbol"].append(record.symbol)
        columns["instrument_id"].append(record.instrument_id)
        columns["source_ns"].append(record.source_ns)
        columns["request_ns"].append(record.request_ns)
        columns["receipt_ns"].append(record.receipt_ns)
        columns["available_ns"].append(record.available_ns)
        columns["cutoff_ns"].append(record.cutoff_ns)
        columns["provider_as_of_ns"].append(record.provider_as_of_ns)
        columns["stream_generation"].append(record.stream_generation)
        columns["state_generation"].append(record.state_generation)
        columns["polling_revision"].append(record.polling_revision)
        columns["bid"].append(decimal_to_str(record.bid))
        columns["ask"].append(decimal_to_str(record.ask))
        columns["bid_size"].append(record.bid_size)
        columns["ask_size"].append(record.ask_size)
        columns["observation_kind"].append(record.observation_kind.value)
        columns["provenance"].append(record.provenance.value)
        columns["trust_token"].append(record.trust_token)
        columns["mono_delta_ns"].append(record.mono_delta_ns)
        columns["gap_id"].append(record.gap_id)
        if is_option:
            assert isinstance(record, StoredOptionQuote)
            columns["underlying"].append(record.underlying)
            columns["right"].append(record.right.value)
            columns["strike"].append(decimal_to_str(record.strike))
            columns["expiration_ns"].append(record.expiration_ns)
            columns["contract_multiplier"].append(record.contract_multiplier)
            columns["exercise_style"].append(record.exercise_style)
            columns["settlement_type"].append(record.settlement_type)
            columns["terms_effective_ns"].append(record.terms_effective_ns)
    return columns


def _candle_rows(records: Sequence[StoredCandle]) -> dict[str, list]:
    columns: dict[str, list] = {
        "schema_version": [],
        "producer_version": [],
        "dataset": [],
        "run_id": [],
        "clock_domain_id": [],
        "sequence": [],
        "session_date": [],
        "symbol": [],
        "instrument_id": [],
        "start_ns": [],
        "end_ns": [],
        "open": [],
        "high": [],
        "low": [],
        "close": [],
        "volume": [],
        "revision": [],
        "availability_ns": [],
        "receipt_ns": [],
        "available_ns": [],
        "cutoff_ns": [],
        "provider_as_of_ns": [],
        "observation_kind": [],
        "provenance": [],
        "trust_token": [],
        "gap_id": [],
    }
    for record in records:
        columns["schema_version"].append(record.schema_version)
        columns["producer_version"].append(record.producer_version)
        columns["dataset"].append(record.dataset)
        columns["run_id"].append(record.run_id)
        columns["clock_domain_id"].append(record.clock_domain_id)
        columns["sequence"].append(record.sequence)
        columns["session_date"].append(record.session_date)
        columns["symbol"].append(record.symbol)
        columns["instrument_id"].append(record.instrument_id)
        columns["start_ns"].append(record.start_ns)
        columns["end_ns"].append(record.end_ns)
        columns["open"].append(decimal_to_str(record.open))
        columns["high"].append(decimal_to_str(record.high))
        columns["low"].append(decimal_to_str(record.low))
        columns["close"].append(decimal_to_str(record.close))
        columns["volume"].append(decimal_to_str(record.volume))
        columns["revision"].append(record.revision)
        columns["availability_ns"].append(record.availability_ns)
        columns["receipt_ns"].append(record.receipt_ns)
        columns["available_ns"].append(record.available_ns)
        columns["cutoff_ns"].append(record.cutoff_ns)
        columns["provider_as_of_ns"].append(record.provider_as_of_ns)
        columns["observation_kind"].append(record.observation_kind.value)
        columns["provenance"].append(record.provenance.value)
        columns["trust_token"].append(record.trust_token)
        columns["gap_id"].append(record.gap_id)
    return columns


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
        self._manifests = ManifestStore(self._root)

    @property
    def root(self) -> Path:
        return self._root

    @property
    def manifests(self) -> ManifestStore:
        return self._manifests

    def publish(self, records: Sequence[StoredRecord]) -> ManifestEntry:
        if not records:
            raise ValueError("records must be non-empty")
        dataset = records[0].dataset
        session_date = records[0].session_date
        run_id = records[0].run_id
        if any(item.dataset != dataset for item in records):
            raise ValueError("mixed datasets in one publish")
        for item in records:
            self._fence.allow_persist(
                item.provenance,
                Sink.PARQUET,
                trust_token=item.trust_token,
            )
        ensure_free_space(self._root, self._budgets)
        ensure_path_within_cap(
            self._root,
            self._budgets.staging_max_bytes,
            label="parquet staging",
        )

        if isinstance(records[0], StoredCandle):
            assert all(isinstance(item, StoredCandle) for item in records)
            table = pa.table(_candle_rows(records))  # type: ignore[arg-type]
        else:
            assert all(
                isinstance(item, (StoredUnderlyingQuote, StoredOptionQuote)) for item in records
            )
            table = pa.table(_quote_rows(records))  # type: ignore[arg-type]

        part_name = f"part-{uuid4().hex}.parquet"
        object_key = f"datasets/{dataset}/session_date={session_date}/{part_name}"
        final_path = self._root / object_key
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
            # Validate footer/schema by re-opening.
            reopened = pq.ParquetFile(tmp_path)
            if reopened.metadata.num_rows != len(records):
                raise ValueError("parquet row count mismatch after write")
            digest = hashlib.sha256(tmp_path.read_bytes()).hexdigest()
            with open(tmp_path, "rb") as handle:
                os.fsync(handle.fileno())
            os.replace(tmp_path, final_path)
            dir_fd = os.open(str(final_path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        finally:
            if tmp_path.exists():
                tmp_path.unlink()

        entry = ManifestEntry(
            object_key=object_key,
            checksum_sha256=digest,
            schema_version=int(records[0].schema_version),
            dataset=dataset,
            session_date=session_date,
            row_count=len(records),
            producer_run_id=run_id,
            byte_size=final_path.stat().st_size,
        )
        self._fence.allow_persist(
            Provenance.TRUSTED_SYNTHETIC
            if all(item.provenance is Provenance.TRUSTED_SYNTHETIC for item in records)
            else records[0].provenance,
            Sink.MANIFEST,
            trust_token=records[0].trust_token,
        )
        self._manifests.publish(
            CommitManifest(
                manifest_id=f"commit-{uuid4().hex}",
                schema_version=1,
                entries=(entry,),
            )
        )
        # Sidecar checksum for operators; readers still require the manifest.
        (final_path.with_suffix(final_path.suffix + ".sha256")).write_text(
            json.dumps({"sha256": digest, "rows": len(records)}, sort_keys=True),
            encoding="utf-8",
        )
        ensure_path_within_cap(
            self._root,
            self._budgets.staging_max_bytes,
            label="parquet staging",
        )
        return entry
