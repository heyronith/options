"""DuckDB + replay helpers over selected committed R2 synthetic objects (off hot path).

Reads are manifest-selected, integrity-verified, and rights-scanned in memory.
No raw spill of checksum-only bytes. Sequential Arrow aggregation bounds rows.
"""

from __future__ import annotations

import io
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from optionsbeta.storage.budgets import BudgetExceeded, StorageBudgets, ensure_path_within_cap
from optionsbeta.storage.r2_client import ObjectStore
from optionsbeta.storage.r2_publisher import (
    RemoteManifestStore,
    assert_safe_object_key,
    fetch_verified_object,
)
from optionsbeta.storage.records import (
    StoredCandle,
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredUnderlyingQuote,
)
from optionsbeta.storage.replay_loader import (
    ReplayObservation,
    _row_to_candle,
    _row_to_decision_frame,
    _row_to_option,
    _row_to_underlying,
)
from optionsbeta.storage.rights import Provenance, RightsFence
from optionsbeta.storage.seal_material import seal_material

_DEFAULT_OBJECT_BYTES = 8 * 1024 * 1024


class R2DuckDBAnalytics:
    """Query selected verified R2 parquet via DuckDB without full corpus materialization."""

    def __init__(
        self,
        store: ObjectStore,
        *,
        cache_dir: Path,
        fence: RightsFence,
        budgets: StorageBudgets | None = None,
        memory_limit: str = "256MB",
        threads: int = 2,
        max_rows: int = 100_000,
        max_object_bytes: int = _DEFAULT_OBJECT_BYTES,
    ) -> None:
        self._store = store
        self._cache = Path(cache_dir)
        self._fence = fence
        self._budgets = budgets or StorageBudgets()
        self._max_rows = max_rows
        self._max_object_bytes = max_object_bytes
        self._cache.mkdir(parents=True, exist_ok=True)
        ensure_path_within_cap(self._cache, self._budgets.duckdb_spill_max_bytes, label="r2 cache")
        self._conn = duckdb.connect(database=":memory:")
        self._conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
        self._conn.execute(f"PRAGMA threads={int(threads)}")
        self._verified_bytes = 0

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> R2DuckDBAnalytics:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _selected_entries(
        self,
        *,
        dataset: str | None = None,
        run_id: str | None = None,
    ):
        manifest = RemoteManifestStore(self._store).load()
        if manifest is None:
            return []
        out = []
        for entry in manifest.entries:
            assert_safe_object_key(entry.object_key)
            if dataset is not None and entry.dataset != dataset:
                continue
            if run_id is not None and entry.producer_run_id != run_id:
                continue
            out.append(entry)
        return out

    def _verified_arrow(self, entry, *, remaining_rows: int):
        raw = fetch_verified_object(self._store, entry, max_bytes=self._max_object_bytes)
        self._verified_bytes += len(raw)
        if self._verified_bytes > self._budgets.duckdb_spill_max_bytes:
            raise BudgetExceeded("r2 analytics verified-read memory exceeds configured cap")
        parquet = pq.ParquetFile(io.BytesIO(raw))
        footer_rows = int(parquet.metadata.num_rows)
        if footer_rows > remaining_rows:
            raise ValueError("duckdb row budget exceeded before aggregate")
        return parquet.read()

    def _rights_scan(self, dataset: str, arrow) -> int:
        rows = arrow.to_pylist()
        for row in rows:
            record = _row_to_record(dataset, row)
            token = row.get("trust_token")
            from optionsbeta.storage.rights import feed_for_record

            self._fence.allow_read(
                Provenance(str(row["provenance"])),
                trust_token=None if token is None else str(token),
                payload=seal_material(record),
                session_date=record.session_date,
                dataset=dataset,
                feed=feed_for_record(record),
            )
        return len(rows)

    def count_committed_rows(self, dataset: str, *, run_id: str | None = None) -> int:
        total = 0
        for entry in self._selected_entries(dataset=dataset, run_id=run_id):
            arrow = self._verified_arrow(entry, remaining_rows=self._max_rows - total)
            total += self._rights_scan(dataset, arrow)
            if total > self._max_rows:
                raise ValueError("duckdb row budget exceeded before aggregate")
        return total

    def available_ns_bounds(
        self, dataset: str, *, run_id: str | None = None
    ) -> tuple[int, int] | None:
        total_rows = 0
        lo: int | None = None
        hi: int | None = None
        for entry in self._selected_entries(dataset=dataset, run_id=run_id):
            arrow = self._verified_arrow(entry, remaining_rows=self._max_rows - total_rows)
            n = self._rights_scan(dataset, arrow)
            total_rows += n
            if total_rows > self._max_rows:
                raise ValueError("duckdb row budget exceeded before aggregate")
            self._conn.register("r2_sel", arrow)
            row = self._conn.execute(
                "SELECT MIN(available_ns), MAX(available_ns) FROM r2_sel"
            ).fetchone()
            self._conn.unregister("r2_sel")
            if row is None or row[0] is None:
                continue
            part_lo, part_hi = int(row[0]), int(row[1])
            lo = part_lo if lo is None else min(lo, part_lo)
            hi = part_hi if hi is None else max(hi, part_hi)
        if lo is None or hi is None:
            return None
        return lo, hi


def load_r2_committed(
    store: ObjectStore,
    *,
    fence: RightsFence,
    cache_dir: Path | None = None,
    dataset: str | None = None,
    run_id: str | None = None,
    max_spill_bytes: int = 256 * 1024 * 1024,
    max_object_bytes: int = _DEFAULT_OBJECT_BYTES,
    max_rows: int = 100_000,
) -> list[ReplayObservation]:
    """Historical replay observations from selected committed R2 synthetic objects only.

    Bytes are verified and rights-scanned in memory. No cache spill route.
    ``cache_dir`` is unused; kept for API compatibility with older callers.
    """
    del cache_dir
    manifests = RemoteManifestStore(store).load()
    if manifests is None:
        return []
    out: list[ReplayObservation] = []
    verified_bytes = 0
    for entry in manifests.entries:
        assert_safe_object_key(entry.object_key)
        if dataset is not None and entry.dataset != dataset:
            continue
        if run_id is not None and entry.producer_run_id != run_id:
            continue
        raw = fetch_verified_object(store, entry, max_bytes=max_object_bytes)
        verified_bytes += len(raw)
        if verified_bytes > max_spill_bytes:
            raise BudgetExceeded("r2 replay verified-read memory exceeds configured cap")
        parquet = pq.ParquetFile(io.BytesIO(raw))
        if len(out) + int(parquet.metadata.num_rows) > max_rows:
            raise ValueError("replay row budget exceeded")
        table = parquet.read()
        for row in table.to_pylist():
            record = _row_to_record(entry.dataset, row)
            from optionsbeta.storage.rights import feed_for_record

            fence.allow_read(
                record.provenance,
                trust_token=record.trust_token,
                payload=seal_material(record),
                session_date=record.session_date,
                dataset=entry.dataset,
                feed=feed_for_record(record),
            )
            out.append(
                ReplayObservation(
                    record=record,
                    replay_available_ns=int(row["available_ns"]),
                )
            )
            if len(out) > max_rows:
                raise ValueError("replay row budget exceeded")
    out.sort(
        key=lambda item: (
            item.replay_available_ns,
            item.record.dataset,
            item.record.sequence,
        )
    )
    return out


def _row_to_record(
    dataset: str, row: dict
) -> StoredUnderlyingQuote | StoredOptionQuote | StoredCandle | StoredDecisionFrame:
    if dataset == "decision_frames":
        return _row_to_decision_frame(row)
    if dataset == "candles":
        return _row_to_candle(row)
    if dataset == "option_quotes":
        return _row_to_option(row)
    return _row_to_underlying(row)
