"""DuckDB + replay helpers over selected committed R2 synthetic objects (off hot path).

Reads are manifest-selected and integrity-verified before any spill. Analytics uses
in-memory Arrow registration — no full-corpus dump and no secrets logged.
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
    fetch_verified_object,
    materialize_committed,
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
        self._spill_bytes = 0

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
            if dataset is not None and entry.dataset != dataset:
                continue
            if run_id is not None and entry.producer_run_id != run_id:
                continue
            out.append(entry)
        return out

    def _verified_arrow(self, entry):
        raw = fetch_verified_object(self._store, entry, max_bytes=self._max_object_bytes)
        self._spill_bytes += len(raw)
        if self._spill_bytes > self._budgets.duckdb_spill_max_bytes:
            raise BudgetExceeded("r2 analytics verified-read spill exceeds configured cap")
        return pq.ParquetFile(io.BytesIO(raw)).read()

    def _rights_scan(self, dataset: str, arrow) -> int:
        rows = arrow.to_pylist()
        for row in rows:
            record = _row_to_record(dataset, row)
            token = row.get("trust_token")
            self._fence.allow_read(
                Provenance(str(row["provenance"])),
                trust_token=None if token is None else str(token),
                payload=seal_material(record),
            )
        return len(rows)

    def refresh(
        self,
        dataset: str | None = None,
        *,
        run_id: str | None = None,
    ) -> list[Path]:
        """Optional bounded spill of selected verified objects only (after checksum)."""
        return materialize_committed(
            self._store,
            dest=self._cache,
            dataset=dataset,
            run_id=run_id,
            max_spill_bytes=self._budgets.duckdb_spill_max_bytes,
            max_object_bytes=self._max_object_bytes,
        )

    def count_committed_rows(self, dataset: str, *, run_id: str | None = None) -> int:
        total = 0
        for entry in self._selected_entries(dataset=dataset, run_id=run_id):
            arrow = self._verified_arrow(entry)
            total += self._rights_scan(dataset, arrow)
            if total > self._max_rows:
                raise ValueError("duckdb row budget exceeded before aggregate")
        return total

    def available_ns_bounds(
        self, dataset: str, *, run_id: str | None = None
    ) -> tuple[int, int] | None:
        tables = []
        for idx, entry in enumerate(self._selected_entries(dataset=dataset, run_id=run_id)):
            arrow = self._verified_arrow(entry)
            self._rights_scan(dataset, arrow)
            name = f"r2_sel_{idx}"
            self._conn.register(name, arrow)
            tables.append(name)
        if not tables:
            return None
        union = " UNION ALL ".join(f"SELECT available_ns FROM {name}" for name in tables)
        row = self._conn.execute(
            f"SELECT MIN(available_ns), MAX(available_ns) FROM ({union})"
        ).fetchone()
        for name in tables:
            self._conn.unregister(name)
        if row is None or row[0] is None:
            return None
        return int(row[0]), int(row[1])


def load_r2_committed(
    store: ObjectStore,
    *,
    fence: RightsFence,
    cache_dir: Path | None = None,
    dataset: str | None = None,
    run_id: str | None = None,
    max_spill_bytes: int = 256 * 1024 * 1024,
    max_object_bytes: int = _DEFAULT_OBJECT_BYTES,
) -> list[ReplayObservation]:
    """Historical replay observations from selected committed R2 synthetic objects only.

    Bytes are verified in memory before any optional cache write. ``cache_dir`` is
    unused for the hot read path; kept for API compatibility with older callers.
    """
    del cache_dir  # no raw spill before validation; in-memory verified path only
    manifests = RemoteManifestStore(store).load()
    if manifests is None:
        return []
    out: list[ReplayObservation] = []
    spill = 0
    for entry in manifests.entries:
        if dataset is not None and entry.dataset != dataset:
            continue
        if run_id is not None and entry.producer_run_id != run_id:
            continue
        raw = fetch_verified_object(store, entry, max_bytes=max_object_bytes)
        spill += len(raw)
        if spill > max_spill_bytes:
            raise BudgetExceeded("r2 replay verified-read spill exceeds configured cap")
        table = pq.ParquetFile(io.BytesIO(raw)).read()
        for row in table.to_pylist():
            record = _row_to_record(entry.dataset, row)
            fence.allow_read(
                record.provenance,
                trust_token=record.trust_token,
                payload=seal_material(record),
            )
            out.append(
                ReplayObservation(
                    record=record,
                    replay_available_ns=int(row["available_ns"]),
                )
            )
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
