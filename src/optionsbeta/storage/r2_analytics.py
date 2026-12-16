"""DuckDB + replay helpers over committed R2 synthetic objects (off hot path)."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from optionsbeta.storage.budgets import StorageBudgets, ensure_path_within_cap
from optionsbeta.storage.r2_client import ObjectStore
from optionsbeta.storage.r2_publisher import RemoteManifestStore, materialize_committed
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


class R2DuckDBAnalytics:
    """Materialize committed R2 parquet locally, then query with DuckDB."""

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
    ) -> None:
        self._store = store
        self._cache = Path(cache_dir)
        self._fence = fence
        self._budgets = budgets or StorageBudgets()
        self._max_rows = max_rows
        self._cache.mkdir(parents=True, exist_ok=True)
        ensure_path_within_cap(self._cache, self._budgets.duckdb_spill_max_bytes, label="r2 cache")
        self._conn = duckdb.connect(database=":memory:")
        self._conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
        self._conn.execute(f"PRAGMA threads={int(threads)}")

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> R2DuckDBAnalytics:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def refresh(self, dataset: str | None = None) -> list[Path]:
        return materialize_committed(self._store, dest=self._cache, dataset=dataset)

    def count_committed_rows(self, dataset: str) -> int:
        paths = self.refresh(dataset=dataset)
        total = 0
        for path in paths:
            table = pq.ParquetFile(path).read()
            total += table.num_rows
            if total > self._max_rows:
                raise ValueError("duckdb row budget exceeded before aggregate")
            for row in table.to_pylist():
                record = _row_to_record(dataset, row)
                token = row.get("trust_token")
                self._fence.allow_read(
                    Provenance(str(row["provenance"])),
                    trust_token=None if token is None else str(token),
                    payload=seal_material(record),
                )
        return total

    def available_ns_bounds(self, dataset: str) -> tuple[int, int] | None:
        total = self.count_committed_rows(dataset)
        if total == 0:
            return None
        paths = materialize_committed(self._store, dest=self._cache, dataset=dataset)
        files = ", ".join(f"'{path.as_posix()}'" for path in paths)
        row = self._conn.execute(
            f"""
            SELECT MIN(available_ns), MAX(available_ns)
            FROM read_parquet([{files}], union_by_name=true)
            """
        ).fetchone()
        if row is None or row[0] is None:
            return None
        return int(row[0]), int(row[1])


def load_r2_committed(
    store: ObjectStore,
    *,
    fence: RightsFence,
    cache_dir: Path,
) -> list[ReplayObservation]:
    """Historical replay observations from committed R2 synthetic objects only."""
    paths = materialize_committed(store, dest=cache_dir)
    manifests = RemoteManifestStore(store).load()
    if manifests is None:
        return []
    by_key = {entry.object_key: entry for entry in manifests.entries}
    out: list[ReplayObservation] = []
    for path in paths:
        rel = path.relative_to(cache_dir).as_posix()
        entry = by_key.get(rel)
        if entry is None:
            raise ValueError(f"materialized path not in manifest: {rel}")
        table = pq.ParquetFile(path).read()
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
