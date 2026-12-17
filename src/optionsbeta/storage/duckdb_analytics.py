"""DuckDB research helpers — never on the MarketRuntime / risk hot path."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from optionsbeta.storage.budgets import StorageBudgets, ensure_path_within_cap
from optionsbeta.storage.reader import LocalCommittedReader
from optionsbeta.storage.records import (
    StoredCandle,
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredUnderlyingQuote,
)
from optionsbeta.storage.rights import Provenance, RightsFence, Sink, feed_for_record
from optionsbeta.storage.seal_material import seal_material


class DuckDBAnalytics:
    def __init__(
        self,
        root: Path,
        *,
        spill_dir: Path,
        fence: RightsFence,
        budgets: StorageBudgets | None = None,
        memory_limit: str = "256MB",
        threads: int = 2,
        max_rows: int = 100_000,
    ) -> None:
        self._root = Path(root)
        self._spill = Path(spill_dir)
        self._fence = fence
        self._budgets = budgets or StorageBudgets()
        self._max_rows = max_rows
        self._reader = LocalCommittedReader(self._root, fence=fence, budgets=self._budgets)
        self._spill.mkdir(parents=True, exist_ok=True)
        ensure_path_within_cap(
            self._spill,
            self._budgets.duckdb_spill_max_bytes,
            label="duckdb spill",
        )
        # Spill cap must respect configured byte budget (ceil to MiB for DuckDB).
        spill_mib = max(1, (self._budgets.duckdb_spill_max_bytes + (1024 * 1024) - 1) // (1024 * 1024))
        if spill_mib * 1024 * 1024 > self._budgets.duckdb_spill_max_bytes + 1024 * 1024:
            spill_mib = max(1, self._budgets.duckdb_spill_max_bytes // (1024 * 1024))
        self._conn = duckdb.connect(database=":memory:")
        self._conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
        self._conn.execute(f"PRAGMA threads={int(threads)}")
        self._conn.execute(f"SET temp_directory='{self._spill.as_posix()}'")
        self._conn.execute(f"SET max_temp_directory_size='{spill_mib}MiB'")

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> DuckDBAnalytics:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _authorized_snapshot(self, dataset: str) -> tuple[tuple[Path, ...], int]:
        """One authorized immutable snapshot for the whole query."""
        paths = tuple(self._reader.verified_paths(dataset=dataset))
        total = 0
        for path in paths:
            meta = pq.ParquetFile(path).metadata
            total += meta.num_rows
            if total > self._max_rows:
                raise ValueError("duckdb row budget exceeded before aggregate")
            table = pq.ParquetFile(path).read()
            for row in table.to_pylist():
                provenance = Provenance(str(row["provenance"]))
                token = row.get("trust_token")
                record = _row_to_record(dataset, row)
                self._fence.allow_read(
                    provenance,
                    trust_token=None if token is None else str(token),
                    payload=seal_material(record),
                    session_date=record.session_date,
                    dataset=dataset,
                    feed=feed_for_record(record),
                )
                self._fence.require_frame_bindings(record)
                self._fence.allow_persist(
                    provenance,
                    Sink.DERIVED,
                    trust_token=None if token is None else str(token),
                    payload=seal_material(record),
                    session_date=record.session_date,
                    dataset=dataset,
                    feed=feed_for_record(record),
                )
        return paths, total

    def _validate_all_rows(self, dataset: str) -> int:
        """Validate every committed row's seal before any aggregate."""
        _paths, total = self._authorized_snapshot(dataset)
        return total

    def count_committed_rows(self, dataset: str) -> int:
        return self._validate_all_rows(dataset)

    def available_ns_bounds(self, dataset: str) -> tuple[int, int] | None:
        paths, total = self._authorized_snapshot(dataset)
        if total == 0:
            return None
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


def _row_to_record(
    dataset: str, row: dict
) -> StoredUnderlyingQuote | StoredOptionQuote | StoredCandle | StoredDecisionFrame:
    from optionsbeta.storage.replay_loader import (
        _row_to_candle,
        _row_to_decision_frame,
        _row_to_option,
        _row_to_underlying,
    )

    if dataset == "decision_frames":
        return _row_to_decision_frame(row)
    if dataset == "candles":
        return _row_to_candle(row)
    if dataset == "option_quotes":
        return _row_to_option(row)
    return _row_to_underlying(row)
