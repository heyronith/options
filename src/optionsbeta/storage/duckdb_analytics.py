"""DuckDB research helpers — never on the MarketRuntime / risk hot path."""

from __future__ import annotations

from pathlib import Path

import duckdb

from optionsbeta.storage.budgets import StorageBudgets, ensure_path_within_cap
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.rights import Provenance, RightsFence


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
        self._publisher = LocalParquetPublisher(self._root, fence=fence, budgets=self._budgets)
        self._spill.mkdir(parents=True, exist_ok=True)
        ensure_path_within_cap(
            self._spill,
            self._budgets.duckdb_spill_max_bytes,
            label="duckdb spill",
        )
        self._conn = duckdb.connect(database=":memory:")
        self._conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
        self._conn.execute(f"PRAGMA threads={int(threads)}")
        self._conn.execute(f"SET temp_directory='{self._spill.as_posix()}'")
        # Bound temp directory growth (DuckDB requires a unit suffix).
        spill_mib = max(1, self._budgets.duckdb_spill_max_bytes // (1024 * 1024))
        self._conn.execute(f"SET max_temp_directory_size='{spill_mib}MiB'")

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> DuckDBAnalytics:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def count_committed_rows(self, dataset: str) -> int:
        paths = self._publisher.verified_paths(dataset=dataset)
        if not paths:
            return 0
        files = ", ".join(f"'{path.as_posix()}'" for path in paths)
        # Pull seals and validate against durable catalog before aggregating.
        seals = self._conn.execute(
            f"""
            SELECT DISTINCT trust_token, provenance
            FROM read_parquet([{files}], union_by_name=true)
            LIMIT {self._max_rows}
            """
        ).fetchall()
        for trust_token, provenance in seals:
            self._fence.allow_read(Provenance(str(provenance)), trust_token=str(trust_token))
        row = self._conn.execute(
            f"""
            SELECT COUNT(*) FROM (
              SELECT 1 FROM read_parquet([{files}], union_by_name=true)
              LIMIT {self._max_rows}
            )
            """
        ).fetchone()
        return int(row[0]) if row else 0

    def available_ns_bounds(self, dataset: str) -> tuple[int, int] | None:
        paths = self._publisher.verified_paths(dataset=dataset)
        if not paths:
            return None
        files = ", ".join(f"'{path.as_posix()}'" for path in paths)
        seals = self._conn.execute(
            f"""
            SELECT DISTINCT trust_token, provenance
            FROM read_parquet([{files}], union_by_name=true)
            LIMIT {self._max_rows}
            """
        ).fetchall()
        for trust_token, provenance in seals:
            self._fence.allow_read(Provenance(str(provenance)), trust_token=str(trust_token))
        row = self._conn.execute(
            f"""
            SELECT MIN(available_ns), MAX(available_ns)
            FROM read_parquet([{files}], union_by_name=true)
            LIMIT {self._max_rows}
            """
        ).fetchone()
        if row is None or row[0] is None:
            return None
        return int(row[0]), int(row[1])
