"""DuckDB research helpers — never on the MarketRuntime / risk hot path."""

from __future__ import annotations

from pathlib import Path

import duckdb

from optionsbeta.storage.budgets import StorageBudgets, ensure_path_within_cap
from optionsbeta.storage.manifest import ManifestStore


class DuckDBAnalytics:
    def __init__(
        self,
        root: Path,
        *,
        spill_dir: Path,
        budgets: StorageBudgets | None = None,
        memory_limit: str = "2GB",
        threads: int = 2,
    ) -> None:
        self._root = Path(root)
        self._spill = Path(spill_dir)
        self._budgets = budgets or StorageBudgets()
        self._spill.mkdir(parents=True, exist_ok=True)
        ensure_path_within_cap(
            self._spill,
            self._budgets.duckdb_spill_max_bytes,
            label="duckdb spill",
        )
        self._conn = duckdb.connect(database=":memory:")
        self._conn.execute(f"PRAGMA memory_limit='{memory_limit}'")
        self._conn.execute(f"PRAGMA threads={int(threads)}")
        # Keep temp files inside the capped spill directory.
        self._conn.execute(f"SET temp_directory='{self._spill.as_posix()}'")

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> DuckDBAnalytics:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def count_committed_rows(self, dataset: str) -> int:
        manifests = ManifestStore(self._root)
        paths = manifests.committed_paths(dataset=dataset)
        if not paths:
            return 0
        # Explicit file list from manifest — never directory glob of uncommitted parts.
        files = ", ".join(f"'{path.as_posix()}'" for path in paths)
        row = self._conn.execute(
            f"SELECT COUNT(*) FROM read_parquet([{files}], union_by_name=true)"
        ).fetchone()
        return int(row[0]) if row else 0

    def available_ns_bounds(self, dataset: str) -> tuple[int, int] | None:
        manifests = ManifestStore(self._root)
        paths = manifests.committed_paths(dataset=dataset)
        if not paths:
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
