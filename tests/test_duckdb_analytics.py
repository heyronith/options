from __future__ import annotations

from pathlib import Path

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.duckdb_analytics import DuckDBAnalytics
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher


def test_manifest_backed_counts(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    root = tmp_path / "parquet"
    publisher = LocalParquetPublisher(
        root, fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish(
        [
            make_trusted_underlying(fence, sequence=1, available_ns=1000),
            make_trusted_underlying(fence, sequence=2, available_ns=2000),
        ]
    )
    spill = tmp_path / "spill"
    with DuckDBAnalytics(
        root,
        spill_dir=spill,
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    ) as db:
        assert db.count_committed_rows("underlying_quotes") == 2
        bounds = db.available_ns_bounds("underlying_quotes")
        assert bounds == (1000, 2000)
