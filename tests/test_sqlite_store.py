from __future__ import annotations

from pathlib import Path

import pytest

from optionsbeta.storage.budgets import BudgetExceeded, StorageBudgets
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence
from optionsbeta.storage.sqlite_store import (
    OperationalJournalUnavailable,
    SqliteOperationalStore,
)


def test_durable_append_and_restart(tmp_path: Path) -> None:
    fence = RightsFence()
    token = fence.mark_trusted_synthetic("trusted-synthetic:journal")
    path = tmp_path / "ops.sqlite"
    with SqliteOperationalStore(path, fence=fence) as store:
        ack = store.durable_append(
            event_key="k1",
            kind="checkpoint",
            payload_json='{"ok":true}',
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )
        assert ack.rowid >= 1
    with SqliteOperationalStore(path, fence=fence) as store:
        row = store.get_event("k1")
        assert row is not None
        assert row["kind"] == "checkpoint"
        assert row["provenance"] == Provenance.TRUSTED_SYNTHETIC.value


def test_journal_denies_real_without_g1(tmp_path: Path) -> None:
    fence = RightsFence()
    path = tmp_path / "ops.sqlite"
    with SqliteOperationalStore(path, fence=fence) as store:
        with pytest.raises(RightsDenied):
            store.durable_append(
                event_key="real-1",
                kind="observation",
                payload_json="{}",
                provenance=Provenance.REAL,
            )


def test_duplicate_event_key_fails_closed(tmp_path: Path) -> None:
    fence = RightsFence()
    token = fence.mark_trusted_synthetic("trusted-synthetic:dup")
    path = tmp_path / "ops.sqlite"
    with SqliteOperationalStore(path, fence=fence) as store:
        store.durable_append(
            event_key="dup",
            kind="checkpoint",
            payload_json="{}",
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )
        with pytest.raises(OperationalJournalUnavailable):
            store.durable_append(
                event_key="dup",
                kind="checkpoint",
                payload_json="{}",
                provenance=Provenance.TRUSTED_SYNTHETIC,
                trust_token=token,
            )


def test_sqlite_budget_cap(tmp_path: Path) -> None:
    fence = RightsFence()
    token = fence.mark_trusted_synthetic("trusted-synthetic:cap")
    # Room for schema/WAL; trip after growth.
    budgets = StorageBudgets(
        sqlite_max_bytes=120_000,
        free_space_reserve_bytes=1,
        staging_max_bytes=1024,
        duckdb_spill_max_bytes=1024,
        analytics_queue_max_bytes=1024,
        analytics_queue_max_items=8,
        batch_max_bytes=512,
        batch_max_rows=8,
        shutdown_drain_timeout_ms=100,
    )
    path = tmp_path / "tiny.sqlite"
    store = SqliteOperationalStore(path, fence=fence, budgets=budgets)
    store.open()
    tripped = False
    for i in range(2000):
        try:
            store.durable_append(
                event_key=f"k{i}",
                kind="checkpoint",
                payload_json='{"pad":"' + ("x" * 400) + '"}',
                provenance=Provenance.TRUSTED_SYNTHETIC,
                trust_token=token,
            )
        except (BudgetExceeded, OperationalJournalUnavailable):
            tripped = True
            break
    store.close()
    assert tripped

    tiny = StorageBudgets(
        sqlite_max_bytes=100,
        free_space_reserve_bytes=1,
        staging_max_bytes=1024,
        duckdb_spill_max_bytes=1024,
        analytics_queue_max_bytes=1024,
        analytics_queue_max_items=8,
        batch_max_bytes=512,
        batch_max_rows=8,
        shutdown_drain_timeout_ms=100,
    )
    with pytest.raises(BudgetExceeded):
        SqliteOperationalStore(tmp_path / "too_small.sqlite", fence=fence, budgets=tiny).open()
