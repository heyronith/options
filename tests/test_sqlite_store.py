from __future__ import annotations

from pathlib import Path

import pytest

from optionsbeta.storage.budgets import BudgetExceeded, StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.rights import Provenance, RightsDenied
from optionsbeta.storage.sqlite_store import (
    JournalStatus,
    OperationalJournalUnavailable,
    OperationalStateKey,
    SqliteOperationalStore,
)


def test_durable_append_and_restart(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    token = TrustedSyntheticProducer(fence).underlying(sequence=1, available_ns=1000).trust_token
    path = tmp_path / "ops.sqlite"
    with SqliteOperationalStore(path, fence=fence) as store:
        ack = store.durable_append(
            event_key="k1",
            kind="checkpoint",
            payload_json='{"ok":true}',
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )
        assert ack.status is JournalStatus.COMMITTED
        # Dependent stand-in side effect only after durable ack.
        store.set_state(
            OperationalStateKey.CHECKPOINT,
            "cp1",
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )
    with SqliteOperationalStore(path, fence=fence) as store:
        row = store.get_event("k1")
        assert row is not None
        assert row["status"] == JournalStatus.COMMITTED.value
        assert store.get_state(OperationalStateKey.CHECKPOINT) == "cp1"
        # Idempotent reconcile by stable key.
        ack2 = store.durable_append(
            event_key="k1",
            kind="checkpoint",
            payload_json='{"ok":true}',
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )
        assert ack2.status is JournalStatus.COMMITTED


def test_journal_denies_real_without_g1(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    path = tmp_path / "ops.sqlite"
    with SqliteOperationalStore(path, fence=fence) as store:
        with pytest.raises(RightsDenied):
            store.durable_append(
                event_key="real-1",
                kind="observation",
                payload_json="{}",
                provenance=Provenance.REAL,
            )


def test_typed_state_rejects_market_tokens(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    token = TrustedSyntheticProducer(fence).underlying(sequence=1, available_ns=1000).trust_token
    with SqliteOperationalStore(tmp_path / "ops.sqlite", fence=fence) as store:
        with pytest.raises(ValueError):
            store.set_state(
                OperationalStateKey.CHECKPOINT,
                "bid-leak",
                provenance=Provenance.TRUSTED_SYNTHETIC,
                trust_token=token,
            )


def test_sqlite_budget_cap(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    token = TrustedSyntheticProducer(fence).underlying(sequence=1, available_ns=1000).trust_token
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
