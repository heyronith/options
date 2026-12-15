from __future__ import annotations

from pathlib import Path

import pytest

from optionsbeta.storage.budgets import BudgetExceeded, StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.operational_seal import (
    operational_journal_material,
    operational_state_material,
    register_operational_seal,
)
from optionsbeta.storage.rights import Provenance, RightsDenied
from optionsbeta.storage.sqlite_store import (
    JournalConflict,
    JournalStatus,
    OperationalJournalUnavailable,
    OperationalStateKey,
    SqliteOperationalStore,
)


def _journal_token(fence, *, kind: str, payload_json: str) -> str:
    return register_operational_seal(
        fence,
        operational_journal_material(
            kind=kind,
            payload_json=payload_json,
            provenance=Provenance.TRUSTED_SYNTHETIC,
        ),
    )


def _state_token(fence, *, key: OperationalStateKey, value: str) -> str:
    return register_operational_seal(
        fence,
        operational_state_material(
            key=key.value,
            value=value,
            provenance=Provenance.TRUSTED_SYNTHETIC,
        ),
    )


def test_durable_append_and_restart(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    payload = '{"ok":true}'
    token = _journal_token(fence, kind="checkpoint", payload_json=payload)
    path = tmp_path / "ops.sqlite"
    with SqliteOperationalStore(path, fence=fence) as store:
        ack = store.durable_append(
            event_key="k1",
            kind="checkpoint",
            payload_json=payload,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=token,
        )
        assert ack.status is JournalStatus.COMMITTED
        state_token = _state_token(fence, key=OperationalStateKey.CHECKPOINT, value="cp1")
        store.set_state(
            OperationalStateKey.CHECKPOINT,
            "cp1",
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=state_token,
        )
    with SqliteOperationalStore(path, fence=fence) as store:
        row = store.get_event("k1")
        assert row is not None
        assert row["status"] == JournalStatus.COMMITTED.value
        assert store.get_state(OperationalStateKey.CHECKPOINT) == "cp1"
        ack2 = store.durable_append(
            event_key="k1",
            kind="checkpoint",
            payload_json=payload,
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


def test_journal_rejects_market_seal_for_operational_payload(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    from optionsbeta.storage.producer import TrustedSyntheticProducer

    market_token = TrustedSyntheticProducer(fence).underlying(sequence=1, available_ns=1000).trust_token
    with SqliteOperationalStore(tmp_path / "ops.sqlite", fence=fence) as store:
        with pytest.raises(RightsDenied, match="operational journal seal"):
            store.durable_append(
                event_key="k1",
                kind="checkpoint",
                payload_json='{"ok":true}',
                provenance=Provenance.TRUSTED_SYNTHETIC,
                trust_token=market_token,
            )


def test_typed_state_rejects_market_tokens(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    with SqliteOperationalStore(tmp_path / "ops.sqlite", fence=fence) as store:
        with pytest.raises(ValueError, match="market-shaped"):
            store.set_state(
                OperationalStateKey.CHECKPOINT,
                "bid-leak",
                provenance=Provenance.TRUSTED_SYNTHETIC,
                trust_token="seal:sha256:" + "0" * 64,
            )


def test_sqlite_budget_cap(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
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
        payload = '{"pad":"' + ("x" * 400) + '"}'
        token = _journal_token(fence, kind="checkpoint", payload_json=payload)
        try:
            store.durable_append(
                event_key=f"k{i}",
                kind="checkpoint",
                payload_json=payload,
                provenance=Provenance.TRUSTED_SYNTHETIC,
                trust_token=token,
            )
        except (BudgetExceeded, OperationalJournalUnavailable, RightsDenied):
            tripped = True
            break
    store.close()
    assert tripped
