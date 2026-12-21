"""Integrated paper-execution lifecycle under configuration version 3.

The owner is the production RealRuntimeOwner used by the operator paper path.
Market observations are labeled gated test doubles, so this is synthetic
engineering evidence. It is not genuine Webull evidence and does not authorize
paper trading.
"""

from __future__ import annotations

import json
import os
import sqlite3
from decimal import Decimal
from pathlib import Path

import pytest

import optionsbeta.config  # noqa: F401
from optionsbeta.core.clock import ReplayClock
from optionsbeta.execution.real_source import GATED_CONTRACT_ID, gated_real_frame
from optionsbeta.strategy.engine import LATENCY_V1_NS
from optionsbeta.strategy.types import DecisionKind
from test_phase8_real_runtime import _later, _owner
from test_review_7926666770_compute_budget import (
    ControlledClock,
    _install_compute,
    _owner as _controlled_owner,
    _start,
    _update,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 to run local model weights",
)


def _journal(path: Path) -> list[tuple[str, str]]:
    with sqlite3.connect(path) as conn:
        return list(conn.execute("select kind, payload_json from event_journal order by rowid"))


def test_owner_lifecycle_reserves_fills_exits_and_survives_restart(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ReplayClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, paper=True, load_models=True, clock=clock, name="lifecycle.sqlite")
    path = owner.sqlite_path
    try:
        cfg = owner.submit_command(
            {
                "command_id": "cfg-lifecycle",
                "kind": "session_config",
                "expected_config_version": 1,
                "config": {"max_risk_per_trade": "5.00", "max_daily_loss": "5.00"},
            }
        )
        assert cfg.status == "applied", cfg.detail
        assert owner._separated_compute()
        owner.enqueue_frame(frame)
        start = owner.submit_command({"command_id": "start-lifecycle", "kind": "trading_start"})
        assert start.status == "applied", start.detail
        candidate = owner.enqueue_frame(_later(frame.request.cutoff_ns, "lifecycle-candidate"))  # type: ignore[arg-type]
        assert candidate.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE, candidate.decision.reasons
        assert owner.loop is not None
        runtime = owner.loop.runtime
        buys = [order for order in runtime.orders.orders.values() if order.intent.side.value == "BUY"]
        assert len(buys) == 1
        assert buys[0].reservation_id
        assert runtime.ledger.reserved > 0
        assert buys[0].intent.limit_price == candidate.decision.buy_limit

        fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
        owner.enqueue_frame(_later(fill_at, "lifecycle-fill"))  # type: ignore[arg-type]
        owner.advance_replay(fill_at + 1)
        assert runtime.positions.open_quantity() == 1
        assert buys[0].fills

        exit_at = frame.request.cutoff_ns + 60_000_000_000
        owner.enqueue_frame(_later(exit_at, "lifecycle-exit", bid="0.03", ask="0.05"))  # type: ignore[arg-type]
        sell_fill = exit_at + LATENCY_V1_NS + 3
        owner.enqueue_frame(_later(sell_fill, "lifecycle-exit-fill", bid="0.03", ask="0.05"))  # type: ignore[arg-type]
        owner.advance_replay(sell_fill + 1)
        if runtime.positions.open_quantity() > 0:
            emergency = owner.submit_command({"command_id": "em-lifecycle", "kind": "emergency_stop"})
            assert emergency.status == "applied"
            liq_at = sell_fill + LATENCY_V1_NS + 10
            owner.enqueue_frame(_later(liq_at, "lifecycle-liq", bid="0.03", ask="0.05"))  # type: ignore[arg-type]
            owner.advance_replay(liq_at + LATENCY_V1_NS + 3)
        assert runtime.positions.open_quantity() == 0
        sells = [order for order in runtime.orders.orders.values() if order.intent.side.value == "SELL"]
        assert sells and any(order.fills for order in sells)
        assert runtime.ledger.reserved == Decimal("0")
        cash = runtime.ledger.cash
        unsettled = dict(runtime.ledger.unsettled)
    finally:
        owner.close()

    events = _journal(path)
    kinds = {kind for kind, _ in events}
    assert "phase8_admit" in kinds
    assert "phase8_admit_effect" in kinds
    assert any("entry" in payload for kind, payload in events if kind == "phase8_admit_effect")

    restarted = _owner(tmp_path, paper=True, load_models=True, clock=ReplayClock(frame.request.cutoff_ns), name="lifecycle.sqlite")
    try:
        assert restarted.loop is not None
        recovered = restarted.loop.runtime
        assert recovered.ledger.cash == cash
        assert dict(recovered.ledger.unsettled) == unsettled
        assert recovered.positions.open_quantity() == 0
        before_orders = set(recovered.orders.orders)
        restarted.enqueue_frame(gated_real_frame(request_id="after-lifecycle-restart"))
        if restarted.recovery_required or restarted.entry_invalid:
            assert set(recovered.orders.orders) == before_orders
        assert not [
            order
            for order in recovered.orders.orders.values()
            if order.intent.side.value == "BUY" and order.machine.working and not order.machine.terminal
            and order.order_id not in {item.order_id for item in buys}
        ]
    finally:
        restarted.close()


def test_risk_configuration_change_during_compute_vetoes_entry(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _controlled_owner(tmp_path, clock, name="risk-change.sqlite")
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-risk-change")
        seen: dict[str, object] = {}

        def change_risk() -> None:
            result = owner.submit_command(
                {
                    "command_id": "risk-change",
                    "kind": "session_config",
                    "expected_config_version": 1,
                    "config": {"max_risk_per_trade": "1.00", "max_daily_loss": "1.00"},
                }
            )
            seen["status"] = result.status

        _install_compute(owner, clock, duration_ns=2_270_000_000, during=change_risk)
        result = owner.enqueue_frame(gated_real_frame(request_id="risk-change-frame"))
        assert seen.get("status") == "applied"
        assert owner.loop is not None
        runtime = owner.loop.runtime
        assert result.decision.kind is DecisionKind.ABSTAIN
        assert any("configuration changed during the decision" in reason for reason in result.decision.reasons)
        assert runtime.orders.orders == {}
        assert runtime.ledger.reserved == Decimal("0")
    finally:
        owner.close()


def test_newer_admitted_generation_during_compute_discards_late_result(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _controlled_owner(tmp_path, clock, name="late-result.sqlite")
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-late")

        def newer() -> None:
            owner.admit_quote(
                gated_real_frame(
                    request_id="newer-generation",
                    cutoff_ns=clock.utc_now_ns(),
                    mono_ns=clock.monotonic_ns(),
                )
            )

        _install_compute(owner, clock, duration_ns=2_270_000_000, during=newer)
        result = owner.enqueue_frame(gated_real_frame(request_id="late-result"))
        assert owner.loop is not None
        assert not [
            order
            for order in owner.loop.runtime.orders.orders.values()
            if order.intent.side.value == "BUY"
        ], result.decision.reasons
        effects = owner.call_on_owner(
            lambda: [
                json.loads(event["payload_json"])
                for event in owner._store.list_events()
                if event["kind"] == "phase8_admit_effect"
            ]
        )
        assert effects
    finally:
        owner.close()


def test_fresh_quote_update_is_used_without_advancing_generation(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _controlled_owner(tmp_path, clock, name="book-update.sqlite")
    try:
        generation_before = owner._admit_generation
        assert owner.observe_books((_update(clock),))
        owner.call_on_owner(lambda: owner._drain_book_updates(limit=16))
        assert GATED_CONTRACT_ID in owner.books_by_instrument
        assert owner._admit_generation == generation_before
        assert owner._iv_by_instrument[GATED_CONTRACT_ID][0] == Decimal("0.05")
    finally:
        owner.close()


_ = _update
