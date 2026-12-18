"""Phase 7 paper ledger, risk gates, OMS races, settlement, and recovery."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.config import SessionConfig, load_config
from optionsbeta.execution.order_state_machine import OrderState, OrderStateMachine, OrderTransitionError
from optionsbeta.execution.paper_adapter import LiveRoutingForbidden, PaperAdapter
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.market_data.sessions import instant
from optionsbeta.risk.capital_ledger import CapitalLedger, LedgerError
from optionsbeta.risk.session_config import SessionConfigError, SessionTradingConfig, default_session_config
from optionsbeta.risk.settlement import SettlementUnknown, settlement_open_ns
from optionsbeta.risk.types import SupervisorState
from optionsbeta.strategy.engine import LATENCY_V1_NS, TIMEOUT_V1_NS
from optionsbeta.strategy.types import FillStatus
from phase7_support import (
    FEES,
    OPEN,
    book,
    clock,
    enter,
    health,
    ready_runtime,
    recover_runtime,
    store,
)

ROOT = Path(__file__).resolve().parents[1]
DAY = date(2026, 12, 16)


def test_committed_session_config_preserves_hard_caps() -> None:
    config = load_config(ROOT / "config" / "system.yaml")
    assert config.session.allocated_capital == Decimal("100.00")
    assert config.session.max_risk_per_trade == Decimal("50.00")
    assert config.session.max_daily_loss == Decimal("50.00")
    assert config.execution.paper_submission_enabled is False
    with pytest.raises(Exception):
        SessionConfig(max_risk_per_trade="50.01")
    with pytest.raises(Exception):
        SessionTradingConfig(
            version=1,
            allocated_capital="100.00",
            max_risk_per_trade="50.01",
            max_daily_loss="50.00",
        )
    with pytest.raises(Exception):
        SessionTradingConfig(
            version=1,
            allocated_capital="20.00",
            max_risk_per_trade="10.01",
            max_daily_loss="1.00",
        )


def test_session_config_is_versioned_and_auditable(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    proposed = default_session_config().model_copy(
        update={
            "version": 2,
            "allocated_capital": Decimal("80.00"),
            "max_risk_per_trade": Decimal("4.00"),
            "max_daily_loss": Decimal("4.00"),
            "daily_net_realized_profit_target": Decimal("1.00"),
        }
    )
    applied = runtime.apply_session_config(proposed, clock=clock(OPEN + 1))
    assert applied.version == 2
    assert runtime.audit[-1]["to_version"] == 2
    with pytest.raises(SessionConfigError, match="increment"):
        runtime.apply_session_config(proposed, clock=clock(OPEN + 2))
    runtime.close()
    opened.close()


def test_profit_target_stops_entries_without_forcing_trades(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    runtime.ledger.record_realized(Decimal("1.00"))
    runtime.apply_session_config(
        default_session_config().model_copy(
            update={"version": 2, "daily_net_realized_profit_target": Decimal("1.00")}
        ),
        clock=clock(OPEN + 1),
    )
    decision, order = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    assert decision.approved is False
    assert "profit target" in " ".join(decision.reasons)
    assert order is None
    runtime.close()
    opened.close()


def test_atomic_reservation_restart_and_no_overspend(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    decision, order = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    assert decision.approved is True
    assert order is not None
    reserved = runtime.ledger.reserved
    assert reserved == Decimal("4.02")
    runtime.close()
    opened.close()

    recovered_store, recovered = recover_runtime(tmp_path)
    assert recovered.ledger.reserved == reserved
    assert recovered.orders.orders["entry-1"].machine.state is OrderState.WORKING
    assert recovered.supervisor.state is SupervisorState.RECONCILING
    recovered.reconcile(clock(OPEN + 20), health=health(clock(OPEN + 20)))
    assert recovered.supervisor.state is SupervisorState.READY
    recovered.close()
    recovered_store.close()


def test_pre_arrival_book_does_not_fill_and_timeout_is_not_a_fill(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    _, order = enter(runtime, order_id="entry-1", submit=submit, ask="0.04", bid="0.03")
    assert order is not None
    runtime.on_book("entry-1", book(available=submit), clock=clock(submit), health=health(clock(submit)))
    assert runtime.orders.orders["entry-1"].filled_qty == 0
    timeout_at = submit + TIMEOUT_V1_NS
    runtime.on_book("entry-1", None, clock=clock(timeout_at), health=health(clock(timeout_at)))
    timed = runtime.orders.orders["entry-1"]
    assert timed.filled_qty == 0
    assert timed.machine.state is OrderState.CANCELED
    assert runtime.ledger.reserved == Decimal("0")
    runtime.close()
    opened.close()


def test_partial_fill_conserves_residual_reservation(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    _, order = enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.01", quantity=2)
    assert order is not None
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        book(available=fill_at, ask="0.02", bid="0.01", ask_size=1),
        clock=clock(fill_at),
        health=health(clock(fill_at)))
    filled = runtime.orders.orders["entry-1"]
    assert filled.filled_qty == 1
    assert filled.remaining_qty >= 1
    assert filled.machine.state is OrderState.PARTIALLY_FILLED
    assert runtime.positions.open_quantity() == 1
    assert runtime.ledger.reserved > 0
    runtime.close()
    opened.close()


def test_cancel_fill_race_keeps_fill_and_unknown_holds_reservation(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="entry-1", submit=submit, ask="0.04", bid="0.03")
    runtime.orders.request_cancel("entry-1", now_ns=submit + 1)
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book("entry-1", book(available=fill_at), clock=clock(fill_at), health=health(clock(fill_at)))
    runtime.orders.confirm_cancel("entry-1", now_ns=fill_at + 1)
    assert runtime.orders.orders["entry-1"].machine.state is OrderState.FILLED
    decision, order = enter(runtime, order_id="entry-2", submit=fill_at + 10, ask="0.04", bid="0.03")
    assert decision.approved is False
    assert order is None
    runtime.close()
    opened.close()

    store2 = store(tmp_path / "unknown", name="unknown.sqlite")
    other = PaperRuntime(store2, fees=FEES, paper_submission_enabled=True)
    other.reconcile(clock(OPEN), health=health(clock(OPEN)))
    other.start(clock(OPEN))
    enter(other, order_id="unk-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    reserved = other.ledger.reserved
    other.orders.mark_unknown("unk-1", now_ns=OPEN + 20)
    decision, order = enter(other, order_id="unk-2", submit=OPEN + 30, ask="0.04", bid="0.03")
    assert decision.approved is False
    assert order is None
    assert other.ledger.reserved == reserved
    other.close()
    store2.close()


def test_settlement_is_t_plus_one_and_unknown_settlement_freezes(tmp_path: Path) -> None:
    ledger = CapitalLedger()
    ledger.reserve("r1", Decimal("4.02"))
    ledger.record_buy(reservation_id="r1", cost=Decimal("4.01"), premium=Decimal("4.00"))
    proceeds = Decimal("3.00")
    ledger.record_sell_proceeds(credit_id="c1", proceeds=proceeds, trade_ns=OPEN)
    assert ledger.settled_cash == Decimal("95.99")
    assert ledger.cash == Decimal("98.99")
    ledger.apply_settlements(OPEN)
    assert ledger.settled_cash == Decimal("95.99")
    settle_at = settlement_open_ns(OPEN)
    ledger.apply_settlements(settle_at)
    assert ledger.settled_cash == Decimal("98.99")

    opened, runtime = ready_runtime(tmp_path)
    runtime.ledger.unknown_settlement = True
    decision, order = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    assert decision.approved is False
    assert order is None
    runtime.close()
    opened.close()
    with pytest.raises(SettlementUnknown):
        settlement_open_ns(instant(DAY, 17, 0))


def test_emergency_cancels_residual_without_flattening_position(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.01", quantity=2)
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        book(available=fill_at, ask="0.02", bid="0.01", ask_size=1),
        clock=clock(fill_at),
        health=health(clock(fill_at)))
    assert runtime.positions.open_quantity() == 1
    runtime.emergency_stop(clock=clock(fill_at + 1), reason="owner emergency")
    assert runtime.orders.orders["entry-1"].machine.state is OrderState.CANCELED
    assert runtime.positions.open_quantity() == 1
    assert runtime.supervisor.state.value == "HALTED"
    runtime.close()
    opened.close()


def test_session_end_records_unresolved_and_does_not_flatten(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="entry-1", submit=submit, ask="0.04", bid="0.03")
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book("entry-1", book(available=fill_at), clock=clock(fill_at), health=health(clock(fill_at)))
    runtime.session_end(clock=clock(fill_at + 1), instrument_id="AAPL-OPT")
    assert runtime.positions.positions["AAPL-OPT"].unresolved is True
    assert runtime.positions.open_quantity() == 1
    runtime.close()
    opened.close()


def test_paper_adapter_cannot_reach_live_submit_and_disabled_paper_fails() -> None:
    adapter = PaperAdapter(paper_submission_enabled=False)
    with pytest.raises(LiveRoutingForbidden):
        adapter.submit("x")
    with pytest.raises(LiveRoutingForbidden):
        adapter.submit_live()
    machine = OrderStateMachine()
    machine.transition(OrderState.RISK_APPROVED)
    with pytest.raises(OrderTransitionError):
        machine.transition(OrderState.FILLED)
    source = Path(__file__).resolve().parents[1] / "src" / "optionsbeta" / "execution" / "paper_adapter.py"
    text = source.read_text(encoding="utf-8")
    assert "optionsbeta.broker" not in text
    assert "webull_read_only" not in text
    _ = FillStatus.TIMEOUT
    _ = LedgerError
    _ = PaperRuntime
