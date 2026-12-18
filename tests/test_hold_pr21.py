"""HOLD 7794727064 regressions for transactional paper OMS accounting."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.execution.order_manager import SimulatedCrash
from optionsbeta.execution.order_state_machine import OrderState, OrderTransitionError
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.risk.capital_ledger import CapitalLedger
from optionsbeta.risk.session_config import SessionConfigError, default_session_config
from optionsbeta.risk.types import SupervisorState
from optionsbeta.strategy.engine import LATENCY_V1_NS
from optionsbeta.strategy.types import LimitIntent, Side
from phase7_support import (
    FEES,
    NEXT_OPEN,
    OPEN,
    book,
    clock,
    contract,
    decision,
    enter,
    health,
    ready_runtime,
    recover_runtime,
    store,
)


def test_crash_after_reserve_journal_keeps_reservation(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    runtime.crash_after = "after_journal_reserve"
    with pytest.raises(SimulatedCrash):
        enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path)
    assert recovered.ledger.reserved == Decimal("4.02")
    assert recovered.supervisor.state is SupervisorState.RECONCILING
    recovered.reconcile(clock(OPEN + 20), health=health(clock(OPEN + 20)))
    assert recovered.orders.unknown_orders() is True
    recovered.close()
    recovered_store.close()


def test_crash_after_fill_journal_keeps_position_and_fill_seq(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    runtime.crash_after = "after_journal_fill"
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    with pytest.raises(SimulatedCrash):
        runtime.on_book("entry-1", book(available=fill_at), clock=clock(fill_at), health=health(clock(fill_at)))
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path)
    assert recovered.positions.open_quantity() == 1
    assert recovered.orders._seq >= 1
    fill_id = recovered.orders.orders["entry-1"].fills[0].fill_id
    assert fill_id.endswith("-1")
    recovered.close()
    recovered_store.close()


def test_duplicate_and_conflicting_order_ids(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    first, order = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    assert first.approved is True
    again, same = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    assert same is order
    with pytest.raises(Exception, match="conflict"):
        runtime.orders.submit_entry(
            order_id="entry-1",
            intent=LimitIntent(
                intent_id="conflict",
                side=Side.BUY,
                instrument_id="AAPL-OPT",
                quantity=2,
                limit_price="0.04",
                submit_ns=OPEN + 10,
                latency_ns=LATENCY_V1_NS,
                timeout_ns=OPEN + 10 + 5_000_000_000,
                decision_end_ns=OPEN + 900_000_000_000,
                clock_domain_id="synth-domain",
                valid_until_ns=OPEN + 2_000_000_010,
            ),
            reserve=Decimal("8.04"),
            clock_utc_ns=OPEN + 11,
        )
    runtime.close()
    opened.close()
    _ = again


def test_liquidity_reobservation_after_restart_does_not_refill(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.02", bid="0.01", quantity=2)
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    observed = book(available=fill_at, ask="0.02", bid="0.01", ask_size=1)
    runtime.on_book("entry-1", observed, clock=clock(fill_at), health=health(clock(fill_at)))
    assert runtime.orders.orders["entry-1"].filled_qty == 1
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path)
    recovered.on_book("entry-1", observed, clock=clock(fill_at + 1), health=health(clock(fill_at + 1)))
    assert recovered.orders.orders["entry-1"].filled_qty == 1
    recovered.close()
    recovered_store.close()


def test_close_path_partial_exit_and_risk_breach(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.02", bid="0.01", quantity=2)
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        book(available=fill_at, ask="0.02", bid="0.01", ask_size=2),
        clock=clock(fill_at),
        health=health(clock(fill_at)))
    assert runtime.positions.open_quantity() == 2
    runtime.ledger.mark_unrealized(Decimal("-5.00"))
    exit_at = fill_at + 1
    runtime.manage_exits(
        instrument_id="AAPL-OPT",
        book=book(available=exit_at, ask="0.02", bid="0.01", bid_size=1),
        clock=clock(exit_at),
        risk_breached=True,
    )
    sells = [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL]
    assert sells
    sell_id = sells[0].order_id
    sell_fill_at = exit_at + LATENCY_V1_NS + 3
    runtime.on_book(
        sell_id,
        book(available=sell_fill_at, ask="0.02", bid="0.01", bid_size=1),
        clock=clock(sell_fill_at),
        health=health(clock(sell_fill_at)))
    assert runtime.positions.open_quantity() == 1
    assert runtime.ledger.open_premium == Decimal("2.00")
    runtime.close()
    opened.close()


def test_emergency_unknown_buy_is_not_illegally_canceled(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    runtime.orders.mark_unknown("entry-1", now_ns=OPEN + 11)
    runtime.emergency_stop(clock=clock(OPEN + 12), reason="owner emergency")
    assert runtime.orders.orders["entry-1"].machine.state is OrderState.UNKNOWN
    with pytest.raises(OrderTransitionError):
        runtime.orders.confirm_cancel("entry-1", now_ns=OPEN + 13)
    assert runtime.supervisor.state is SupervisorState.HALTED
    runtime.close()
    opened.close()


def test_graceful_stop_is_latched_and_survives_restart(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    runtime.graceful_stop(clock=clock(OPEN + 1), reason="session complete")
    denied, order = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    assert denied.approved is False
    assert order is None
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path)
    assert recovered.graceful_latched is True
    recovered.reconcile(clock(OPEN + 20), health=health(clock(OPEN + 20)))
    denied, _ = enter(recovered, order_id="entry-2", submit=OPEN + 30, ask="0.04", bid="0.03")
    assert denied.approved is False
    recovered.close()
    recovered_store.close()


def test_invalid_entry_orders_are_rejected(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    sample = clock(OPEN + 10)
    sell = runtime.try_entry(
        order_id="sell-1",
        decision=decision(ask="0.04", valid_until_ns=OPEN + 2_000_000_010),
        contract=contract(),
        book=book(available=OPEN + 10),
        clock=sample,
        health=health(sample),
        cost_assumption_version=FEES.version,
        intent=LimitIntent(
            intent_id="sell-1",
            side=Side.SELL,
            instrument_id="AAPL-OPT",
            quantity=1,
            limit_price="0.04",
            submit_ns=OPEN + 10,
            latency_ns=LATENCY_V1_NS,
            timeout_ns=OPEN + 5_000_000_010,
            decision_end_ns=OPEN + 900_000_000_000,
            clock_domain_id="synth-domain",
            valid_until_ns=OPEN + 2_000_000_010,
        ),
    )
    assert sell[0].approved is False
    mismatch = runtime.try_entry(
        order_id="ask-1",
        decision=decision(ask="0.05", valid_until_ns=OPEN + 2_000_000_010),
        contract=contract(),
        book=book(available=OPEN + 10, ask="0.04"),
        clock=sample,
        health=health(sample),
        cost_assumption_version=FEES.version,
    )
    assert mismatch[0].approved is False
    stale_book = book(available=OPEN + 10).model_copy(update={"observational_fresh": False})
    stale = runtime.try_entry(
        order_id="stale-1",
        decision=decision(ask="0.04", valid_until_ns=OPEN + 2_000_000_010),
        contract=contract(),
        book=stale_book,
        clock=sample,
        health=health(sample),
        cost_assumption_version=FEES.version,
    )
    assert stale[0].approved is False
    expired_clock = clock(OPEN + 10 + 3_000_000_000)
    expired = runtime.try_entry(
        order_id="exp-1",
        decision=decision(ask="0.04", valid_until_ns=OPEN + 2_000_000_010),
        contract=contract(),
        book=book(available=OPEN + 10 + 3_000_000_000),
        clock=expired_clock,
        health=health(expired_clock),
        cost_assumption_version=FEES.version,
    )
    assert expired[0].approved is False
    runtime.close()
    opened.close()


def test_disabled_paper_fails_before_reserve(tmp_path: Path) -> None:
    opened = store(tmp_path)
    runtime = PaperRuntime(opened, fees=FEES, paper_submission_enabled=False)
    runtime.reconcile(clock(OPEN), health=health(clock(OPEN)))
    runtime.start(clock(OPEN))
    denied, order = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    assert denied.approved is False
    assert order is None
    assert runtime.ledger.reserved == Decimal("0")
    runtime.close()
    opened.close()


def test_unknown_reconcile_requires_fill_evidence(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    runtime.orders.mark_unknown("entry-1", now_ns=OPEN + 11)
    with pytest.raises(ValueError):
        runtime.orders.reconcile_unknown(
            "entry-1",
            now_ns=OPEN + 12,
            remaining_qty=0,
        )
    runtime.close()
    opened.close()


def test_session_allocation_binds_percent_caps_and_invested_floor(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    with pytest.raises(Exception):
        runtime.apply_session_config(
            default_session_config().model_copy(
                update={
                    "version": 2,
                    "allocated_capital": Decimal("20.00"),
                    "max_risk_per_trade": Decimal("10.01"),
                    "max_daily_loss": Decimal("1.00"),
                }
            ),
            clock=clock(OPEN + 1),
        )
    enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    runtime.on_book("entry-1", book(available=fill_at), clock=clock(fill_at), health=health(clock(fill_at)))
    with pytest.raises(SessionConfigError, match="invested"):
        runtime.apply_session_config(
            default_session_config().model_copy(
                update={
                    "version": 2,
                    "allocated_capital": Decimal("1.00"),
                    "max_risk_per_trade": Decimal("0.05"),
                    "max_daily_loss": Decimal("0.05"),
                }
            ),
            clock=clock(fill_at + 1),
        )
    runtime.close()
    opened.close()


def test_multi_day_accounting_keeps_cash_and_resets_daily_pnl(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    runtime.ledger.record_realized(Decimal("1.25"))
    cash = runtime.ledger.cash
    settled = runtime.ledger.settled_cash
    runtime.roll_session_day(clock(NEXT_OPEN))
    assert runtime.ledger.cash == cash
    assert runtime.ledger.settled_cash == settled
    assert runtime.ledger.daily_realized() == Decimal("0")
    assert runtime.ledger.start_of_day_realized == Decimal("1.25")
    runtime.close()
    opened.close()


def test_negative_proceeds_are_not_clamped() -> None:
    ledger = CapitalLedger()
    ledger.reserve("r1", Decimal("4.02"))
    ledger.record_buy(reservation_id="r1", cost=Decimal("4.01"), premium=Decimal("4.00"))
    ledger.record_sell_proceeds(credit_id="c-neg", proceeds=Decimal("-0.05"), trade_ns=OPEN)
    assert ledger.cash == Decimal("95.94")
    assert ledger.settled_cash == Decimal("95.94")


def test_cancel_pending_partial_fill_stays_cancel_pending(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.02", bid="0.01", quantity=2)
    runtime.orders.request_cancel("entry-1", now_ns=OPEN + 11)
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        book(available=fill_at, ask="0.02", bid="0.01", ask_size=1),
        clock=clock(fill_at),
        health=health(clock(fill_at)))
    assert runtime.orders.orders["entry-1"].machine.state is OrderState.CANCEL_PENDING
    assert runtime.orders.orders["entry-1"].filled_qty == 1
    runtime.close()
    opened.close()
