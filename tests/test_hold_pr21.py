"""HOLD 7794727064 regressions for transactional paper OMS accounting."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.execution.order_manager import SimulatedCrash
from optionsbeta.execution.order_state_machine import OrderState, OrderTransitionError
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.market_data.sessions import instant
from optionsbeta.risk.capital_ledger import CapitalLedger
from optionsbeta.risk.session_config import SessionConfigError, default_session_config
from optionsbeta.risk.types import ClockSample, SupervisorState
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.sqlite_store import SqliteOperationalStore
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import LATENCY_V1_NS, TIMEOUT_V1_NS
from optionsbeta.strategy.types import LimitIntent, ResearchBook, Side

DAY = date(2026, 12, 16)
NEXT_DAY = date(2026, 12, 17)
OPEN = instant(DAY, 10, 0)
NEXT_OPEN = instant(NEXT_DAY, 10, 0)
FEES = VerifiedFeeSchedule(
    version="synthetic-fee-v1",
    per_contract_open="0.01",
    per_contract_close="0.01",
    synthetic=True,
)


def _clock(utc_ns: int, mono_ns: int = 1) -> ClockSample:
    return ClockSample(utc_ns=utc_ns, mono_ns=mono_ns, clock_domain_id="synth-domain")


def _book(*, available: int, ask: str = "0.04", bid: str = "0.03", bid_size: int = 5, ask_size: int = 5) -> ResearchBook:
    return ResearchBook(
        instrument_id="AAPL-OPT",
        bid=bid,
        ask=ask,
        bid_size=bid_size,
        ask_size=ask_size,
        source_ns=available,
        quote_time_ns=available,
        request_ns=available,
        receipt_ns=available,
        available_ns=available,
        clock_domain_id="synth-domain",
        observation_kind="source_change",
        observational_fresh=True,
        observational_skew_ok=True,
    )


def _intent(*, submit_ns: int, quantity: int = 1, limit: str = "0.04", side: Side = Side.BUY) -> LimitIntent:
    return LimitIntent(
        intent_id="paper-entry",
        side=side,
        instrument_id="AAPL-OPT",
        quantity=quantity,
        limit_price=limit,
        submit_ns=submit_ns,
        latency_ns=LATENCY_V1_NS,
        timeout_ns=submit_ns + TIMEOUT_V1_NS,
        decision_end_ns=submit_ns + 900_000_000_000,
        clock_domain_id="synth-domain",
        valid_until_ns=submit_ns + 2_000_000_000,
    )


def _store(tmp_path: Path) -> SqliteOperationalStore:
    fence = make_fence(tmp_path / "catalog.json")
    store = SqliteOperationalStore(
        tmp_path / "ops.sqlite",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    store.open()
    return store


def _ready(tmp_path: Path) -> tuple[SqliteOperationalStore, PaperRuntime]:
    store = _store(tmp_path)
    runtime = PaperRuntime(store, fees=FEES, paper_submission_enabled=True)
    runtime.reconcile(_clock(OPEN), health_ok=True)
    runtime.start(_clock(OPEN))
    return store, runtime


def _recover(tmp_path: Path) -> tuple[SqliteOperationalStore, PaperRuntime]:
    store = SqliteOperationalStore(
        tmp_path / "ops.sqlite",
        fence=make_fence(tmp_path / "catalog.json"),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    store.open()
    runtime = PaperRuntime(store, fees=FEES, paper_submission_enabled=True)
    runtime.recover()
    return store, runtime


def test_crash_after_reserve_journal_keeps_reservation(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    runtime.crash_after = "after_journal_reserve"
    with pytest.raises(SimulatedCrash):
        runtime.try_entry(
            order_id="entry-1",
            intent=_intent(submit_ns=OPEN + 10),
            book=_book(available=OPEN + 10),
            clock=_clock(OPEN + 10),
        )
    store.close()
    recovered_store, recovered = _recover(tmp_path)
    assert recovered.ledger.reserved == Decimal("4.02")
    assert recovered.supervisor.state is SupervisorState.RECONCILING
    recovered.reconcile(_clock(OPEN + 20), health_ok=True)
    assert recovered.orders.unknown_orders() is True
    recovered_store.close()


def test_crash_after_fill_journal_keeps_position_and_fill_seq(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=_book(available=OPEN + 10),
        clock=_clock(OPEN + 10),
    )
    runtime.crash_after = "after_journal_fill"
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    with pytest.raises(SimulatedCrash):
        runtime.on_book("entry-1", _book(available=fill_at), clock=_clock(fill_at))
    store.close()
    recovered_store, recovered = _recover(tmp_path)
    assert recovered.positions.open_quantity() == 1
    assert recovered.orders._seq >= 1
    fill_id = recovered.orders.orders["entry-1"].fills[0].fill_id
    assert fill_id.endswith("-1")
    recovered_store.close()


def test_duplicate_and_conflicting_order_ids(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    first, order = runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=_book(available=OPEN + 10),
        clock=_clock(OPEN + 10),
    )
    assert first.approved is True
    again, same = runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=_book(available=OPEN + 10),
        clock=_clock(OPEN + 10),
    )
    assert same is order
    with pytest.raises(Exception, match="conflict"):
        runtime.orders.submit_entry(
            order_id="entry-1",
            intent=_intent(submit_ns=OPEN + 10, quantity=2),
            reserve=Decimal("8.04"),
            clock_utc_ns=OPEN + 11,
        )
    store.close()
    _ = again


def test_liquidity_reobservation_after_restart_does_not_refill(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10, quantity=2, limit="0.02"),
        book=_book(available=OPEN + 10, ask="0.02", bid="0.01"),
        clock=_clock(OPEN + 10),
    )
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    book = _book(available=fill_at, ask="0.02", bid="0.01", ask_size=1)
    runtime.on_book("entry-1", book, clock=_clock(fill_at))
    assert runtime.orders.orders["entry-1"].filled_qty == 1
    store.close()
    recovered_store, recovered = _recover(tmp_path)
    recovered.reconcile(_clock(fill_at + 1), health_ok=True)
    recovered.on_book("entry-1", book, clock=_clock(fill_at + 1))
    assert recovered.orders.orders["entry-1"].filled_qty == 1
    recovered_store.close()


def test_close_path_partial_exit_and_risk_breach(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10, quantity=2, limit="0.02"),
        book=_book(available=OPEN + 10, ask="0.02", bid="0.01"),
        clock=_clock(OPEN + 10),
    )
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        _book(available=fill_at, ask="0.02", bid="0.01", ask_size=2),
        clock=_clock(fill_at),
    )
    assert runtime.positions.open_quantity() == 2
    runtime.ledger.mark_unrealized(Decimal("-5.00"))
    exit_at = fill_at + 1
    runtime.manage_exits(
        instrument_id="AAPL-OPT",
        book=_book(available=exit_at, ask="0.02", bid="0.01", bid_size=1),
        clock=_clock(exit_at),
        risk_breached=True,
    )
    sells = [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL]
    assert sells
    sell_id = sells[0].order_id
    sell_fill_at = exit_at + LATENCY_V1_NS + 3
    runtime.on_book(
        sell_id,
        _book(available=sell_fill_at, ask="0.02", bid="0.01", bid_size=1),
        clock=_clock(sell_fill_at),
    )
    assert runtime.positions.open_quantity() == 1
    assert runtime.ledger.realized_pnl != 0 or runtime.positions.open_quantity() == 1
    store.close()


def test_emergency_unknown_buy_is_not_illegally_canceled(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=_book(available=OPEN + 10),
        clock=_clock(OPEN + 10),
    )
    runtime.orders.mark_unknown("entry-1", now_ns=OPEN + 11)
    runtime.emergency_stop(clock=_clock(OPEN + 12), reason="owner emergency")
    assert runtime.orders.orders["entry-1"].machine.state is OrderState.UNKNOWN
    with pytest.raises(OrderTransitionError):
        runtime.orders.confirm_cancel("entry-1", now_ns=OPEN + 13)
    assert runtime.supervisor.state is SupervisorState.HALTED
    store.close()


def test_graceful_stop_is_latched_and_survives_restart(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    runtime.graceful_stop(clock=_clock(OPEN + 1), reason="session complete")
    decision, order = runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=_book(available=OPEN + 10),
        clock=_clock(OPEN + 10),
    )
    assert decision.approved is False
    assert order is None
    store.close()
    recovered_store, recovered = _recover(tmp_path)
    assert recovered.graceful_latched is True
    recovered.reconcile(_clock(OPEN + 20), health_ok=True)
    denied, _ = recovered.try_entry(
        order_id="entry-2",
        intent=_intent(submit_ns=OPEN + 30),
        book=_book(available=OPEN + 30),
        clock=_clock(OPEN + 30),
    )
    assert denied.approved is False
    recovered_store.close()


def test_invalid_entry_orders_are_rejected(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    sell = runtime.try_entry(
        order_id="sell-1",
        intent=_intent(submit_ns=OPEN + 10, side=Side.SELL),
        book=_book(available=OPEN + 10),
        clock=_clock(OPEN + 10),
    )
    assert sell[0].approved is False
    mismatch = runtime.try_entry(
        order_id="ask-1",
        intent=_intent(submit_ns=OPEN + 10, limit="0.05"),
        book=_book(available=OPEN + 10, ask="0.04"),
        clock=_clock(OPEN + 10),
    )
    assert mismatch[0].approved is False
    stale_book = _book(available=OPEN + 10).model_copy(update={"observational_fresh": False})
    stale = runtime.try_entry(
        order_id="stale-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=stale_book,
        clock=_clock(OPEN + 10),
    )
    assert stale[0].approved is False
    expired = runtime.try_entry(
        order_id="exp-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=_book(available=OPEN + 10 + 3_000_000_000),
        clock=_clock(OPEN + 10 + 3_000_000_000),
    )
    assert expired[0].approved is False
    store.close()


def test_disabled_paper_fails_before_reserve(tmp_path: Path) -> None:
    store = _store(tmp_path)
    runtime = PaperRuntime(store, fees=FEES, paper_submission_enabled=False)
    runtime.reconcile(_clock(OPEN), health_ok=True)
    runtime.start(_clock(OPEN))
    decision, order = runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=_book(available=OPEN + 10),
        clock=_clock(OPEN + 10),
    )
    assert decision.approved is False
    assert order is None
    assert runtime.ledger.reserved == Decimal("0")
    store.close()


def test_unknown_reconcile_requires_fill_evidence(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=_book(available=OPEN + 10),
        clock=_clock(OPEN + 10),
    )
    runtime.orders.mark_unknown("entry-1", now_ns=OPEN + 11)
    with pytest.raises(ValueError):
        runtime.orders.reconcile_unknown(
            "entry-1",
            now_ns=OPEN + 12,
            remaining_qty=0,
        )
    store.close()


def test_session_allocation_binds_percent_caps_and_invested_floor(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    with pytest.raises(Exception):
        runtime.apply_session_config(
            default_session_config().model_copy(
                update={
                    "version": 2,
                    "allocated_capital": Decimal("20.00"),
                    "max_risk_per_trade": Decimal("5.00"),
                    "max_daily_loss": Decimal("1.00"),
                }
            ),
            clock=_clock(OPEN + 1),
        )
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        book=_book(available=OPEN + 10),
        clock=_clock(OPEN + 10),
    )
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    runtime.on_book("entry-1", _book(available=fill_at), clock=_clock(fill_at))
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
            clock=_clock(fill_at + 1),
        )
    store.close()


def test_multi_day_accounting_keeps_cash_and_resets_daily_pnl(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    runtime.ledger.record_realized(Decimal("1.25"))
    cash = runtime.ledger.cash
    settled = runtime.ledger.settled_cash
    runtime.roll_session_day(_clock(NEXT_OPEN))
    assert runtime.ledger.cash == cash
    assert runtime.ledger.settled_cash == settled
    assert runtime.ledger.daily_realized() == Decimal("0")
    assert runtime.ledger.start_of_day_realized == Decimal("1.25")
    store.close()


def test_negative_proceeds_are_not_clamped() -> None:
    ledger = CapitalLedger()
    ledger.reserve("r1", Decimal("4.02"))
    ledger.record_buy(reservation_id="r1", cost=Decimal("4.01"), premium=Decimal("4.00"))
    ledger.record_sell_proceeds(credit_id="c-neg", proceeds=Decimal("-0.05"), trade_ns=OPEN)
    assert ledger.cash == Decimal("95.94")
    assert ledger.settled_cash == Decimal("95.94")


def test_cancel_pending_partial_fill_stays_cancel_pending(tmp_path: Path) -> None:
    store, runtime = _ready(tmp_path)
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10, quantity=2, limit="0.02"),
        book=_book(available=OPEN + 10, ask="0.02", bid="0.01"),
        clock=_clock(OPEN + 10),
    )
    runtime.orders.request_cancel("entry-1", now_ns=OPEN + 11)
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        _book(available=fill_at, ask="0.02", bid="0.01", ask_size=1),
        clock=_clock(fill_at),
    )
    assert runtime.orders.orders["entry-1"].machine.state is OrderState.CANCEL_PENDING
    assert runtime.orders.orders["entry-1"].filled_qty == 1
    store.close()
