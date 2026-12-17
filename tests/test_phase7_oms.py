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
from optionsbeta.risk.settlement import settlement_open_ns
from optionsbeta.risk.types import ClockSample
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.sqlite_store import SqliteOperationalStore
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import LATENCY_V1_NS, TIMEOUT_V1_NS
from optionsbeta.strategy.types import FillStatus, LimitIntent, ResearchBook, Side

ROOT = Path(__file__).resolve().parents[1]
DAY = date(2026, 12, 16)
OPEN = instant(DAY, 10, 0)
FEES = VerifiedFeeSchedule(
    version="synthetic-fee-v1",
    per_contract_open="0.01",
    per_contract_close="0.01",
    synthetic=True,
)


def _clock(utc_ns: int, mono_ns: int = 1) -> ClockSample:
    return ClockSample(utc_ns=utc_ns, mono_ns=mono_ns, clock_domain_id="synth-domain")


def _book(*, available: int, ask: str = "0.04", bid: str = "0.03", ask_size: int = 5) -> ResearchBook:
    return ResearchBook(
        instrument_id="AAPL-OPT",
        bid=bid,
        ask=ask,
        bid_size=5,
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


def _intent(*, submit_ns: int, quantity: int = 1, timeout_ns: int | None = None) -> LimitIntent:
    return LimitIntent(
        intent_id="paper-entry",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=quantity,
        limit_price="0.04",
        submit_ns=submit_ns,
        latency_ns=LATENCY_V1_NS,
        timeout_ns=submit_ns + TIMEOUT_V1_NS if timeout_ns is None else timeout_ns,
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


def _runtime(tmp_path: Path, *, paper: bool = True) -> tuple[SqliteOperationalStore, PaperRuntime]:
    store = _store(tmp_path)
    runtime = PaperRuntime(
        store,
        fees=FEES,
        paper_submission_enabled=paper,
        committed_runtime=True,
    )
    runtime.start(_clock(OPEN))
    return store, runtime


def test_committed_session_config_preserves_hard_caps() -> None:
    config = load_config(ROOT / "config" / "system.yaml")
    assert config.session.allocated_capital == Decimal("100.00")
    assert config.session.max_risk_per_trade == Decimal("5.00")
    assert config.session.max_daily_loss == Decimal("5.00")
    assert config.execution.paper_submission_enabled is False
    with pytest.raises(Exception):
        SessionConfig(max_risk_per_trade="5.01")
    with pytest.raises(Exception):
        SessionTradingConfig(
            version=1,
            allocated_capital="100.00",
            max_risk_per_trade="5.01",
            max_daily_loss="5.00",
        )


def test_session_config_is_versioned_and_auditable(tmp_path: Path) -> None:
    store, runtime = _runtime(tmp_path)
    proposed = default_session_config().model_copy(
        update={
            "version": 2,
            "allocated_capital": Decimal("80.00"),
            "max_risk_per_trade": Decimal("4.00"),
            "max_daily_loss": Decimal("4.00"),
            "daily_net_realized_profit_target": Decimal("1.00"),
        }
    )
    applied = runtime.apply_session_config(proposed, clock=_clock(OPEN + 1))
    assert applied.version == 2
    assert runtime.audit[-1]["to_version"] == 2
    with pytest.raises(SessionConfigError, match="increment"):
        runtime.apply_session_config(proposed, clock=_clock(OPEN + 2))
    store.close()


def test_profit_target_stops_entries_without_forcing_trades(tmp_path: Path) -> None:
    store, runtime = _runtime(tmp_path)
    runtime.ledger.record_realized(Decimal("1.00"))
    runtime.apply_session_config(
        default_session_config().model_copy(
            update={"version": 2, "daily_net_realized_profit_target": Decimal("1.00")}
        ),
        clock=_clock(OPEN + 1),
    )
    decision, order = runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        ask=Decimal("0.04"),
        clock=_clock(OPEN + 10),
    )
    assert decision.approved is False
    assert "profit target" in " ".join(decision.reasons)
    assert order is None
    store.close()


def test_atomic_reservation_restart_and_no_overspend(tmp_path: Path) -> None:
    store, runtime = _runtime(tmp_path)
    decision, order = runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        ask=Decimal("0.04"),
        clock=_clock(OPEN + 10),
    )
    assert decision.approved is True
    assert order is not None
    reserved = runtime.ledger.reserved
    assert reserved == Decimal("4.02")
    store.close()

    recovered_store = SqliteOperationalStore(
        tmp_path / "ops.sqlite",
        fence=make_fence(tmp_path / "catalog.json"),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    recovered_store.open()
    recovered = PaperRuntime(recovered_store, fees=FEES, paper_submission_enabled=True)
    recovered.recover()
    assert recovered.ledger.reserved == reserved
    assert recovered.orders.orders["entry-1"].machine.state is OrderState.WORKING
    recovered_store.close()


def test_pre_arrival_book_does_not_fill_and_timeout_is_not_a_fill(tmp_path: Path) -> None:
    store, runtime = _runtime(tmp_path)
    submit = OPEN + 10
    _, order = runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=submit),
        ask=Decimal("0.04"),
        clock=_clock(submit),
    )
    assert order is not None
    runtime.on_book("entry-1", _book(available=submit), clock=_clock(submit))
    assert runtime.orders.orders["entry-1"].filled_qty == 0
    timeout_at = submit + TIMEOUT_V1_NS
    runtime.on_book("entry-1", None, clock=_clock(timeout_at))
    timed = runtime.orders.orders["entry-1"]
    assert timed.filled_qty == 0
    assert timed.machine.state is OrderState.WORKING
    assert runtime.ledger.reserved == Decimal("4.02")
    store.close()


def test_partial_fill_conserves_residual_reservation(tmp_path: Path) -> None:
    store, runtime = _runtime(tmp_path)
    submit = OPEN + 10
    runtime.config = default_session_config()
    _, order = runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=submit, quantity=2),
        ask=Decimal("0.02"),
        clock=_clock(submit),
    )
    assert order is not None
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        _book(available=fill_at, ask="0.02", bid="0.01", ask_size=1),
        clock=_clock(fill_at),
    )
    filled = runtime.orders.orders["entry-1"]
    assert filled.filled_qty == 1
    assert filled.remaining_qty >= 1
    assert filled.machine.state is OrderState.PARTIALLY_FILLED
    assert runtime.positions.open_quantity() == 1
    assert runtime.ledger.reserved > 0
    store.close()


def test_cancel_fill_race_keeps_fill_and_unknown_holds_reservation(tmp_path: Path) -> None:
    store, runtime = _runtime(tmp_path)
    submit = OPEN + 10
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=submit),
        ask=Decimal("0.04"),
        clock=_clock(submit),
    )
    runtime.orders.request_cancel("entry-1", now_ns=submit + 1)
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book("entry-1", _book(available=fill_at), clock=_clock(fill_at))
    runtime.orders.confirm_cancel("entry-1", now_ns=fill_at + 1)
    assert runtime.orders.orders["entry-1"].machine.state is OrderState.FILLED
    runtime.try_entry(
        order_id="entry-2",
        intent=_intent(submit_ns=fill_at + 10),
        ask=Decimal("0.04"),
        clock=_clock(fill_at + 10),
    )
    # Open position from the first fill blocks a second entry.
    assert "entry-2" not in runtime.orders.orders

    store2 = _store(tmp_path / "unknown")
    other = PaperRuntime(store2, fees=FEES, paper_submission_enabled=True)
    other.start(_clock(OPEN))
    other.try_entry(
        order_id="unk-1",
        intent=_intent(submit_ns=OPEN + 10),
        ask=Decimal("0.04"),
        clock=_clock(OPEN + 10),
    )
    reserved = other.ledger.reserved
    other.orders.mark_unknown("unk-1", now_ns=OPEN + 20)
    decision, order = other.try_entry(
        order_id="unk-2",
        intent=_intent(submit_ns=OPEN + 30),
        ask=Decimal("0.04"),
        clock=_clock(OPEN + 30),
    )
    assert decision.approved is False
    assert order is None
    assert other.ledger.reserved == reserved
    store.close()
    store2.close()


def test_settlement_is_t_plus_one_and_unknown_settlement_freezes(tmp_path: Path) -> None:
    ledger = CapitalLedger()
    ledger.reserve("r1", Decimal("4.02"))
    ledger.record_buy(reservation_id="r1", cost=Decimal("4.02"))
    proceeds = Decimal("3.00")
    ledger.record_sell_proceeds(credit_id="c1", proceeds=proceeds, trade_ns=OPEN)
    assert ledger.settled_cash == Decimal("95.98")
    assert ledger.cash == Decimal("98.98")
    ledger.apply_settlements(OPEN)
    assert ledger.settled_cash == Decimal("95.98")
    settle_at = settlement_open_ns(OPEN)
    ledger.apply_settlements(settle_at)
    assert ledger.settled_cash == Decimal("98.98")

    store, runtime = _runtime(tmp_path)
    runtime.ledger.unknown_settlement = True
    decision, order = runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=OPEN + 10),
        ask=Decimal("0.04"),
        clock=_clock(OPEN + 10),
    )
    assert decision.approved is False
    assert order is None
    store.close()


def test_emergency_cancels_residual_without_flattening_position(tmp_path: Path) -> None:
    store, runtime = _runtime(tmp_path)
    submit = OPEN + 10
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=submit, quantity=2),
        ask=Decimal("0.02"),
        clock=_clock(submit),
    )
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        _book(available=fill_at, ask="0.02", bid="0.01", ask_size=1),
        clock=_clock(fill_at),
    )
    assert runtime.positions.open_quantity() == 1
    runtime.emergency_stop(clock=_clock(fill_at + 1), reason="owner emergency")
    assert runtime.orders.orders["entry-1"].machine.state is OrderState.CANCELED
    assert runtime.positions.open_quantity() == 1
    assert runtime.supervisor.state.value == "HALTED"
    store.close()


def test_session_end_records_unresolved_and_does_not_flatten(tmp_path: Path) -> None:
    store, runtime = _runtime(tmp_path)
    submit = OPEN + 10
    runtime.try_entry(
        order_id="entry-1",
        intent=_intent(submit_ns=submit),
        ask=Decimal("0.04"),
        clock=_clock(submit),
    )
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book("entry-1", _book(available=fill_at), clock=_clock(fill_at))
    runtime.session_end(clock=_clock(fill_at + 1), instrument_id="AAPL-OPT")
    assert runtime.positions.positions["AAPL-OPT"].unresolved is True
    assert runtime.positions.open_quantity() == 1
    store.close()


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
