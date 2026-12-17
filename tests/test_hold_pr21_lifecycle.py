"""HOLD 7794984411 exact round-trip, restart, residual, and settlement accounting."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.execution.order_manager import SimulatedCrash
from optionsbeta.execution.order_state_machine import OrderState
from optionsbeta.execution.paper_runtime import PaperRuntime, RuntimeInconsistent
from optionsbeta.risk.session_config import default_session_config
from optionsbeta.risk.settlement import settlement_open_ns
from optionsbeta.risk.types import FillIdentity, SupervisorState
from optionsbeta.strategy.engine import LATENCY_V1_NS, TIMEOUT_V1_NS
from optionsbeta.strategy.exit import last_eligible_exit_submit_ns
from optionsbeta.strategy.types import Side
from phase7_support import (
    FEES,
    NEXT_OPEN,
    OPEN,
    SESSION_END,
    balances,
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


def _close_via_horizon(runtime: PaperRuntime, *, fill_at: int, bid: str, ask: str) -> int:
    exit_at = fill_at + 60_000_000_000
    runtime.on_clock(clock(exit_at), health=health(clock(exit_at)), book=book(available=exit_at, ask=ask, bid=bid))
    sells = [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL]
    assert sells, "horizon exit must submit a close order"
    sell_id = sells[-1].order_id
    sell_fill = exit_at + LATENCY_V1_NS + 3
    runtime.on_book(sell_id, book(available=sell_fill, ask=ask, bid=bid), clock=clock(sell_fill), health=health(clock(sell_fill)))
    return sell_fill


def _restart_identical(tmp_path: Path, before: dict[str, object], *, now: int) -> None:
    recovered_store, recovered = recover_runtime(tmp_path)
    recovered.reconcile(clock(now), health=health(clock(now)))
    assert balances(recovered) == before
    recovered.close()
    recovered_store.close()


def test_profitable_round_trip_exact_balances_survive_restart(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    decision_out, order = enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.01")
    assert decision_out.approved is True
    assert order is not None
    assert order.intent.quantity == 1
    assert runtime.ledger.reserved == Decimal("2.02")
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book("entry-1", book(available=fill_at, ask="0.02", bid="0.01"), clock=clock(fill_at), health=health(clock(fill_at)))
    assert runtime.positions.open_quantity() == 1
    assert runtime.ledger.cash == Decimal("97.99")
    assert runtime.ledger.settled_cash == Decimal("97.99")
    assert runtime.ledger.reserved == Decimal("0.01")
    assert runtime.ledger.open_premium == Decimal("2.00")
    sell_fill = _close_via_horizon(runtime, fill_at=fill_at, bid="0.03", ask="0.04")
    assert runtime.positions.open_quantity() == 0
    assert runtime.ledger.open_premium == Decimal("0")
    assert runtime.ledger.reserved == Decimal("0")
    assert runtime.ledger.cash == Decimal("100.98")
    assert runtime.ledger.settled_cash == Decimal("97.99")
    assert runtime.ledger.realized_pnl == Decimal("0.98")
    before = balances(runtime)
    runtime.close()
    opened.close()
    _restart_identical(tmp_path, before, now=sell_fill + 1)

    recovered_store, recovered = recover_runtime(tmp_path)
    settle_at = settlement_open_ns(sell_fill)
    recovered.reconcile(clock(settle_at), health=health(clock(settle_at)))
    assert recovered.ledger.settled_cash == Decimal("100.98")
    assert recovered.ledger.cash == Decimal("100.98")
    settled = balances(recovered)
    recovered.close()
    recovered_store.close()
    _restart_identical(tmp_path, settled, now=settle_at)


def test_loss_and_flat_round_trips_conserve_exact_ledger(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="loss-1", submit=submit, ask="0.03", bid="0.02")
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book("loss-1", book(available=fill_at, ask="0.03", bid="0.02"), clock=clock(fill_at), health=health(clock(fill_at)))
    assert runtime.ledger.cash == Decimal("96.99")
    assert runtime.ledger.open_premium == Decimal("3.00")
    sell_fill = _close_via_horizon(runtime, fill_at=fill_at, bid="0.01", ask="0.02")
    assert runtime.positions.open_quantity() == 0
    assert runtime.ledger.open_premium == Decimal("0")
    assert runtime.ledger.cash == Decimal("97.98")
    assert runtime.ledger.realized_pnl == Decimal("-2.02")
    before = balances(runtime)
    runtime.close()
    opened.close()
    _restart_identical(tmp_path, before, now=sell_fill + 1)

    opened, runtime = ready_runtime(tmp_path / "flat")
    enter(runtime, order_id="flat-1", submit=submit, ask="0.02", bid="0.01")
    runtime.on_book("flat-1", book(available=fill_at, ask="0.02", bid="0.01"), clock=clock(fill_at), health=health(clock(fill_at)))
    sell_fill = _close_via_horizon(runtime, fill_at=fill_at, bid="0.02", ask="0.03")
    assert runtime.ledger.open_premium == Decimal("0")
    assert runtime.ledger.cash == Decimal("99.98")
    assert runtime.ledger.realized_pnl == Decimal("-0.02")
    before = balances(runtime)
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path / "flat")
    recovered.reconcile(clock(sell_fill + 1), health=health(clock(sell_fill + 1)))
    assert balances(recovered) == before
    recovered.close()
    recovered_store.close()


def test_partial_close_releases_entry_basis_and_survives_restart(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="entry-2", submit=submit, ask="0.02", bid="0.01", quantity=2)
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-2",
        book(available=fill_at, ask="0.02", bid="0.01", ask_size=2),
        clock=clock(fill_at),
        health=health(clock(fill_at)))
    assert runtime.positions.open_quantity() == 2
    assert runtime.ledger.open_premium == Decimal("4.00")
    assert runtime.ledger.cash == Decimal("95.98")
    assert runtime.ledger.reserved == Decimal("0.02")
    exit_at = fill_at + 60_000_000_000
    runtime.on_clock(clock(exit_at), health=health(clock(exit_at)), book=book(available=exit_at, ask="0.04", bid="0.03", bid_size=1))
    sells = [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL]
    assert sells[0].intent.quantity == 2
    sell_fill = exit_at + LATENCY_V1_NS + 3
    runtime.on_book(
        sells[0].order_id,
        book(available=sell_fill, ask="0.04", bid="0.03", bid_size=1),
        clock=clock(sell_fill),
        health=health(clock(sell_fill)))
    assert runtime.positions.open_quantity() == 1
    assert runtime.ledger.open_premium == Decimal("2.00")
    assert runtime.ledger.reserved == Decimal("0.01")
    assert runtime.ledger.cash == Decimal("98.97")
    assert runtime.ledger.realized_pnl == Decimal("0.98")
    before = balances(runtime)
    sell_id = sells[0].order_id
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path)
    recovered.reconcile(clock(sell_fill + 1), health=health(clock(sell_fill + 1)))
    assert balances(recovered) == before
    assert recovered.orders.orders[sell_id].remaining_qty == 1
    residual_fill = sell_fill + LATENCY_V1_NS + 4
    recovered.on_book(
        sell_id,
        book(available=residual_fill, ask="0.04", bid="0.03", bid_size=2),
        clock=clock(residual_fill),
        health=health(clock(residual_fill)))
    assert recovered.orders.orders[sell_id].filled_qty == 2
    assert recovered.orders.orders[sell_id].remaining_qty == 0
    assert recovered.positions.open_quantity() == 0
    assert recovered.ledger.open_premium == Decimal("0")
    assert recovered.ledger.cash == Decimal("101.96")
    assert recovered.ledger.realized_pnl == Decimal("1.96")
    recovered.close()
    recovered_store.close()


def test_partial_fill_restart_cannot_refill_consumed_or_residual_quantity(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="entry-2", submit=submit, ask="0.02", bid="0.01", quantity=2)
    fill_at = submit + LATENCY_V1_NS + 3
    first = book(available=fill_at, ask="0.02", bid="0.01", ask_size=1)
    runtime.on_book("entry-2", first, clock=clock(fill_at), health=health(clock(fill_at)))
    assert runtime.orders.orders["entry-2"].filled_qty == 1
    assert runtime.orders.orders["entry-2"].remaining_qty == 1
    runtime.close()
    opened.close()

    recovered_store, recovered = recover_runtime(tmp_path)
    recovered.reconcile(clock(fill_at + 1), health=health(clock(fill_at + 1)))
    recovered.start(clock(fill_at + 1))
    recovered.on_book("entry-2", first, clock=clock(fill_at + 1), health=health(clock(fill_at + 1)))
    assert recovered.orders.orders["entry-2"].filled_qty == 1
    changed = book(available=fill_at + 2, ask="0.02", bid="0.01", ask_size=2)
    recovered.on_book("entry-2", changed, clock=clock(fill_at + 2 + LATENCY_V1_NS), health=health(clock(fill_at + 2 + LATENCY_V1_NS)))
    assert recovered.orders.orders["entry-2"].filled_qty == 2
    assert recovered.positions.open_quantity() == 2
    recovered.close()
    recovered_store.close()


def test_multi_day_settled_sale_survives_restart(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.01")
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book("entry-1", book(available=fill_at, ask="0.02", bid="0.01"), clock=clock(fill_at), health=health(clock(fill_at)))
    sell_fill = _close_via_horizon(runtime, fill_at=fill_at, bid="0.03", ask="0.04")
    runtime.graceful_stop(clock=clock(sell_fill + 1), reason="day complete")
    cash = runtime.ledger.cash
    runtime.close()
    opened.close()

    recovered_store, recovered = recover_runtime(tmp_path)
    recovered.reconcile(clock(NEXT_OPEN), health=health(clock(NEXT_OPEN)))
    recovered.roll_session_day(clock(NEXT_OPEN))
    assert recovered.ledger.cash == cash
    assert recovered.ledger.settled_cash == Decimal("100.98")
    assert recovered.ledger.daily_realized() == Decimal("0")
    after = balances(recovered)
    recovered.close()
    recovered_store.close()

    again_store, again = recover_runtime(tmp_path)
    again.reconcile(clock(NEXT_OPEN + 1), health=health(clock(NEXT_OPEN + 1)))
    assert again.ledger.settled_cash == Decimal("100.98")
    assert again.ledger.cash == cash
    again.close()
    again_store.close()
    _ = after


def test_entry_requires_start_candidate_health_and_session_day(tmp_path: Path) -> None:
    opened = store(tmp_path)
    runtime = PaperRuntime(opened, fees=FEES, paper_submission_enabled=True)
    sample = clock(OPEN)
    runtime.reconcile(sample, health=health(sample))
    denied, order = enter(runtime, order_id="prestart", submit=OPEN + 10, ask="0.02", bid="0.01")
    assert denied.approved is False
    assert order is None
    runtime.start(sample)
    future = book(available=OPEN + 10).model_copy(update={"available_ns": OPEN + 10 + 1})
    future_decision, future_order = runtime.try_entry(
        order_id="future-1",
        decision=decision(ask="0.04", valid_until_ns=OPEN + 2_000_000_010),
        contract=contract(),
        book=future,
        clock=clock(OPEN + 10),
        health=health(clock(OPEN + 10)),
        cost_assumption_version=FEES.version,
    )
    assert future_decision.approved is False
    assert future_order is None
    stale_health, _ = runtime.try_entry(
        order_id="stale-health",
        decision=decision(ask="0.04", valid_until_ns=OPEN + 2_000_000_010),
        contract=contract(),
        book=book(available=OPEN + 10),
        clock=clock(OPEN + 10),
        health=health(clock(OPEN + 9)),
        cost_assumption_version=FEES.version,
    )
    assert stale_health.approved is False
    runtime.close()
    opened.close()

    opened, runtime = ready_runtime(tmp_path / "day")
    next_clock = clock(NEXT_OPEN)
    denied_day, order = runtime.try_entry(
        order_id="next-day",
        decision=decision(ask="0.02", valid_until_ns=NEXT_OPEN + 2_000_000_000),
        contract=contract(),
        book=book(available=NEXT_OPEN, ask="0.02", bid="0.01"),
        clock=next_clock,
        health=health(next_clock),
        cost_assumption_version=FEES.version,
    )
    assert denied_day.approved is False
    assert order is None
    runtime.close()
    opened.close()


def test_second_runtime_cannot_own_the_same_store(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    with pytest.raises(RuntimeError, match="already owns"):
        PaperRuntime(opened, fees=FEES, paper_submission_enabled=True)
    runtime.close()
    opened.close()


def test_unknown_reconcile_rejects_invented_or_inconsistent_fills(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="unk-1", submit=OPEN + 10, ask="0.02", bid="0.01")
    runtime.orders.mark_unknown("unk-1", now_ns=OPEN + 11)
    runtime.on_book("unk-1", book(available=OPEN + 10 + LATENCY_V1_NS + 3, ask="0.02", bid="0.01"), clock=clock(OPEN + 10 + LATENCY_V1_NS + 3), health=health(clock(OPEN + 10 + LATENCY_V1_NS + 3)))
    assert runtime.orders.orders["unk-1"].filled_qty == 0
    invented = FillIdentity(
        fill_id="invented-1",
        order_id="unk-1",
        instrument_id="AAPL-OPT",
        quantity=1,
        price=Decimal("0.02"),
        consideration=Decimal("0.02"),
        utc_ns=OPEN + 12,
        liquidity_identity=None,
    )
    with pytest.raises(ValueError):
        runtime.orders.reconcile_unknown(
            "unk-1",
            now_ns=OPEN + 13,
            fills=(invented,),
            remaining_qty=0,
        )
    runtime.close()
    opened.close()


@pytest.mark.parametrize(
    ("boundary", "reserved", "filled"),
    (
        ("after_journal_reserve", Decimal("4.02"), 0),
        ("after_memory_reserve", Decimal("4.02"), 0),
        ("after_journal_submit", Decimal("4.02"), 0),
        ("after_journal_working", Decimal("4.02"), 0),
    ),
)
def test_crash_boundaries_replay_identical_reservation(
    tmp_path: Path, boundary: str, reserved: Decimal, filled: int
) -> None:
    opened, runtime = ready_runtime(tmp_path)
    runtime.crash_after = boundary
    with pytest.raises(SimulatedCrash):
        enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.04", bid="0.03")
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path)
    assert recovered.ledger.reserved == reserved
    assert recovered.orders.orders["entry-1"].filled_qty == filled
    recovered.reconcile(clock(OPEN + 20), health=health(clock(OPEN + 20)))
    if boundary == "after_journal_working":
        assert recovered.orders.unknown_orders() is False
        assert recovered.orders.orders["entry-1"].machine.state is OrderState.WORKING
    else:
        assert recovered.orders.unknown_orders() is True
    recovered.close()
    recovered_store.close()


def test_fill_crash_and_cancel_restart_preserve_identities(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.02", bid="0.01")
    runtime.crash_after = "after_journal_fill"
    fill_at = OPEN + 10 + LATENCY_V1_NS + 3
    with pytest.raises(SimulatedCrash):
        runtime.on_book("entry-1", book(available=fill_at, ask="0.02", bid="0.01"), clock=clock(fill_at), health=health(clock(fill_at)))
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path)
    assert recovered.positions.open_quantity() == 1
    assert recovered.ledger.cash == Decimal("97.99")
    assert recovered.ledger.open_premium == Decimal("2.00")
    recovered.close()
    recovered_store.close()

    opened, runtime = ready_runtime(tmp_path / "cancel")
    enter(runtime, order_id="cxl-1", submit=OPEN + 10, ask="0.02", bid="0.01")
    runtime.request_cancel("cxl-1", clock=clock(OPEN + 11))
    runtime.confirm_cancel("cxl-1", clock=clock(OPEN + 12))
    assert runtime.orders.orders["cxl-1"].machine.state is OrderState.CANCELED
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path / "cancel")
    recovered.on_book("cxl-1", book(available=fill_at, ask="0.02", bid="0.01"), clock=clock(fill_at), health=health(clock(fill_at)))
    assert recovered.orders.orders["cxl-1"].filled_qty == 0
    assert recovered.orders.orders["cxl-1"].machine.state is OrderState.CANCELED
    recovered.close()
    recovered_store.close()
    _ = SupervisorState


def _proof_fill(*, fill_id: str, order_id: str, observed, price: str, utc_ns: int, quantity: int = 1) -> FillIdentity:
    return FillIdentity(
        fill_id=fill_id,
        order_id=order_id,
        instrument_id=observed.instrument_id,
        quantity=quantity,
        price=Decimal(price),
        consideration=Decimal(price) * Decimal(quantity),
        utc_ns=utc_ns,
        liquidity_identity=observed.liquidity_identity(),
    )


def test_unknown_partial_reconcile_matches_live_and_recovered_balances(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="unk-2", submit=submit, ask="0.02", bid="0.01", quantity=2)
    fill_at = submit + LATENCY_V1_NS + 3
    first = book(available=fill_at, ask="0.02", bid="0.01", ask_size=1)
    runtime.on_book("unk-2", first, clock=clock(fill_at), health=health(clock(fill_at)))
    runtime.mark_unknown("unk-2", clock=clock(fill_at + 1))
    runtime.reconcile_unknown("unk-2", clock=clock(fill_at + 2), remaining_qty=1)
    assert runtime.orders.orders["unk-2"].machine.state is OrderState.PARTIALLY_FILLED
    assert runtime.positions.open_quantity() == 1
    assert runtime.ledger.cash == Decimal("97.99")
    assert runtime.ledger.open_premium == Decimal("2.00")
    assert runtime.ledger.reserved == Decimal("2.03")
    live = balances(runtime)
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path)
    recovered.reconcile(clock(fill_at + 3), health=health(clock(fill_at + 3)))
    assert recovered.positions.open_quantity() == 1
    assert balances(recovered)["cash"] == live["cash"]
    assert balances(recovered)["open_premium"] == live["open_premium"]
    assert balances(recovered)["reserved"] == live["reserved"]
    recovered.close()
    recovered_store.close()

    opened, runtime = ready_runtime(tmp_path / "cancel")
    enter(runtime, order_id="unk-3", submit=submit, ask="0.02", bid="0.01", quantity=2)
    runtime.on_book("unk-3", first, clock=clock(fill_at), health=health(clock(fill_at)))
    runtime.request_cancel("unk-3", clock=clock(fill_at + 1))
    runtime.mark_unknown("unk-3", clock=clock(fill_at + 2))
    runtime.reconcile_unknown("unk-3", clock=clock(fill_at + 3), remaining_qty=1, canceled=True)
    assert runtime.orders.orders["unk-3"].machine.state is OrderState.CANCELED
    assert runtime.orders.orders["unk-3"].remaining_qty == 0
    assert runtime.orders.orders["unk-3"].filled_qty == 1
    assert runtime.positions.open_quantity() == 1
    assert runtime.ledger.cash == Decimal("97.99")
    assert runtime.ledger.reserved == Decimal("0.01")
    live = balances(runtime)
    runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path / "cancel")
    recovered.reconcile(clock(fill_at + 4), health=health(clock(fill_at + 4)))
    assert recovered.positions.open_quantity() == 1
    assert balances(recovered)["cash"] == live["cash"]
    assert balances(recovered)["reserved"] == live["reserved"]
    recovered.close()
    recovered_store.close()


def test_invalid_reconcile_evidence_does_not_append(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="unk-1", submit=OPEN + 10, ask="0.02", bid="0.01")
    runtime.mark_unknown("unk-1", clock=clock(OPEN + 11))
    before = len(runtime.journal.events())
    invented = FillIdentity(
        fill_id="invented-2",
        order_id="unk-1",
        instrument_id="AAPL-OPT",
        quantity=1,
        price=Decimal("0.02"),
        consideration=Decimal("0.02"),
        utc_ns=OPEN + 10 + LATENCY_V1_NS + 3,
        liquidity_identity=("not-proof",),
    )
    with pytest.raises(ValueError):
        runtime.reconcile_unknown("unk-1", clock=clock(OPEN + 20), fills=(invented,), remaining_qty=0)
    assert len(runtime.journal.events()) == before
    with pytest.raises(ValueError):
        runtime.reconcile_unknown("unk-1", clock=clock(OPEN + 21), remaining_qty=0, rejected=True)
    assert len(runtime.journal.events()) == before
    runtime.close()
    opened.close()


def test_fabricated_or_reused_liquidity_reconcile_is_rejected_without_append(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="unk-4", submit=submit, ask="0.02", bid="0.01", quantity=2)
    fill_at = submit + LATENCY_V1_NS + 3
    first = book(available=fill_at, ask="0.02", bid="0.01", ask_size=1)
    runtime.on_book("unk-4", first, clock=clock(fill_at), health=health(clock(fill_at)))
    runtime.mark_unknown("unk-4", clock=clock(fill_at + 1))
    before = len(runtime.journal.events())
    fabricated_book = book(available=fill_at + 2, ask="0.02", bid="0.01", ask_size=1)
    fabricated = _proof_fill(
        fill_id="unk-4-fabricated",
        order_id="unk-4",
        observed=fabricated_book,
        price="0.02",
        utc_ns=fill_at + 2,
    )
    with pytest.raises(ValueError, match="committed simulator fill evidence"):
        runtime.reconcile_unknown("unk-4", clock=clock(fill_at + 3), fills=(fabricated,), remaining_qty=0)
    assert len(runtime.journal.events()) == before
    reused = _proof_fill(
        fill_id="unk-4-reused",
        order_id="unk-4",
        observed=first,
        price="0.02",
        utc_ns=fill_at + 2,
    )
    with pytest.raises(ValueError):
        runtime.reconcile_unknown("unk-4", clock=clock(fill_at + 4), fills=(reused,), remaining_qty=0)
    assert len(runtime.journal.events()) == before
    with pytest.raises(ValueError, match="cancellation evidence"):
        runtime.reconcile_unknown("unk-4", clock=clock(fill_at + 5), remaining_qty=1, canceled=True)
    assert len(runtime.journal.events()) == before
    assert runtime.orders.orders["unk-4"].machine.state is OrderState.UNKNOWN
    runtime.close()
    opened.close()


def test_reopened_same_contract_uses_new_lot_horizon(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="lot-1", submit=submit, ask="0.02", bid="0.01")
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book("lot-1", book(available=fill_at, ask="0.02", bid="0.01"), clock=clock(fill_at), health=health(clock(fill_at)))
    _close_via_horizon(runtime, fill_at=fill_at, bid="0.03", ask="0.04")
    assert runtime.positions.open_quantity() == 0
    second_submit = fill_at + 70_000_000_000
    enter(runtime, order_id="lot-2", submit=second_submit, ask="0.02", bid="0.01")
    second_fill = second_submit + LATENCY_V1_NS + 3
    runtime.on_book(
        "lot-2",
        book(available=second_fill, ask="0.02", bid="0.01"),
        clock=clock(second_fill),
        health=health(clock(second_fill)),
    )
    assert runtime.positions.open_quantity() == 1
    assert min(fill.utc_ns for fill in runtime.positions.positions["AAPL-OPT"].fills) == second_fill
    runtime.on_clock(
        clock(second_fill + 1),
        book=book(available=second_fill + 1, ask="0.04", bid="0.03"),
        health=health(clock(second_fill + 1)),
    )
    sells = [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL and not order.machine.terminal]
    assert sells == []
    runtime.close()
    opened.close()


def test_duplicate_order_id_rejects_conflicting_candidate(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    first, order = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.02", bid="0.01")
    assert first.approved is True
    conflict, same = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.03", bid="0.02")
    assert conflict.approved is False
    assert same is None
    retry, again = enter(runtime, order_id="entry-1", submit=OPEN + 10, ask="0.02", bid="0.01")
    assert retry.approved is True
    assert again is order
    runtime.close()
    opened.close()


def test_stale_quote_cannot_fill_or_mark_and_clock_marks_after_fill(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.01")
    fill_at = submit + LATENCY_V1_NS + 3
    stale_book = book(available=fill_at, ask="0.02", bid="0.01").model_copy(update={"observational_fresh": False})
    runtime.on_book(
        "entry-1",
        stale_book,
        clock=clock(fill_at),
        health=health(clock(fill_at)),
    )
    assert runtime.orders.orders["entry-1"].filled_qty == 0
    runtime.on_clock(
        clock(fill_at),
        book=book(available=fill_at, ask="0.02", bid="0.01"),
        health=health(clock(fill_at)),
    )
    assert runtime.positions.open_quantity() == 1
    assert runtime.ledger.unrealized_pnl == Decimal("-1.02")
    runtime.close()
    opened.close()


def test_on_clock_marks_loss_before_independent_risk_exit(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.02")
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        book(available=fill_at, ask="0.02", bid="0.02"),
        clock=clock(fill_at),
        health=health(clock(fill_at)),
    )
    assert runtime.ledger.daily_loss == Decimal("0.02")
    runtime.apply_session_config(
        default_session_config().model_copy(
            update={
                "version": 2,
                "allocated_capital": runtime.ledger.settled_cash,
                "max_risk_per_trade": Decimal("4.00"),
                "max_daily_loss": Decimal("1.00"),
            }
        ),
        clock=clock(fill_at + 1),
    )
    mark_at = fill_at + 2
    runtime.on_clock(
        clock(mark_at),
        book=book(available=mark_at, ask="0.02", bid="0.01"),
        health=health(clock(mark_at)),
    )
    assert runtime.ledger.unrealized_pnl == Decimal("-1.02")
    assert runtime.ledger.daily_loss == Decimal("1.02")
    sells = [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL]
    assert sells, "same-clock marked loss must initiate the risk exit"
    runtime.close()
    opened.close()


def test_deadline_invalid_quote_records_unresolved_without_order(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    submit = OPEN + 10
    enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.01")
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-1",
        book(available=fill_at, ask="0.02", bid="0.01"),
        clock=clock(fill_at),
        health=health(clock(fill_at)),
    )
    deadline = last_eligible_exit_submit_ns(
        session_or_contract_end_ns=SESSION_END,
        latency_ns=LATENCY_V1_NS,
        timeout_ns_span=TIMEOUT_V1_NS,
    )
    crossed = book(available=deadline, ask="0.02", bid="0.03")
    runtime.on_clock(clock(deadline), book=crossed, health=health(clock(deadline)))
    assert runtime.positions.positions["AAPL-OPT"].unresolved is True
    assert [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL] == []
    runtime.close()
    opened.close()

    opened, runtime = ready_runtime(tmp_path / "domain")
    enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.01")
    runtime.on_book(
        "entry-1",
        book(available=fill_at, ask="0.02", bid="0.01"),
        clock=clock(fill_at),
        health=health(clock(fill_at)),
    )
    wrong = book(available=deadline, ask="0.04", bid="0.03").model_copy(update={"clock_domain_id": "other-domain"})
    runtime.on_clock(clock(deadline), book=wrong, health=health(clock(deadline)))
    assert runtime.positions.positions["AAPL-OPT"].unresolved is True
    assert [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL] == []
    runtime.close()
    opened.close()

    opened, runtime = ready_runtime(tmp_path / "size")
    enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.01")
    runtime.on_book(
        "entry-1",
        book(available=fill_at, ask="0.02", bid="0.01"),
        clock=clock(fill_at),
        health=health(clock(fill_at)),
    )
    invalid_size = book(available=deadline, ask="0.04", bid="0.03", bid_size=0)
    runtime.on_clock(clock(deadline), book=invalid_size, health=health(clock(deadline)))
    assert runtime.positions.positions["AAPL-OPT"].unresolved is True
    assert [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL] == []
    runtime.close()
    opened.close()


def test_safety_exit_submits_when_model_health_is_not_ready(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path / "buy")
    submit = OPEN + 10
    enter(runtime, order_id="entry-buy", submit=submit, ask="0.02", bid="0.01")
    fill_at = submit + LATENCY_V1_NS + 3
    runtime.on_book(
        "entry-buy",
        book(available=fill_at, ask="0.02", bid="0.01"),
        clock=clock(fill_at),
        health=health(clock(fill_at), ready=False),
    )
    assert runtime.orders.orders["entry-buy"].filled_qty == 0
    runtime.close()
    opened.close()

    opened, runtime = ready_runtime(tmp_path)
    enter(runtime, order_id="entry-1", submit=submit, ask="0.02", bid="0.01")
    runtime.on_book(
        "entry-1",
        book(available=fill_at, ask="0.02", bid="0.01"),
        clock=clock(fill_at),
        health=health(clock(fill_at)),
    )
    deadline = last_eligible_exit_submit_ns(
        session_or_contract_end_ns=SESSION_END,
        latency_ns=LATENCY_V1_NS,
        timeout_ns_span=TIMEOUT_V1_NS,
    )
    sample = clock(deadline)
    runtime.on_clock(
        sample,
        book=book(available=deadline, ask="0.04", bid="0.03"),
        health=health(sample, ready=False),
    )
    assert runtime.mark_available is True
    assert runtime.ledger.unrealized_pnl == Decimal("0.98")
    sells = [order for order in runtime.orders.orders.values() if order.intent.side is Side.SELL]
    assert sells, "safety liquidation must not wait on model or health readiness"
    sell_id = sells[-1].order_id
    sell_fill = deadline + LATENCY_V1_NS + 3
    runtime.on_book(
        sell_id,
        book(available=sell_fill, ask="0.02", bid="0.03"),
        clock=clock(sell_fill),
        health=health(clock(sell_fill), ready=False),
    )
    assert runtime.orders.orders[sell_id].filled_qty == 0
    assert runtime.positions.open_quantity() == 1
    runtime.on_book(
        sell_id,
        book(available=sell_fill + 1, ask="0.04", bid="0.03"),
        clock=clock(sell_fill + 1),
        health=health(clock(sell_fill + 1), ready=False),
    )
    assert runtime.orders.orders[sell_id].filled_qty == 1
    assert runtime.positions.open_quantity() == 0
    assert runtime.ledger.open_premium == Decimal("0")
    assert runtime.ledger.reserved == Decimal("0")
    assert runtime.ledger.cash == Decimal("100.98")
    assert runtime.ledger.settled_cash == Decimal("97.99")
    assert runtime.ledger.realized_pnl == Decimal("0.98")
    runtime.close()
    opened.close()


def test_closed_runtime_cannot_mutate_and_journal_fault_poisons(tmp_path: Path) -> None:
    opened, runtime = ready_runtime(tmp_path)
    runtime.close()
    with pytest.raises(RuntimeError, match="closed"):
        enter(runtime, order_id="closed-1", submit=OPEN + 10, ask="0.02", bid="0.01")
    opened.close()

    opened, runtime = ready_runtime(tmp_path / "fault")
    runtime.journal.fault_after_append = True
    with pytest.raises(RuntimeError, match="journal fault"):
        runtime.apply_session_config(
            default_session_config().model_copy(update={"version": 2}),
            clock=clock(OPEN + 1),
        )
    with pytest.raises(RuntimeInconsistent):
        enter(runtime, order_id="fault-1", submit=OPEN + 10, ask="0.02", bid="0.01")
    runtime.close()
    opened.close()
