"""Phase 8 fixture paper loop, shadow path, restart, and safety exits."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.execution.paper_loop import LoopTick, PaperLoop
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.strategy.engine import LATENCY_V1_NS, TIMEOUT_V1_NS
from optionsbeta.strategy.policy import evaluate_research_paper_v1
from optionsbeta.strategy.types import ComparisonMarks, DecisionKind, ResearchGates
from phase7_support import FEES, OPEN, book, clock, contract, health, recover_runtime, store


def _gates(**overrides: object) -> ResearchGates:
    values = dict(
        forecast_batch_complete=True,
        forecast_unexpired=True,
        pricing_consumable=True,
        diagnostic_pricing=False,
        dividend_eligible=True,
        observed_iv_present=True,
        rate_assumption_version="synthetic-rate-v1",
        risk_free_rate="0.04",
        cost_assumption_version=FEES.version,
        cash="100.00",
        settled_cash="100.00",
        open_positions=0,
        daily_loss="0",
        starting_equity="100.00",
    )
    values.update(overrides)
    return ResearchGates(**values)


def _marks() -> tuple[ComparisonMarks, ...]:
    return (
        ComparisonMarks(
            instrument_id="AAPL-OPT",
            horizon_seconds=60,
            direct_chronos_observed_mid="0.05",
            structural_crr_median_mark="0.05",
        ),
    )


def _loop(tmp_path: Path, *, paper: bool = True, shadow: bool = False) -> tuple[object, PaperLoop]:
    opened = store(tmp_path)
    runtime = PaperRuntime(opened, fees=FEES, paper_submission_enabled=paper, committed_runtime=True)
    loop = PaperLoop(runtime, fees=FEES, shadow=shadow)
    start = clock(OPEN)
    loop.reconcile(start, health(start))
    loop.start(start)
    return opened, loop


def test_fixture_loop_uses_research_policy_and_exact_round_trip(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path)
    submit = OPEN + 10
    tick = LoopTick(
        clock=clock(submit),
        health=health(clock(submit)),
        book=book(available=submit, ask="0.02", bid="0.01"),
        contract=contract(),
        gates=_gates(),
        marks=_marks(),
        order_id="entry-1",
    )
    decision = loop.evaluate(tick)
    assert decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE
    risk, order = loop.submit_candidate(tick, decision, order_id="entry-1")
    assert risk.approved is True
    assert order is not None
    fill_at = submit + LATENCY_V1_NS + 3
    loop.on_book(
        "entry-1",
        LoopTick(
            clock=clock(fill_at),
            health=health(clock(fill_at)),
            book=book(available=fill_at, ask="0.02", bid="0.01"),
        ),
    )
    assert decision.quantity == 2
    assert loop.runtime.ledger.cash == Decimal("95.98")
    exit_at = fill_at + 60_000_000_000
    loop.on_clock(
        LoopTick(
            clock=clock(exit_at),
            health=health(clock(exit_at)),
            book=book(available=exit_at, ask="0.04", bid="0.03"),
        )
    )
    sells = [item for item in loop.runtime.orders.orders.values() if item.intent.side.value == "SELL"]
    assert sells
    sell_fill = exit_at + LATENCY_V1_NS + 3
    loop.on_book(
        sells[-1].order_id,
        LoopTick(
            clock=clock(sell_fill),
            health=health(clock(sell_fill)),
            book=book(available=sell_fill, ask="0.04", bid="0.03"),
        ),
    )
    assert loop.runtime.positions.open_quantity() == 0
    assert loop.runtime.ledger.cash == Decimal("101.96")
    assert loop.runtime.ledger.realized_pnl == Decimal("1.96")
    loop.runtime.close()
    opened.close()


def test_missing_forecast_inputs_abstain_without_orders(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path)
    submit = OPEN + 10
    decision = loop.evaluate(
        LoopTick(
            clock=clock(submit),
            health=health(clock(submit)),
            book=book(available=submit, ask="0.02", bid="0.01"),
        )
    )
    assert decision.kind is DecisionKind.ABSTAIN
    assert loop.runtime.orders.orders == {}
    loop.runtime.close()
    opened.close()


def test_shadow_records_intent_without_paper_orders(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path, paper=False, shadow=True)
    submit = OPEN + 10
    tick = LoopTick(
        clock=clock(submit),
        health=health(clock(submit)),
        book=book(available=submit, ask="0.02", bid="0.01"),
        contract=contract(),
        gates=_gates(),
        marks=_marks(),
        order_id="shadow-1",
    )
    decision = loop.evaluate(tick)
    assert decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE
    loop.submit_candidate(tick, decision, order_id="shadow-1")
    assert loop.shadow_intents
    assert loop.runtime.orders.orders == {}
    loop.runtime.close()
    opened.close()


def test_restart_reconcile_preserves_open_fill_balances(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path)
    submit = OPEN + 10
    tick = LoopTick(
        clock=clock(submit),
        health=health(clock(submit)),
        book=book(available=submit, ask="0.02", bid="0.01"),
        contract=contract(),
        gates=_gates(),
        marks=_marks(),
        order_id="entry-1",
    )
    decision = loop.evaluate(tick)
    loop.submit_candidate(tick, decision, order_id="entry-1")
    fill_at = submit + LATENCY_V1_NS + 3
    loop.on_book(
        "entry-1",
        LoopTick(
            clock=clock(fill_at),
            health=health(clock(fill_at)),
            book=book(available=fill_at, ask="0.02", bid="0.02"),
        ),
    )
    cash = loop.runtime.ledger.cash
    loop.runtime.close()
    opened.close()
    recovered_store, recovered = recover_runtime(tmp_path)
    recovered_loop = PaperLoop(recovered, fees=FEES)
    recovered_loop.restart_recover()
    recovered_loop.reconcile(clock(fill_at + 1), health(clock(fill_at + 1)))
    recovered_loop.on_clock(
        LoopTick(
            clock=clock(fill_at + 2),
            health=health(clock(fill_at + 2)),
            book=book(available=fill_at + 2, ask="0.02", bid="0.02"),
        )
    )
    assert recovered.ledger.cash == cash
    assert recovered.positions.open_quantity() == 2
    recovered.close()
    recovered_store.close()


def test_model_failure_does_not_block_safety_liquidation(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path)
    submit = OPEN + 10
    tick = LoopTick(
        clock=clock(submit),
        health=health(clock(submit)),
        book=book(available=submit, ask="0.02", bid="0.01"),
        contract=contract(),
        gates=_gates(),
        marks=_marks(),
        order_id="entry-1",
    )
    decision = loop.evaluate(tick)
    loop.submit_candidate(tick, decision, order_id="entry-1")
    fill_at = submit + LATENCY_V1_NS + 3
    loop.on_book(
        "entry-1",
        LoopTick(
            clock=clock(fill_at),
            health=health(clock(fill_at)),
            book=book(available=fill_at, ask="0.02", bid="0.01"),
        ),
    )
    loop.emergency_stop(clock(fill_at + 1), reason="fixture emergency")
    sells = [item for item in loop.runtime.orders.orders.values() if item.intent.side.value == "SELL"]
    assert sells
    sell_fill = fill_at + 1 + LATENCY_V1_NS + 3
    loop.on_book(
        sells[-1].order_id,
        LoopTick(
            clock=clock(sell_fill),
            health=health(clock(sell_fill), ready=False),
            book=book(available=sell_fill, ask="0.04", bid="0.03"),
        ),
    )
    assert loop.runtime.positions.open_quantity() == 0
    assert loop.runtime.ledger.cash == Decimal("101.96")
    assert loop.runtime.ledger.realized_pnl == Decimal("1.96")
    loop.runtime.close()
    opened.close()


def test_loop_decision_identity_matches_research_policy(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path)
    submit = OPEN + 10
    tick = LoopTick(
        clock=clock(submit),
        health=health(clock(submit)),
        book=book(available=submit, ask="0.02", bid="0.01"),
        contract=contract(),
        gates=_gates(),
        marks=_marks(),
    )
    direct = evaluate_research_paper_v1(
        cutoff_ns=tick.clock.utc_ns,
        contract=tick.contract,
        book=tick.book,
        gates=tick.gates,
        marks_by_horizon=tick.marks,
        fees=FEES,
    )
    looped = loop.evaluate(tick)
    assert looped.kind is direct.kind
    assert looped.quantity == direct.quantity
    assert looped.buy_limit == direct.buy_limit
    assert looped.policy_id == "research_paper_v1"
    assert loop.identities()["fee_version"] == FEES.version
    assert loop.latency.snapshot()["measured"] is True
    loop.runtime.close()
    opened.close()


def test_duplicate_book_does_not_consume_liquidity_twice(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path)
    submit = OPEN + 10
    tick = LoopTick(
        clock=clock(submit),
        health=health(clock(submit)),
        book=book(available=submit, ask="0.02", bid="0.01"),
        contract=contract(),
        gates=_gates(),
        marks=_marks(),
        order_id="entry-1",
    )
    decision = loop.evaluate(tick)
    loop.submit_candidate(tick, decision, order_id="entry-1")
    fill_at = submit + LATENCY_V1_NS + 3
    fill_tick = LoopTick(
        clock=clock(fill_at),
        health=health(clock(fill_at)),
        book=book(available=fill_at, ask="0.02", bid="0.01"),
    )
    loop.on_book("entry-1", fill_tick)
    cash = loop.runtime.ledger.cash
    qty = loop.runtime.positions.open_quantity()
    loop.on_book("entry-1", fill_tick)
    assert loop.runtime.positions.open_quantity() == qty
    assert loop.runtime.ledger.cash == cash
    loop.runtime.close()
    opened.close()


def test_partial_fill_and_timeout_remain_causal_through_loop(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path)
    submit = OPEN + 10
    tick = LoopTick(
        clock=clock(submit),
        health=health(clock(submit)),
        book=book(available=submit, ask="0.02", bid="0.01"),
        contract=contract(),
        gates=_gates(),
        marks=_marks(),
        order_id="entry-1",
    )
    decision = loop.evaluate(tick)
    loop.submit_candidate(tick, decision, order_id="entry-1")
    fill_at = submit + LATENCY_V1_NS + 3
    loop.on_book(
        "entry-1",
        LoopTick(
            clock=clock(fill_at),
            health=health(clock(fill_at)),
            book=book(available=fill_at, ask="0.02", bid="0.01", ask_size=1),
        ),
    )
    assert loop.runtime.orders.orders["entry-1"].filled_qty == 1
    assert loop.runtime.positions.open_quantity() == 1
    assert loop.runtime.ledger.reserved > 0
    loop.runtime.close()
    opened.close()

    timeout_dir = tmp_path / "timeout"
    timeout_dir.mkdir()
    opened, loop = _loop(timeout_dir)
    submit = OPEN + 10
    tick = LoopTick(
        clock=clock(submit),
        health=health(clock(submit)),
        book=book(available=submit, ask="0.02", bid="0.01"),
        contract=contract(),
        gates=_gates(),
        marks=_marks(),
        order_id="entry-1",
    )
    decision = loop.evaluate(tick)
    loop.submit_candidate(tick, decision, order_id="entry-1")
    timeout_at = submit + TIMEOUT_V1_NS
    loop.on_book(
        "entry-1",
        LoopTick(clock=clock(timeout_at), health=health(clock(timeout_at)), book=None),
    )
    timed = loop.runtime.orders.orders["entry-1"]
    assert timed.filled_qty == 0
    assert loop.runtime.ledger.reserved == 0
    loop.runtime.close()
    opened.close()


def test_session_end_records_unresolved_without_flattening(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path)
    submit = OPEN + 10
    tick = LoopTick(
        clock=clock(submit),
        health=health(clock(submit)),
        book=book(available=submit, ask="0.02", bid="0.01"),
        contract=contract(),
        gates=_gates(),
        marks=_marks(),
        order_id="entry-1",
    )
    decision = loop.evaluate(tick)
    loop.submit_candidate(tick, decision, order_id="entry-1")
    fill_at = submit + LATENCY_V1_NS + 3
    loop.on_book(
        "entry-1",
        LoopTick(
            clock=clock(fill_at),
            health=health(clock(fill_at)),
            book=book(available=fill_at, ask="0.02", bid="0.01"),
        ),
    )
    loop.session_end(
        LoopTick(
            clock=clock(fill_at + 1),
            health=health(clock(fill_at + 1)),
            book=None,
        ),
        instrument_id="AAPL-OPT",
    )
    assert loop.runtime.positions.positions["AAPL-OPT"].unresolved is True
    assert loop.runtime.positions.open_quantity() == 2
    loop.runtime.close()
    opened.close()


def test_exclusive_runtime_ownership_and_forecast_reversal_unavailable(tmp_path: Path) -> None:
    opened, loop = _loop(tmp_path)
    with pytest.raises(RuntimeError, match="already owns"):
        PaperRuntime(opened, fees=FEES, paper_submission_enabled=True)
    assert loop.runtime.forecast_exit_evidence == "missing_later_complete_batch"
    reversal = next(item for item in loop.health.matrix() if item.field_id == "forecast.reversal")
    assert reversal.available is False
    loop.runtime.close()
    opened.close()

