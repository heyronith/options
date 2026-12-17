"""Causal HOLD regressions for remaining PR #20 event-driven replay."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from test_hold_pr20_remaining import FEES, _book, eligible_fixture

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.strategy.engine import LATENCY_V1_NS, run_research_cycle
from optionsbeta.strategy.journal import ResearchOutcomeJournal
from optionsbeta.strategy.types import FillStatus
from optionsbeta.strategy.walkforward import insufficient_real_data_report, metric_row_from_cycle

NS = 1_000_000_000


def _under(book, *, cutoff: int, clock: str):
    return _book(
        instrument_id="AAPL",
        bid="100.00",
        ask="100.10",
        bid_size=5,
        ask_size=5,
        request_ns=book.request_ns,
        receipt_ns=book.receipt_ns,
        available_ns=book.available_ns,
        source_ns=book.source_ns,
        quote_time_ns=book.quote_time_ns,
        clock_domain_id=clock,
    )


def _publisher(tmp_path: Path) -> LocalParquetPublisher:
    return LocalParquetPublisher(
        tmp_path / "data",
        fence=make_fence(tmp_path / "catalog.json"),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )


def _causal_books(fixture):
    request = fixture["request"]
    contract = fixture["contract"]
    cutoff = request.cutoff_ns
    clock = request.clock_domain
    decision = _book(
        instrument_id=contract.instrument_id,
        request_ns=cutoff,
        receipt_ns=cutoff,
        available_ns=cutoff,
        source_ns=cutoff,
        quote_time_ns=cutoff,
        clock_domain_id=clock,
    )
    entry = _book(
        instrument_id=contract.instrument_id,
        bid="0.03",
        ask="0.04",
        request_ns=cutoff + LATENCY_V1_NS + 1,
        receipt_ns=cutoff + LATENCY_V1_NS + 2,
        available_ns=cutoff + LATENCY_V1_NS + 3,
        source_ns=cutoff + LATENCY_V1_NS,
        quote_time_ns=cutoff + LATENCY_V1_NS,
        clock_domain_id=clock,
    )
    hold = cutoff + LATENCY_V1_NS + 3 + 60 * NS
    exit_decision = _book(
        instrument_id=contract.instrument_id,
        bid="0.05",
        ask="0.06",
        request_ns=hold,
        receipt_ns=hold + 1,
        available_ns=hold + 2,
        source_ns=hold - 1,
        quote_time_ns=hold - 1,
        clock_domain_id=clock,
    )
    exit_fill = _book(
        instrument_id=contract.instrument_id,
        bid="0.05",
        ask="0.06",
        request_ns=hold + LATENCY_V1_NS + 3,
        receipt_ns=hold + LATENCY_V1_NS + 4,
        available_ns=hold + LATENCY_V1_NS + 5,
        source_ns=hold + LATENCY_V1_NS,
        quote_time_ns=hold + LATENCY_V1_NS,
        clock_domain_id=clock,
    )
    return {
        "decision": decision,
        "decision_under": _under(decision, cutoff=cutoff, clock=clock),
        "entry": entry,
        "entry_under": _under(entry, cutoff=cutoff, clock=clock),
        "exit_decision": exit_decision,
        "exit_decision_under": _under(exit_decision, cutoff=cutoff, clock=clock),
        "exit_fill": exit_fill,
        "exit_fill_under": _under(exit_fill, cutoff=cutoff, clock=clock),
    }


def test_cycle_requires_actual_underlying_and_does_not_clone_option_book(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    publisher = _publisher(tmp_path)
    cycle = run_research_cycle(
        publisher=publisher,
        request=fixture["request"],
        forecasts=fixture["forecasts"],
        pricing_batch=fixture["batch"],
        contract=fixture["contract"],
        book=books["decision"],
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        now_ns=fixture["request"].cutoff_ns,
        now_mono_ns=fixture["request"].mono_ns,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_book=None,
        entry_book=books["entry"],
        entry_underlying=books["entry_under"],
        exit_decision_book=books["exit_decision"],
        exit_decision_underlying=books["exit_decision_under"],
        exit_book=books["exit_fill"],
        exit_underlying=books["exit_fill_under"],
    )
    assert cycle.decision.kind.value != "RESEARCH_PAPER_CANDIDATE"
    publisher.close()


def test_independent_restart_reconstructs_from_durable_inputs(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    publisher = _publisher(tmp_path)
    cycle = run_research_cycle(
        publisher=publisher,
        request=fixture["request"],
        forecasts=fixture["forecasts"],
        pricing_batch=fixture["batch"],
        contract=fixture["contract"],
        book=books["decision"],
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        now_ns=fixture["request"].cutoff_ns,
        now_mono_ns=fixture["request"].mono_ns,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_book=books["decision_under"],
        entry_book=books["entry"],
        entry_underlying=books["entry_under"],
        exit_decision_book=books["exit_decision"],
        exit_decision_underlying=books["exit_decision_under"],
        exit_book=books["exit_fill"],
        exit_underlying=books["exit_fill_under"],
    )
    assert cycle.decision.kind.value == "RESEARCH_PAPER_CANDIDATE"
    assert cycle.fill is not None and cycle.fill.status is FillStatus.FILLED
    assert cycle.exit_fill is not None and cycle.exit_fill.status is FillStatus.FILLED
    assert cycle.exit_reasons
    assert cycle.entry_intent is not None
    assert cycle.entry_intent.latency_ns == LATENCY_V1_NS
    assert cycle.exit_intent is not None
    assert cycle.exit_intent.submit_ns < books["exit_fill"].request_ns
    assert cycle.exit_intent.limit_price == books["exit_decision"].bid
    journal_before = ResearchOutcomeJournal(publisher).load()
    publisher.close()
    recovered = LocalParquetPublisher(
        tmp_path / "data",
        fence=make_fence(tmp_path / "catalog.json"),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    replayed = run_research_cycle(publisher=recovered, replay_only=True)
    assert replayed.decision == cycle.decision
    assert replayed.fill == cycle.fill
    assert replayed.exit_fill == cycle.exit_fill
    assert replayed.net_cost == cycle.net_cost
    assert replayed.exit_reasons == cycle.exit_reasons
    assert replayed.entry_intent == cycle.entry_intent
    assert replayed.exit_intent == cycle.exit_intent
    assert ResearchOutcomeJournal(recovered).load() == journal_before
    row = metric_row_from_cycle("2026-12-16", cycle)
    assert row.filled is True
    assert row.strategy_pnl == cycle.net_cost
    assert cycle.replayed is False
    assert cycle.replay_fill is None
    assert cycle.baseline_no_change_net is None
    assert cycle.baseline_drift_net is None
    assert cycle.forecast_error is None
    assert replayed.replayed is True
    assert replayed.decision == cycle.decision
    report = insufficient_real_data_report(prospective_session_count=1, fixture_rows=(row,))
    assert report.insufficient_sample is True
    assert report.promotion is False
    recovered.close()


def test_no_post_intent_book_does_not_fill(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    publisher = _publisher(tmp_path)
    cycle = run_research_cycle(
        publisher=publisher,
        request=fixture["request"],
        forecasts=fixture["forecasts"],
        pricing_batch=fixture["batch"],
        contract=fixture["contract"],
        book=books["decision"],
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        now_ns=fixture["request"].cutoff_ns,
        now_mono_ns=fixture["request"].mono_ns,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_book=books["decision_under"],
        entry_book=None,
        exit_book=None,
    )
    assert cycle.fill is None or cycle.fill.status is not FillStatus.FILLED
    publisher.close()


def test_score_rejects_expired_batch_and_stale_final_clock() -> None:
    from optionsbeta.strategy.score import score_bound_research
    from optionsbeta.strategy.engine import _research_contract

    fixture = eligible_fixture()
    books = _causal_books(fixture)
    request = fixture["request"]
    expired = score_bound_research(
        cutoff_ns=request.cutoff_ns,
        now_ns=fixture["batch"].earliest_forecast_valid_until_ns,
        now_mono_ns=fixture["batch"].earliest_forecast_valid_until_mono_ns,
        request=request,
        forecasts=fixture["forecasts"],
        pricing_batches=(fixture["batch"],),
        contracts=(_research_contract(fixture["contract"], cutoff_ns=request.cutoff_ns),),
        books=(books["decision"],),
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        open_positions=0,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_books=(books["decision_under"],),
    )
    assert expired.kind.value != "RESEARCH_PAPER_CANDIDATE"
    mixed = score_bound_research(
        cutoff_ns=request.cutoff_ns,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        request=request,
        forecasts=fixture["forecasts"],
        pricing_batches=(fixture["batch"], fixture["batch"]),
        contracts=(_research_contract(fixture["contract"], cutoff_ns=request.cutoff_ns),),
        books=(books["decision"],),
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        open_positions=0,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_books=(books["decision_under"],),
    )
    assert mixed.kind.value != "RESEARCH_PAPER_CANDIDATE"
