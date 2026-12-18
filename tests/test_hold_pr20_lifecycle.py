"""Phase 6 lifecycle HOLD: chronology, VWAP accounting, deadlines, and missing metrics."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from test_hold_pr20_blockers import _cycle
from test_hold_pr20_causal import _causal_books, _under
from test_hold_pr20_remaining import FEES, _book, eligible_fixture

from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.strategy.engine import LATENCY_V1_NS, run_research_cycle
from optionsbeta.strategy.types import ExitReason, FillStatus
from optionsbeta.strategy.walkforward import (
    FixtureMetricRow,
    insufficient_real_data_report,
    metric_row_from_cycle,
)

NS = 1_000_000_000


def _cheap_decision(fixture):
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    return _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.01",
        ask="0.02",
        request_ns=cutoff,
        receipt_ns=cutoff,
        available_ns=cutoff,
        source_ns=cutoff,
        quote_time_ns=cutoff,
        clock_domain_id=clock,
    )


def _at(fixture, *, bid, ask, available, bid_size=5, ask_size=5):
    clock = fixture["request"].clock_domain
    return _book(
        instrument_id=fixture["contract"].instrument_id,
        bid=bid,
        ask=ask,
        bid_size=bid_size,
        ask_size=ask_size,
        request_ns=available,
        receipt_ns=available,
        available_ns=available,
        source_ns=available,
        quote_time_ns=available,
        clock_domain_id=clock,
    )


def test_two_price_partial_entry_and_exit_use_vwap_consideration(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    decision = _cheap_decision(fixture)
    first = _at(fixture, bid="0.01", ask="0.01", available=cutoff + LATENCY_V1_NS + 3, ask_size=1, bid_size=1)
    second = _at(
        fixture,
        bid="0.01",
        ask="0.02",
        available=cutoff + LATENCY_V1_NS + 1_000_003,
        ask_size=1,
        bid_size=1,
    )
    hold = first.available_ns + 60 * NS
    exit_decision = _at(fixture, bid="0.03", ask="0.04", available=hold)
    first_exit = _at(
        fixture,
        bid="0.03",
        ask="0.04",
        available=hold + LATENCY_V1_NS + 3,
        bid_size=1,
        ask_size=1,
    )
    second_exit = _at(
        fixture,
        bid="0.04",
        ask="0.05",
        available=hold + LATENCY_V1_NS + 1_000_003,
        bid_size=1,
        ask_size=1,
    )
    publisher, cycle = _cycle(
        tmp_path,
        fixture,
        books,
        book=decision,
        underlying_book=_under(decision, cutoff=cutoff, clock=clock),
        entry_book=first,
        entry_underlying=_under(first, cutoff=cutoff, clock=clock),
        extra_entry_book=second,
        extra_entry_underlying=_under(second, cutoff=cutoff, clock=clock),
        exit_decision_book=exit_decision,
        exit_decision_underlying=_under(exit_decision, cutoff=cutoff, clock=clock),
        exit_book=first_exit,
        exit_underlying=_under(first_exit, cutoff=cutoff, clock=clock),
        extra_exit_book=second_exit,
        extra_exit_underlying=_under(second_exit, cutoff=cutoff, clock=clock),
        cash=Decimal("5"),
        settled_cash=Decimal("5"),
    )
    assert cycle.decision.quantity == 2
    assert cycle.fill is not None
    assert cycle.fill.filled_qty == 2
    assert cycle.fill.fill_price == Decimal("0.015")
    assert cycle.entry_consideration == Decimal("0.03")
    assert cycle.exit_fill is not None
    assert cycle.exit_fill.filled_qty == 2
    assert cycle.exit_fill.fill_price == Decimal("0.035")
    assert cycle.exit_consideration == Decimal("0.07")
    expected_net = (
        Decimal("0.07") * Decimal(100)
        - FEES.per_contract_close * 2
        - (Decimal("0.03") * Decimal(100) + FEES.per_contract_open * 2)
    )
    assert cycle.net_cost == expected_net
    assert cycle.unresolved is False
    assert cycle.forecast_exit_evidence == "missing_later_complete_batch"
    publisher.close()


def test_risk_limit_uses_acquired_quantity_before_horizon(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    decision = _at(fixture, bid="0.01", ask="0.01", available=cutoff)
    first = _at(fixture, bid="0.01", ask="0.01", available=cutoff + LATENCY_V1_NS + 3, ask_size=1, bid_size=1)
    risk = _at(fixture, bid="0.001", ask="0.02", available=cutoff + LATENCY_V1_NS + 500_003)
    exit_fill = _at(fixture, bid="0.001", ask="0.02", available=risk.available_ns + LATENCY_V1_NS + 3)
    publisher, cycle = _cycle(
        tmp_path,
        fixture,
        books,
        book=decision,
        underlying_book=_under(decision, cutoff=cutoff, clock=clock),
        entry_book=first,
        entry_underlying=_under(first, cutoff=cutoff, clock=clock),
        extra_entry_book=None,
        extra_entry_underlying=None,
        exit_decision_book=risk,
        exit_decision_underlying=_under(risk, cutoff=cutoff, clock=clock),
        exit_book=exit_fill,
        exit_underlying=_under(exit_fill, cutoff=cutoff, clock=clock),
    )
    assert cycle.decision.kind.value == "RESEARCH_PAPER_CANDIDATE"
    assert cycle.decision.quantity >= 2
    assert cycle.fill is not None
    assert cycle.fill.filled_qty == 1
    acquired_cost = Decimal("0.01") * Decimal(100) + FEES.per_contract_open
    acquired_proceeds = Decimal("0.001") * Decimal(100) - FEES.per_contract_close
    acquired_loss = acquired_cost - acquired_proceeds
    intended_loss = acquired_loss * Decimal(cycle.decision.quantity)
    assert acquired_loss < Decimal("5")
    assert intended_loss > acquired_loss
    if cycle.exit_intent is not None:
        assert cycle.exit_intent.quantity == 1
        assert cycle.exit_intent.submit_ns == risk.available_ns
    assert ExitReason.RISK_LIMIT not in cycle.exit_reasons
    publisher.close()


def test_later_complete_batch_is_evaluated_on_shared_exit_path(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    later = _at(fixture, bid="0.03", ask="0.04", available=cutoff + LATENCY_V1_NS + 500_003)
    later_fill = _at(fixture, bid="0.03", ask="0.04", available=later.available_ns + LATENCY_V1_NS + 3)
    publisher, cycle = _cycle(
        tmp_path,
        fixture,
        books,
        exit_decision_book=later,
        exit_decision_underlying=_under(later, cutoff=cutoff, clock=clock),
        exit_book=later_fill,
        exit_underlying=_under(later_fill, cutoff=cutoff, clock=clock),
        later_request=fixture["request"],
        later_forecasts=fixture["forecasts"],
        later_pricing_batch=fixture["batch"],
        later_health=fixture["health_fence"],
        later_registry=fixture["registry"],
    )
    assert cycle.fill is not None and cycle.fill.filled_qty > 0
    assert cycle.forecast_exit_evidence == "evaluated_later_complete_batch"
    publisher.close()


def test_closed_partial_entry_metrics_use_true_fill_accounting(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    decision = _cheap_decision(fixture)
    first = _at(fixture, bid="0.01", ask="0.02", available=cutoff + LATENCY_V1_NS + 3, ask_size=1, bid_size=1)
    hold = first.available_ns + 60 * NS
    exit_decision = _at(fixture, bid="0.03", ask="0.04", available=hold)
    exit_fill = _at(fixture, bid="0.03", ask="0.04", available=hold + LATENCY_V1_NS + 3, bid_size=1, ask_size=1)
    publisher, cycle = _cycle(
        tmp_path,
        fixture,
        books,
        book=decision,
        underlying_book=_under(decision, cutoff=cutoff, clock=clock),
        entry_book=first,
        entry_underlying=_under(first, cutoff=cutoff, clock=clock),
        exit_decision_book=exit_decision,
        exit_decision_underlying=_under(exit_decision, cutoff=cutoff, clock=clock),
        exit_book=exit_fill,
        exit_underlying=_under(exit_fill, cutoff=cutoff, clock=clock),
    )
    assert cycle.decision.quantity >= 2
    assert cycle.fill is not None
    assert cycle.fill.status is FillStatus.PARTIAL
    assert cycle.fill.filled_qty == 1
    assert cycle.fill.fill_price == Decimal("0.02")
    assert cycle.entry_consideration == Decimal("0.02")
    assert cycle.exit_fill is not None
    assert cycle.exit_fill.filled_qty == 1
    assert cycle.exit_consideration == Decimal("0.03")
    expected_net = (
        Decimal("0.03") * Decimal(100)
        - FEES.per_contract_close
        - (Decimal("0.02") * Decimal(100) + FEES.per_contract_open)
    )
    assert cycle.net_cost == expected_net
    row = metric_row_from_cycle("2026-12-16", cycle)
    assert row.filled is True
    assert row.strategy_pnl == expected_net
    assert row.baseline_pnl is None
    publisher.close()


def test_emergency_between_partial_fills_cancels_remaining_entry(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    decision = _cheap_decision(fixture)
    first = _at(fixture, bid="0.02", ask="0.02", available=cutoff + LATENCY_V1_NS + 3, ask_size=1, bid_size=5)
    halt = _at(fixture, bid="0.02", ask="0.03", available=cutoff + LATENCY_V1_NS + 500_003)
    later_fill = _at(fixture, bid="0.02", ask="0.02", available=cutoff + LATENCY_V1_NS + 1_000_003, ask_size=1)
    exit_fill = _at(fixture, bid="0.02", ask="0.03", available=halt.available_ns + LATENCY_V1_NS + 3)
    publisher, cycle = _cycle(
        tmp_path,
        fixture,
        books,
        book=decision,
        underlying_book=_under(decision, cutoff=cutoff, clock=clock),
        emergency=True,
        entry_book=first,
        entry_underlying=_under(first, cutoff=cutoff, clock=clock),
        extra_entry_book=halt,
        extra_entry_underlying=_under(halt, cutoff=cutoff, clock=clock),
        exit_decision_book=later_fill,
        exit_decision_underlying=_under(later_fill, cutoff=cutoff, clock=clock),
        exit_book=exit_fill,
        exit_underlying=_under(exit_fill, cutoff=cutoff, clock=clock),
    )
    assert cycle.fill is not None and cycle.fill.filled_qty == 1
    assert cycle.exit_intent is not None and cycle.exit_intent.quantity == 1
    assert ExitReason.EMERGENCY in cycle.exit_reasons
    assert cycle.exit_intent.submit_ns == halt.available_ns
    publisher.close()


def test_time_limit_deadline_does_not_wait_for_later_healthy_book(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    fill_ns = books["entry"].available_ns
    late = fill_ns + 60 * NS + 3 * NS
    late_decision = _at(fixture, bid="0.05", ask="0.06", available=late)
    late_fill = _at(fixture, bid="0.05", ask="0.06", available=late + LATENCY_V1_NS + 3)
    publisher, cycle = _cycle(
        tmp_path,
        fixture,
        books,
        exit_decision_book=late_decision,
        exit_decision_underlying=_under(late_decision, cutoff=cutoff, clock=clock),
        exit_book=late_fill,
        exit_underlying=_under(late_fill, cutoff=cutoff, clock=clock),
        cash=Decimal("5"),
        settled_cash=Decimal("5"),
    )
    assert cycle.fill is not None and cycle.fill.status is FillStatus.FILLED
    assert cycle.unresolved is True
    assert cycle.exit_fill is None
    assert cycle.net_cost is None
    publisher.close()


def test_partial_position_tracked_when_last_event_precedes_timeout(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    decision = _cheap_decision(fixture)
    partial = _at(fixture, bid="0.01", ask="0.02", available=cutoff + LATENCY_V1_NS + 3, ask_size=1, bid_size=1)
    publisher, cycle = _cycle(
        tmp_path,
        fixture,
        books,
        book=decision,
        underlying_book=_under(decision, cutoff=cutoff, clock=clock),
        entry_book=partial,
        entry_underlying=_under(partial, cutoff=cutoff, clock=clock),
        exit_decision_book=None,
        exit_decision_underlying=None,
        exit_book=None,
        exit_underlying=None,
    )
    assert cycle.decision.quantity >= 2
    assert cycle.fill is not None
    assert cycle.fill.filled_qty == 1
    assert cycle.fill.status is FillStatus.PARTIAL
    publisher.close()


def test_metrics_keep_unavailable_baseline_distinct_from_zero_and_count_closed_partials(
    tmp_path: Path,
) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    publisher, cycle = _cycle(tmp_path, fixture, books)
    row = metric_row_from_cycle("2026-12-16", cycle)
    assert cycle.baseline_no_change_net is None
    assert row.baseline_pnl is None
    assert row.filled is True
    assert row.strategy_pnl == cycle.net_cost
    report = insufficient_real_data_report(prospective_session_count=1, fixture_rows=(row,))
    assert report.baseline_cost_aware_pnl is None
    assert report.strategy_cost_aware_pnl == format(cycle.net_cost, "f")
    unresolved = FixtureMetricRow(
        session_date="2026-12-16",
        baseline_pnl=None,
        strategy_pnl=None,
        fees=Decimal("0"),
        filled=False,
    )
    mixed = insufficient_real_data_report(prospective_session_count=1, fixture_rows=(row, unresolved))
    assert mixed.strategy_cost_aware_pnl == format(cycle.net_cost, "f")
    publisher.close()


def test_drift_uses_completed_candle_close_not_underlying_mid(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    publisher, cycle = _cycle(tmp_path, fixture, books)
    assert cycle.drift_mark_error is None
    chronos = next(
        item
        for item in fixture["forecasts"]
        if item.model_name == "chronos-2"
        and item.horizon_seconds == cycle.decision.horizon_seconds
        and item.instrument_id == fixture["contract"].instrument_id
        and item.target_variable.value == "observed_mid_not_executable"
    )
    target = chronos.target_timestamp_ns
    clock = fixture["request"].clock_domain
    labeled = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.07",
        ask="0.09",
        request_ns=target,
        receipt_ns=target,
        available_ns=target,
        source_ns=target,
        quote_time_ns=target,
        clock_domain_id=clock,
    )
    publisher.close()
    labeled_dir = tmp_path / "mid-only"
    labeled_dir.mkdir()
    publisher, mid_cycle = _cycle(
        labeled_dir,
        fixture,
        books,
        extra_label_book=labeled,
        extra_label_underlying=_under(labeled, cutoff=target, clock=clock),
    )
    assert mid_cycle.drift_mark_error is None
    assert mid_cycle.current_iv_static_mark_error is not None
    assert mid_cycle.current_iv_mark_error is None
    publisher.close()

    candle_dir = tmp_path / "candle"
    candle_dir.mkdir()
    publisher, candle_cycle = _cycle(
        candle_dir,
        fixture,
        books,
        extra_label_book=labeled,
        extra_label_underlying=_under(labeled, cutoff=target, clock=clock),
        publish_label_candle=True,
    )
    drift = next(
        item
        for item in fixture["forecasts"]
        if item.model_name == "baseline-drift"
        and item.horizon_seconds == candle_cycle.decision.horizon_seconds
        and item.instrument_id == fixture["request"].symbol
        and item.target_variable.value == "underlying_close"
    )
    assert candle_cycle.drift_mark_error == Decimal("1.05") - Decimal(drift.predicted_point)
    under_mid = Decimal("100.05")
    assert candle_cycle.drift_mark_error != under_mid - Decimal(drift.predicted_point)
    publisher.close()
    _ = TrustedSyntheticProducer
    _ = run_research_cycle
