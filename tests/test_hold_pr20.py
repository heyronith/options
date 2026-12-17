"""HOLD regressions for Phase 6 production scoring, fills, replay, and walk-forward."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from forecast_support import synthetic_request
from pricing_support import american_contract, make_pricing_worker, observed_inputs, pricing_config

from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_worker import ForecastWorker
from optionsbeta.intelligence.forecast_tap import ForecastTap
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.entry import entry_intent
from optionsbeta.strategy.exit import exit_intent, independent_exit_reasons, last_eligible_exit_submit_ns
from optionsbeta.strategy.fills import LiquidityLedger, simulate_limit_fill
from optionsbeta.strategy.policy import evaluate_research_paper_v1, research_quantity
from optionsbeta.strategy.replay import ReplayArrival, ReplayFrame, ReplayInvalid, exact_replay
from optionsbeta.strategy.types import (
    ComparisonMarks,
    FillStatus,
    LimitIntent,
    ResearchBook,
    ResearchContract,
    ResearchGates,
    Side,
)
from optionsbeta.strategy.walkforward import insufficient_real_data_report

ROOT = Path(__file__).resolve().parents[1]
FEES = VerifiedFeeSchedule(
    version="synthetic-fee-v1",
    per_contract_open="0.01",
    per_contract_close="0.01",
    synthetic=True,
)


def _book(**overrides: object) -> ResearchBook:
    values = dict(
        instrument_id="AAPL-OPT",
        bid="0.03",
        ask="0.04",
        bid_size=5,
        ask_size=5,
        source_ns=1_000,
        quote_time_ns=1_000,
        request_ns=1_100,
        receipt_ns=1_180,
        available_ns=1_190,
        clock_domain_id="synth-domain",
        observation_kind="source_change",
        observational_fresh=True,
        observational_skew_ok=True,
    )
    values.update(overrides)
    return ResearchBook(**values)


def test_future_available_quote_cannot_fill() -> None:
    intent = LimitIntent(
        intent_id="e1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=1,
        limit_price="0.04",
        submit_ns=1_000,
        latency_ns=50,
        timeout_ns=5_000,
        decision_end_ns=9_000,
        clock_domain_id="synth-domain",
        valid_until_ns=4_000,
    )
    result = simulate_limit_fill(
        intent,
        _book(request_ns=1_060, receipt_ns=1_070, available_ns=1_300),
        LiquidityLedger(),
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert result.status is not FillStatus.FILLED
    assert result.fill_price is None


def test_clock_domain_mismatch_and_stale_age_cannot_fill() -> None:
    intent = LimitIntent(
        intent_id="e1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=1,
        limit_price="0.04",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=10_000_000_000,
        decision_end_ns=10_000_000_000,
        clock_domain_id="synth-domain",
        valid_until_ns=9_000_000_000,
    )
    mismatched = simulate_limit_fill(
        intent,
        _book(clock_domain_id="other-domain", request_ns=1_100, receipt_ns=1_120, available_ns=1_150),
        LiquidityLedger(),
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert mismatched.status is not FillStatus.FILLED
    stale = simulate_limit_fill(
        intent,
        _book(request_ns=1, receipt_ns=2, available_ns=3, observational_fresh=True),
        LiquidityLedger(),
        now_ns=3_000_000_000,
        session_or_contract_eligible=True,
    )
    assert stale.status is not FillStatus.FILLED


def test_liquidity_identity_is_side_specific_and_intent_is_idempotent() -> None:
    ledger = LiquidityLedger()
    buy = LimitIntent(
        intent_id="buy-1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=5,
        limit_price="0.04",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=5_000,
        decision_end_ns=9_000,
        clock_domain_id="synth-domain",
        valid_until_ns=4_000,
    )
    book = _book(request_ns=1_100, receipt_ns=1_120, available_ns=1_150)
    first = simulate_limit_fill(buy, book, ledger, now_ns=1_200, session_or_contract_eligible=True)
    assert first.status is FillStatus.FILLED
    again = simulate_limit_fill(buy, book, ledger, now_ns=1_200, session_or_contract_eligible=True)
    assert again.status is not FillStatus.FILLED
    sell = LimitIntent(
        intent_id="sell-1",
        side=Side.SELL,
        instrument_id="AAPL-OPT",
        quantity=5,
        limit_price="0.03",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=5_000,
        decision_end_ns=9_000,
        clock_domain_id="synth-domain",
        valid_until_ns=4_000,
    )
    sold = simulate_limit_fill(sell, book, ledger, now_ns=1_200, session_or_contract_eligible=True)
    assert sold.status is FillStatus.FILLED
    assert sold.fill_price == Decimal("0.03")


def test_fill_after_valid_until_or_terminal_state_denied() -> None:
    intent = LimitIntent(
        intent_id="e1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=1,
        limit_price="0.04",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=9_000,
        decision_end_ns=9_000,
        clock_domain_id="synth-domain",
        valid_until_ns=1_100,
    )
    result = simulate_limit_fill(
        intent,
        _book(request_ns=1_150, receipt_ns=1_155, available_ns=1_160),
        LiquidityLedger(),
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert result.status is not FillStatus.FILLED


def test_research_quantity_respects_remaining_daily_loss_budget() -> None:
    gates = ResearchGates(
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
        daily_loss="4.90",
        starting_equity="100.00",
    )
    qty, reserve = research_quantity(
        ask=Decimal("0.04"), multiplier=100, fees=FEES, gates=gates
    )
    assert qty == 0
    assert reserve > Decimal("0.10")


def test_fixture_fees_cannot_enter_real_research() -> None:
    from optionsbeta.strategy.score import score_bound_research

    with pytest.raises(ValueError, match="fixture fee"):
        score_bound_research(
            cutoff_ns=2_000,
            now_ns=2_000,
            now_mono_ns=2_000,
            request=None,
            forecasts=(),
            pricing_batches=(),
            contracts=(),
            books=(),
            fees=FEES,
            cash=Decimal("100"),
            settled_cash=Decimal("100"),
            daily_loss=Decimal("0"),
            open_positions=0,
            research_mode="real",
        )


def test_entry_intent_expires_at_valid_until() -> None:
    from optionsbeta.strategy.types import DecisionKind, ResearchDecision

    decision = ResearchDecision(
        kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
        instrument_id="AAPL-OPT",
        horizon_seconds=60,
        buy_limit="0.04",
        valid_until_ns=2_500,
        quantity=1,
        all_in_reserve="4.02",
        reasons=("frozen research candidate",),
    )
    with pytest.raises(ValueError, match="valid_until"):
        entry_intent(
            decision,
            intent_id="entry-1",
            submit_ns=2_600,
            latency_ns=10,
            timeout_ns=3_000,
            decision_end_ns=9_000,
        )


def test_exit_intent_rejects_stale_or_mismatched_book() -> None:
    with pytest.raises(ValueError):
        exit_intent(
            intent_id="x1",
            instrument_id="AAPL-OPT",
            quantity=1,
            book=_book(instrument_id="OTHER", observational_fresh=False),
            submit_ns=2_000,
            latency_ns=10,
            timeout_ns=3_000,
            decision_end_ns=9_000,
        )


def test_exit_headroom_is_applied_before_session_end() -> None:
    last = last_eligible_exit_submit_ns(
        session_or_contract_end_ns=10_000, latency_ns=100, timeout_ns_span=200
    )
    reasons = independent_exit_reasons(
        now_ns=9_800,
        entry_ns=1,
        horizon_seconds=900,
        session_decision_end_ns=10_000,
        risk_breached=False,
        emergency=False,
        latency_ns=100,
        timeout_ns_span=200,
    )
    assert last == 9_700
    assert reasons


def test_exact_replay_uses_recorded_arrival_refs_not_first_instrument() -> None:
    frames = (
        ReplayFrame(
            sequence=1,
            cutoff_ns=200,
            admitted=("AAPL-OPT",),
            missing=(),
            arrival_refs=(2,),
        ),
    )
    arrivals = (
        ReplayArrival(
            sequence=1,
            available_ns=50,
            instrument_id="AAPL-OPT",
            bid="0.01",
            ask="0.02",
            bid_size=1,
            ask_size=1,
            source_ns=40,
            quote_time_ns=40,
            request_ns=45,
            receipt_ns=48,
        ),
        ReplayArrival(
            sequence=2,
            available_ns=150,
            instrument_id="AAPL-OPT",
            bid="0.03",
            ask="0.04",
            bid_size=1,
            ask_size=1,
            source_ns=140,
            quote_time_ns=140,
            request_ns=145,
            receipt_ns=148,
        ),
    )
    bound = exact_replay(frames=frames, arrivals=arrivals)
    assert bound[0].books[0].ask == Decimal("0.04")
    future = (
        ReplayArrival(
            sequence=1,
            available_ns=250,
            instrument_id="AAPL-OPT",
            bid="0.03",
            ask="0.04",
            bid_size=1,
            ask_size=1,
            source_ns=240,
            quote_time_ns=240,
            request_ns=245,
            receipt_ns=248,
        ),
    )
    with pytest.raises(ReplayInvalid):
        exact_replay(
            frames=(
                ReplayFrame(
                    sequence=1,
                    cutoff_ns=200,
                    admitted=("AAPL-OPT",),
                    missing=(),
                    arrival_refs=(1,),
                ),
            ),
            arrivals=future,
        )


def test_unresolved_exit_is_durable(tmp_path: Path) -> None:
    from optionsbeta.strategy.journal import ResearchOutcomeJournal

    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    journal = ResearchOutcomeJournal(publisher)
    journal.record_unresolved(instrument_id="AAPL-OPT", reason="unresolved_exit")
    loaded = journal.load()
    assert loaded
    assert loaded[0]["reason"] == "unresolved_exit"
    publisher.close()


def test_one_session_is_insufficient_and_purge_uses_time_overlap() -> None:
    report = insufficient_real_data_report(prospective_session_count=1)
    assert report.insufficient_sample is True
    from optionsbeta.strategy.walkforward import purge_overlapping_sessions

    kept = purge_overlapping_sessions(
        train=(("2026-12-14", 1, 100), ("2026-12-15", 50, 200)),
        test_start_ns=90,
        hold_horizon_ns=40,
    )
    assert ("2026-12-15", 50, 200) not in kept


def test_cumulative_fixture_forecast_price_score_fill_replay(tmp_path: Path) -> None:
    from test_hold_pr20_remaining import eligible_fixture

    from optionsbeta.strategy.engine import LATENCY_V1_NS, run_research_cycle

    fixture = eligible_fixture()
    request = fixture["request"]
    contract = fixture["contract"]
    cutoff = request.cutoff_ns
    storage_fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data",
        fence=storage_fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    decision = _book(
        instrument_id=contract.instrument_id,
        request_ns=cutoff,
        receipt_ns=cutoff,
        available_ns=cutoff,
        source_ns=cutoff,
        quote_time_ns=cutoff,
        clock_domain_id=request.clock_domain,
    )
    entry = _book(
        instrument_id=contract.instrument_id,
        request_ns=cutoff + LATENCY_V1_NS + 1,
        receipt_ns=cutoff + LATENCY_V1_NS + 2,
        available_ns=cutoff + LATENCY_V1_NS + 3,
        source_ns=cutoff + LATENCY_V1_NS,
        quote_time_ns=cutoff + LATENCY_V1_NS,
        clock_domain_id=request.clock_domain,
    )
    hold = cutoff + LATENCY_V1_NS + 3 + 60_000_000_000
    exit_decision = _book(
        instrument_id=contract.instrument_id,
        bid="0.05",
        ask="0.06",
        request_ns=hold,
        receipt_ns=hold + 1,
        available_ns=hold + 2,
        source_ns=hold - 1,
        quote_time_ns=hold - 1,
        clock_domain_id=request.clock_domain,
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
        clock_domain_id=request.clock_domain,
    )

    def under(book):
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
            clock_domain_id=request.clock_domain,
        )

    cycle = run_research_cycle(
        publisher=publisher,
        request=request,
        forecasts=fixture["forecasts"],
        pricing_batch=fixture["batch"],
        contract=contract,
        book=decision,
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        now_ns=cutoff,
        now_mono_ns=request.mono_ns,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_book=under(decision),
        entry_book=entry,
        entry_underlying=under(entry),
        exit_decision_book=exit_decision,
        exit_decision_underlying=under(exit_decision),
        exit_book=exit_fill,
        exit_underlying=under(exit_fill),
    )
    assert cycle.decision.kind.value == "RESEARCH_PAPER_CANDIDATE"
    assert cycle.fill is not None and cycle.fill.status is FillStatus.FILLED
    assert cycle.exit_fill is not None and cycle.exit_fill.status is FillStatus.FILLED
    assert cycle.replayed is False
    assert cycle.replay_decision is None
    assert cycle.replay_net_cost is None
    publisher.close()
    recovered = LocalParquetPublisher(
        tmp_path / "data",
        fence=make_fence(tmp_path / "catalog.json"),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    replayed = run_research_cycle(publisher=recovered, replay_only=True)
    assert replayed.decision == cycle.decision
    assert replayed.fill == cycle.fill
    assert replayed.net_cost == cycle.net_cost
    recovered.close()
    _ = evaluate_research_paper_v1
