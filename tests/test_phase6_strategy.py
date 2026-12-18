"""Phase 6 engineering fixtures for research_paper_v1 and conservative_limit_v1."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.root_lock import OwnershipError
from optionsbeta.strategy.compare import disagreement
from optionsbeta.strategy.costs import VerifiedFeeSchedule, all_in_entry_reserve
from optionsbeta.strategy.entry import entry_intent
from optionsbeta.strategy.exit import (
    independent_exit_reasons,
    last_eligible_exit_submit_ns,
    unresolved_if_unfilled,
)
from optionsbeta.strategy.fills import LiquidityLedger, simulate_limit_fill
from optionsbeta.strategy.ownership import require_writer_ownership
from optionsbeta.strategy.policy import evaluate_research_paper_v1
from optionsbeta.strategy.replay import ReplayArrival, ReplayFrame, ReplayInvalid, exact_replay
from optionsbeta.strategy.types import (
    ComparisonMarks,
    DecisionKind,
    ExitReason,
    FillStatus,
    LimitIntent,
    ResearchBook,
    ResearchContract,
    ResearchGates,
    Side,
)
from optionsbeta.strategy.walkforward import (
    chronological_splits,
    insufficient_real_data_report,
    purge_overlapping,
)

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
        receipt_ns=1_120,
        available_ns=1_130,
        clock_domain_id="synth-domain",
        observation_kind="source_change",
        observational_fresh=True,
        observational_skew_ok=True,
    )
    values.update(overrides)
    return ResearchBook(**values)


def _contract() -> ResearchContract:
    return ResearchContract(
        instrument_id="AAPL-OPT",
        underlying="AAPL",
        right="CALL",
        multiplier=100,
        decision_end_ns=2_000 + 1_000 * 1_000_000_000,
        session_decision_end_ns=2_000 + 1_000 * 1_000_000_000,
        dated_aapl_monthly=True,
        terms_valid=True,
    )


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


def _marks(horizon: int = 60, direct: str = "0.05", structural: str = "0.05") -> ComparisonMarks:
    return ComparisonMarks(
        instrument_id="AAPL-OPT",
        horizon_seconds=horizon,
        direct_chronos_observed_mid=direct,
        structural_crr_median_mark=structural,
    )


def test_candidate_requires_both_marks_and_keeps_ranking_unset() -> None:
    decision = evaluate_research_paper_v1(
        cutoff_ns=2_000,
        contract=_contract(),
        book=_book(),
        gates=_gates(),
        marks_by_horizon=(_marks(),),
        fees=FEES,
    )
    assert decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE
    assert decision.buy_limit == Decimal("0.04")
    assert decision.ranking_score is None
    assert decision.probability_of_profit is None
    reserve = all_in_entry_reserve(ask=Decimal("0.04"), quantity=decision.quantity, multiplier=100, fees=FEES)
    assert decision.all_in_reserve == reserve
    assert reserve <= Decimal("50.00")


def test_missing_rate_or_fees_or_iv_abstains() -> None:
    assert (
        evaluate_research_paper_v1(
            cutoff_ns=2_000,
            contract=_contract(),
            book=_book(),
            gates=_gates(risk_free_rate=None, rate_assumption_version=None),
            marks_by_horizon=(_marks(),),
            fees=FEES,
        ).kind
        is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    )
    assert (
        evaluate_research_paper_v1(
            cutoff_ns=2_000,
            contract=_contract(),
            book=_book(),
            gates=_gates(),
            marks_by_horizon=(_marks(),),
            fees=None,
        ).kind
        is DecisionKind.ABSTAIN
    )
    assert (
        evaluate_research_paper_v1(
            cutoff_ns=2_000,
            contract=_contract(),
            book=_book(),
            gates=_gates(observed_iv_present=False),
            marks_by_horizon=(_marks(),),
            fees=FEES,
        ).kind
        is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    )


def test_disagreement_and_single_path_clear_do_not_candidate() -> None:
    wide = evaluate_research_paper_v1(
        cutoff_ns=2_000,
        contract=_contract(),
        book=_book(),
        gates=_gates(),
        marks_by_horizon=(_marks(direct="0.08", structural="0.05"),),
        fees=FEES,
    )
    assert wide.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    one_path = evaluate_research_paper_v1(
        cutoff_ns=2_000,
        contract=_contract(),
        book=_book(),
        gates=_gates(),
        marks_by_horizon=(_marks(direct="0.05", structural="0.03"),),
        fees=FEES,
    )
    assert one_path.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    assert disagreement(_marks()) == Decimal("0")


def test_tie_break_shortest_horizon_then_instrument() -> None:
    later = _marks(horizon=180)
    earlier = _marks(horizon=60)
    decision = evaluate_research_paper_v1(
        cutoff_ns=2_000,
        contract=_contract(),
        book=_book(),
        gates=_gates(),
        marks_by_horizon=(later, earlier),
        fees=FEES,
    )
    assert decision.horizon_seconds == 60


def test_null_rate_default_config_abstains() -> None:
    decision = evaluate_research_paper_v1(
        cutoff_ns=2_000,
        contract=_contract(),
        book=_book(),
        gates=_gates(risk_free_rate=None),
        marks_by_horizon=(_marks(),),
        fees=FEES,
    )
    assert decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE


def test_pre_arrival_quote_cannot_fill_and_post_arrival_limit_fill() -> None:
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
    )
    ledger = LiquidityLedger()
    pre = simulate_limit_fill(
        intent,
        _book(request_ns=1_020, receipt_ns=1_030, available_ns=1_040),
        ledger,
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert pre.status is FillStatus.UNFILLED
    post = simulate_limit_fill(
        intent,
        _book(request_ns=1_060, receipt_ns=1_070, available_ns=1_080),
        ledger,
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert post.status is FillStatus.FILLED
    assert post.fill_price == Decimal("0.04")


def test_reobservation_does_not_replenish_consumed_size() -> None:
    intent = LimitIntent(
        intent_id="e1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=5,
        limit_price="0.04",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=5_000,
        decision_end_ns=9_000,
    )
    ledger = LiquidityLedger()
    first = simulate_limit_fill(
        intent,
        _book(ask_size=5, request_ns=1_100, available_ns=1_120),
        ledger,
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert first.status is FillStatus.FILLED
    again = simulate_limit_fill(
        intent,
        _book(ask_size=5, request_ns=1_150, observation_kind="reobservation"),
        ledger,
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert again.status is FillStatus.UNFILLED
    assert again.reason in {"displayed size already consumed", "intent is terminal"}


def test_timeout_cancel_and_lost_eligibility_are_not_fills() -> None:
    intent = LimitIntent(
        intent_id="e1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=1,
        limit_price="0.04",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=1_500,
        decision_end_ns=9_000,
    )
    ledger = LiquidityLedger()
    timed = simulate_limit_fill(
        intent, _book(), ledger, now_ns=1_500, session_or_contract_eligible=True
    )
    assert timed.status is FillStatus.TIMEOUT
    cancelled = simulate_limit_fill(
        intent.model_copy(update={"intent_id": "e2", "cancelled": True, "timeout_ns": 9_000}),
        _book(),
        ledger,
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert cancelled.status is FillStatus.CANCELLED
    lost = simulate_limit_fill(
        intent.model_copy(update={"intent_id": "e3", "timeout_ns": 9_000}),
        _book(),
        ledger,
        now_ns=1_200,
        session_or_contract_eligible=False,
    )
    assert lost.status is FillStatus.REJECTED


def test_partial_fill_consumes_displayed_size() -> None:
    intent = LimitIntent(
        intent_id="e1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=8,
        limit_price="0.04",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=5_000,
        decision_end_ns=9_000,
    )
    result = simulate_limit_fill(
        intent,
        _book(ask_size=5, request_ns=1_100, available_ns=1_120),
        LiquidityLedger(),
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert result.status is FillStatus.PARTIAL
    assert result.filled_qty == 5
    assert result.remaining_qty == 3


def test_limit_not_marketable_and_mid_is_never_used() -> None:
    intent = LimitIntent(
        intent_id="e1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=1,
        limit_price="0.03",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=5_000,
        decision_end_ns=9_000,
    )
    result = simulate_limit_fill(
        intent, _book(), LiquidityLedger(), now_ns=1_200, session_or_contract_eligible=True
    )
    assert result.status is FillStatus.UNFILLED
    assert result.fill_price is None


def test_exit_headroom_and_absolute_deadlines_without_forecast() -> None:
    last = last_eligible_exit_submit_ns(
        session_or_contract_end_ns=10_000, latency_ns=100, timeout_ns_span=200
    )
    assert last == 9_700
    reasons = independent_exit_reasons(
        now_ns=2_000_000_000,
        entry_ns=1,
        horizon_seconds=1,
        session_decision_end_ns=9_000_000_000,
        risk_breached=True,
        emergency=False,
    )
    assert ExitReason.TIME_LIMIT in reasons
    assert ExitReason.RISK_LIMIT in reasons
    unresolved = unresolved_if_unfilled(
        instrument_id="AAPL-OPT", filled=False, now_ns=10, session_end_ns=10
    )
    assert unresolved is not None
    assert unresolved.persisted is False
    assert unresolved.halt_new_entries is True


def test_exact_replay_rejects_missing_sequence_and_lookahead() -> None:
    frames = (
        ReplayFrame(
            sequence=1, cutoff_ns=100, admitted=("AAPL-OPT",), missing=(), arrival_refs=(1,)
        ),
        ReplayFrame(
            sequence=3, cutoff_ns=200, admitted=("AAPL-OPT",), missing=(), arrival_refs=(2,)
        ),
    )
    arrivals = (
        ReplayArrival(
            sequence=1,
            available_ns=90,
            instrument_id="AAPL-OPT",
            bid="0.01",
            ask="0.02",
            bid_size=1,
            ask_size=1,
            source_ns=80,
            quote_time_ns=80,
            request_ns=85,
            receipt_ns=88,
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
    with pytest.raises(ReplayInvalid, match="missing sequence"):
        exact_replay(frames=frames, arrivals=arrivals)
    ok_frames = (
        ReplayFrame(
            sequence=1, cutoff_ns=100, admitted=("AAPL-OPT",), missing=(), arrival_refs=(1,)
        ),
        ReplayFrame(
            sequence=2, cutoff_ns=200, admitted=("AAPL-OPT",), missing=(), arrival_refs=(2,)
        ),
    )
    late = (
        ReplayArrival(
            sequence=1,
            available_ns=150,
            instrument_id="AAPL-OPT",
            bid="0.01",
            ask="0.02",
            bid_size=1,
            ask_size=1,
            source_ns=140,
            quote_time_ns=140,
            request_ns=145,
            receipt_ns=148,
        ),
        ReplayArrival(
            sequence=2,
            available_ns=160,
            instrument_id="AAPL-OPT",
            bid="0.03",
            ask="0.04",
            bid_size=1,
            ask_size=1,
            source_ns=150,
            quote_time_ns=150,
            request_ns=155,
            receipt_ns=158,
        ),
    )
    with pytest.raises(ReplayInvalid, match="lookahead"):
        exact_replay(frames=ok_frames, arrivals=late)
    good = (
        ReplayArrival(
            sequence=1,
            available_ns=90,
            instrument_id="AAPL-OPT",
            bid="0.01",
            ask="0.02",
            bid_size=1,
            ask_size=1,
            source_ns=80,
            quote_time_ns=80,
            request_ns=85,
            receipt_ns=88,
        ),
        ReplayArrival(
            sequence=2,
            available_ns=160,
            instrument_id="AAPL-OPT",
            bid="0.03",
            ask="0.04",
            bid_size=1,
            ask_size=1,
            source_ns=150,
            quote_time_ns=150,
            request_ns=155,
            receipt_ns=158,
        ),
    )
    bound = exact_replay(frames=ok_frames, arrivals=good)
    assert tuple(item.sequence for item in bound) == (1, 2)
    assert bound[0].books[0].ask == Decimal("0.02")


def test_walkforward_insufficient_sample_and_no_promotion() -> None:
    train, holdout = chronological_splits(("2026-12-16", "2026-12-15"), holdout_sessions=1)
    assert train == ("2026-12-15",)
    assert holdout == ("2026-12-16",)
    from optionsbeta.strategy.walkforward import purge_overlapping_sessions

    assert purge_overlapping(("a", "b", "c"), ("d",), purge=1) == ("a", "b")
    assert purge_overlapping_sessions(
        (("2026-12-14", 1, 50),), test_start_ns=90, hold_horizon_ns=40
    ) == (("2026-12-14", 1, 50),)
    report = insufficient_real_data_report(prospective_session_count=0)
    assert report.insufficient_sample is True
    assert report.promotion is False
    assert report.holdout_fixed_before_scoring is True


def test_strategy_consumes_exclusive_ownership(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    require_writer_ownership(publisher)
    with pytest.raises(OwnershipError):
        LocalParquetPublisher(
            tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
        )
    publisher.close()
    with pytest.raises(OwnershipError):
        require_writer_ownership(publisher)


def test_entry_intent_uses_candidate_ask_limit() -> None:
    decision = evaluate_research_paper_v1(
        cutoff_ns=2_000,
        contract=_contract(),
        book=_book(),
        gates=_gates(),
        marks_by_horizon=(_marks(),),
        fees=FEES,
    )
    intent = entry_intent(
        decision,
        intent_id="entry-1",
        submit_ns=2_000,
        latency_ns=10,
        timeout_ns=3_000,
        decision_end_ns=9_000,
    )
    assert intent.limit_price == Decimal("0.04")
    assert intent.side is Side.BUY
    assert intent.arrival_ns == 2_010
