"""Frozen unpromoted research_paper_v1. Missing inputs abstain."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.risk.session_config import HARD_RISK_PCT
from optionsbeta.strategy.compare import both_clear_ask_plus_fees, disagreement_exceeds_spread
from optionsbeta.strategy.costs import (
    CostRejected,
    VerifiedFeeSchedule,
    all_in_entry_reserve,
    require_cost_version,
    require_reserve_capacity,
)
from optionsbeta.strategy.fills import CLOCK_LEAD_NS, FRESH_NS
from optionsbeta.strategy.score import research_tie_break_key
from optionsbeta.strategy.types import (
    ComparisonMarks,
    DecisionKind,
    ResearchBook,
    ResearchContract,
    ResearchDecision,
    ResearchGates,
)

POLICY_ID = "research_paper_v1"
FILL_MODEL = "conservative_limit_v1"
HORIZONS = (60, 180, 300, 600, 900)
MAX_HOLD_SECONDS = 900
VALID_UNTIL_MS = 2000
FRESHNESS_MS = 2000
SKEW_MS = 1000
STANDARD_MULTIPLIER = 100


def _abstain(*reasons: str) -> ResearchDecision:
    return ResearchDecision(kind=DecisionKind.ABSTAIN, reasons=reasons)


def observational_fresh_at_cutoff(book: ResearchBook, *, cutoff_ns: int, validation_ns: int | None = None) -> bool:
    # Post-compute validation uses a separate clock. The forecast cutoff stays unchanged.
    if validation_ns is not None:
        cutoff_ns = validation_ns
    if book.available_ns > cutoff_ns:
        return False
    if book.source_ns > cutoff_ns + CLOCK_LEAD_NS:
        return False
    if book.request_ns is not None:
        age = cutoff_ns - book.request_ns
    else:
        age = cutoff_ns - book.receipt_ns
    return 0 <= age <= FRESH_NS


def _gate_reasons(
    *,
    cutoff_ns: int,
    contract: ResearchContract,
    book: ResearchBook,
    gates: ResearchGates,
    marks: ComparisonMarks,
    horizon_seconds: int,
    fees: VerifiedFeeSchedule,
    validation_ns: int | None = None,
) -> list[str]:
    reasons: list[str] = []
    if not gates.forecast_batch_complete or not gates.forecast_unexpired:
        reasons.append("complete unexpired forecast batch required")
    if not gates.pricing_consumable or gates.diagnostic_pricing:
        reasons.append("consumable CRR pricing batch required")
    if not gates.dividend_eligible:
        reasons.append("V1 dividend eligibility failed")
    if not contract.dated_aapl_monthly or not contract.terms_valid:
        reasons.append("dated AAPL monthly contract/session/terms invalid")
    if contract.underlying != "AAPL":
        reasons.append("reviewed scope is dated AAPL monthly")
    if contract.right not in {"CALL", "PUT"}:
        reasons.append("standard long call/put right required")
    if contract.multiplier != STANDARD_MULTIPLIER:
        reasons.append("standard 100 multiplier required")
    availability_clock = cutoff_ns if validation_ns is None else validation_ns
    if book.available_ns > availability_clock:
        reasons.append("book availability is after the decision cutoff" if validation_ns is None else "book availability is after the validation clock")
    if not observational_fresh_at_cutoff(book, cutoff_ns=cutoff_ns, validation_ns=validation_ns):
        reasons.append("observational freshness exceeds 2 s")
    if book.ask < book.bid or book.bid_size <= 0 or book.ask_size <= 0:
        reasons.append("two-sided contemporaneous book and sizes required")
    if not gates.observed_iv_present:
        reasons.append("observed IV required")
    if gates.risk_free_rate is None or not gates.rate_assumption_version:
        reasons.append("versioned risk_free_rate required")
    try:
        require_cost_version(gates.cost_assumption_version)
    except CostRejected:
        reasons.append("verified fee schedule and cost-assumption version required")
    if gates.cost_assumption_version != fees.version:
        reasons.append("fee version must match the frozen cost-assumption version")
    if gates.settled_cash <= 0:
        reasons.append("known simulated settled cash required")
    if gates.open_positions >= 1:
        reasons.append("one open position maximum")
    daily_cap = (gates.starting_equity * HARD_RISK_PCT) / Decimal("100")
    if gates.daily_loss >= daily_cap:
        reasons.append("daily-loss cap reached")
    if horizon_seconds not in HORIZONS:
        reasons.append("horizon is not in the frozen set")
    if marks.instrument_id != contract.instrument_id or book.instrument_id != contract.instrument_id:
        reasons.append("identity mismatch")
    return reasons


def remaining_daily_budget(gates: ResearchGates) -> Decimal:
    daily_cap = (gates.starting_equity * HARD_RISK_PCT) / Decimal("100")
    remaining = daily_cap - gates.daily_loss
    return remaining if remaining > 0 else Decimal("0")


def research_quantity(
    *,
    ask: Decimal,
    multiplier: int,
    fees: VerifiedFeeSchedule,
    gates: ResearchGates,
) -> tuple[int, Decimal]:
    trade_cap = (gates.starting_equity * HARD_RISK_PCT) / Decimal("100")
    budget = min(gates.settled_cash, trade_cap, remaining_daily_budget(gates))
    unit = all_in_entry_reserve(ask=ask, quantity=1, multiplier=multiplier, fees=fees)
    if unit <= 0 or unit > budget:
        return 0, unit
    qty = int(budget // unit)
    if qty < 1:
        return 0, unit
    reserve = all_in_entry_reserve(ask=ask, quantity=qty, multiplier=multiplier, fees=fees)
    require_reserve_capacity(
        reserve=reserve,
        settled_cash=gates.settled_cash,
        equity=gates.starting_equity,
    )
    if reserve > remaining_daily_budget(gates):
        return 0, reserve
    return qty, reserve


def evaluate_research_paper_v1(
    *,
    cutoff_ns: int,
    contract: ResearchContract,
    book: ResearchBook,
    gates: ResearchGates,
    marks_by_horizon: tuple[ComparisonMarks, ...],
    fees: VerifiedFeeSchedule | None,
    validation_ns: int | None = None,
    valid_until_ns: int | None = None,
) -> ResearchDecision:
    """Evaluate the frozen rule. An empty candidate set is valid.

    ``validation_ns`` is the post-compute validation clock. It checks the fresh
    executable book without moving ``cutoff_ns``, which remains the forecast origin.
    ``valid_until_ns`` optionally binds validity to the fresh quote and forecast expiry.
    """
    eligible: list[tuple[tuple[int, object, str], ResearchDecision]] = []
    rejection_log: list[str] = []
    if fees is None:
        return _abstain("verified fee schedule required")
    for marks in marks_by_horizon:
        horizon = marks.horizon_seconds
        reasons = _gate_reasons(
            cutoff_ns=cutoff_ns,
            contract=contract,
            book=book,
            gates=gates,
            marks=marks,
            horizon_seconds=horizon,
            fees=fees,
            validation_ns=validation_ns,
        )
        target_end = cutoff_ns + horizon * 1_000_000_000
        if marks.target_timestamp_ns is not None and marks.target_timestamp_ns != target_end:
            # Elapsed cutoff-to-target may differ from nominal horizon; reject only if
            # the recorded target is not after the cutoff.
            if marks.target_timestamp_ns <= cutoff_ns:
                reasons.append("target timestamp is not after the decision cutoff")
        if validation_ns is not None and marks.target_timestamp_ns is not None and marks.target_timestamp_ns <= validation_ns:
            reasons.append("original forecast target has been reached at the validation clock")
        session_end = min(contract.decision_end_ns, contract.session_decision_end_ns)
        if target_end > session_end or horizon > MAX_HOLD_SECONDS:
            reasons.append("horizon extends past session close or max hold")
        if reasons:
            rejection_log.extend(f"{marks.instrument_id}:{horizon}:{item}" for item in reasons)
            continue
        if disagreement_exceeds_spread(marks, book):
            rejection_log.append(f"{marks.instrument_id}:{horizon}:disagreement exceeds contemporaneous spread")
            continue
        try:
            qty, reserve = research_quantity(
                ask=book.ask, multiplier=contract.multiplier, fees=fees, gates=gates
            )
            fee_per_share = fees.round_trip_fee_per_share(
                quantity=max(qty, 1), multiplier=contract.multiplier
            )
        except CostRejected as exc:
            rejection_log.append(f"{marks.instrument_id}:{horizon}:{exc}")
            continue
        if qty < 1:
            rejection_log.append(f"{marks.instrument_id}:{horizon}:all-in reserve cannot fund one contract")
            continue
        if not both_clear_ask_plus_fees(marks, ask=book.ask, fee_per_share=fee_per_share):
            rejection_log.append(
                f"{marks.instrument_id}:{horizon}:both Chronos and CRR marks must clear ask plus verified fees"
            )
            continue
        valid_until = min(cutoff_ns + VALID_UNTIL_MS * 1_000_000, session_end)
        if valid_until_ns is not None:
            valid_until = min(valid_until_ns, session_end)
        if validation_ns is not None and validation_ns >= valid_until:
            rejection_log.append(f"{marks.instrument_id}:{horizon}:decision validity expired at the validation clock")
            continue
        decision = ResearchDecision(
            kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
            instrument_id=contract.instrument_id,
            horizon_seconds=horizon,
            buy_limit=book.ask,
            valid_until_ns=valid_until,
            quantity=qty,
            all_in_reserve=reserve,
            reasons=("frozen research candidate",),
            candidate_log=tuple(rejection_log),
            clock_domain_id=book.clock_domain_id,
        )
        eligible.append((research_tie_break_key(marks, book), decision))
    if not eligible:
        return ResearchDecision(
            kind=DecisionKind.NO_TRADE if rejection_log else DecisionKind.ABSTAIN,
            reasons=tuple(dict.fromkeys(rejection_log)) or ("no eligible candidate",),
            candidate_log=tuple(rejection_log),
            clock_domain_id=book.clock_domain_id,
        )
    eligible.sort(key=lambda item: item[0])
    return eligible[0][1]
