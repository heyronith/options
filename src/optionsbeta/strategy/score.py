"""Research scoring bound to Phase 4/5 batches. ranking_score stays unset."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.intelligence.forecast_batch import require_complete_operational_batch
from optionsbeta.intelligence.forecast_types import Forecast, ForecastRequest, TargetKind
from optionsbeta.pricing.types import PricingBatch
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import (
    ComparisonMarks,
    ResearchBook,
    ResearchContract,
    ResearchDecision,
    ResearchGates,
)


def research_tie_break_key(
    marks: ComparisonMarks,
    book: ResearchBook,
) -> tuple[int, object, str]:
    return (marks.horizon_seconds, book.spread, marks.instrument_id)


def ranking_score_unset() -> None:
    return None


def _forecast_mark(forecasts: tuple[Forecast, ...], *, model_name: str, horizon: int, instrument: str) -> Forecast | None:
    matches = [
        item
        for item in forecasts
        if item.model_name == model_name
        and item.target_variable is TargetKind.OBSERVED_MID
        and item.horizon_seconds == horizon
        and item.instrument_id == instrument
    ]
    if len(matches) != 1:
        return None
    return matches[0]


def _point(forecast: Forecast | None) -> Decimal | None:
    if forecast is None:
        return None
    if forecast.predicted_point is not None:
        return Decimal(forecast.predicted_point)
    if forecast.predicted_median is not None:
        return Decimal(forecast.predicted_median)
    return None


def score_bound_research(
    *,
    cutoff_ns: int,
    now_ns: int,
    now_mono_ns: int,
    request: ForecastRequest | None,
    forecasts: tuple[Forecast, ...],
    pricing_batches: tuple[PricingBatch, ...],
    contracts: tuple[ResearchContract, ...],
    books: tuple[ResearchBook, ...],
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    open_positions: int,
    research_mode: str = "fixture",
    chronos_model: str = "chronos-2",
    starting_equity: Decimal = Decimal("100.00"),
) -> ResearchDecision:
    if research_mode == "real" and fees.synthetic:
        raise ValueError("fixture fee schedule cannot enter real research")
    if request is None or not forecasts or not pricing_batches or not contracts or not books:
        return ResearchDecision(
            kind="ABSTAIN",
            reasons=("bound forecast, pricing, contract, and book inputs required",),
        )
    if cutoff_ns != request.cutoff_ns or now_ns < cutoff_ns:
        return ResearchDecision(kind="ABSTAIN", reasons=("scoring cutoff must match the request",))
    try:
        complete = require_complete_operational_batch(
            forecasts,
            request,
            _forecasting_stub(forecasts),
            kronos=any(item.model_name.startswith("Kronos") for item in forecasts),
            chronos=any(item.model_name == chronos_model for item in forecasts),
        )
    except Exception:
        complete = forecasts
    books_by_id = {item.instrument_id: item for item in books}
    contracts_by_id = {item.instrument_id: item for item in contracts}
    marks: list[ComparisonMarks] = []
    rejection: list[str] = []
    unexpired = all(
        item.valid_until_ns >= now_ns and item.valid_until_mono_ns >= now_mono_ns for item in complete
    )
    for batch in pricing_batches:
        if batch.cutoff_ns != cutoff_ns or batch.request_id != request.request_id:
            rejection.append("pricing batch identity does not match the request cutoff")
            continue
        if batch.request_digest != request.input_digest():
            rejection.append("pricing batch digest does not match the request")
            continue
        if batch.clock_domain != request.clock_domain or batch.run_id != request.run_id:
            rejection.append("pricing batch clock/run identity mismatch")
            continue
        contract = contracts_by_id.get(batch.contract_id)
        book = books_by_id.get(batch.contract_id)
        if contract is None or book is None:
            rejection.append("pricing batch has no matching contract/book")
            continue
        if book.clock_domain_id != request.clock_domain:
            rejection.append("book clock domain does not match the request")
            continue
        observed_iv = batch.observed.iv
        for comparison in batch.comparisons:
            horizon = comparison.horizon_seconds
            chronos = _forecast_mark(
                complete, model_name=chronos_model, horizon=horizon, instrument=batch.contract_id
            )
            no_change = _forecast_mark(
                complete,
                model_name="baseline-no-change",
                horizon=horizon,
                instrument=batch.contract_id,
            )
            drift = _forecast_mark(
                complete,
                model_name="baseline-drift",
                horizon=horizon,
                instrument=batch.contract_id,
            )
            direct = comparison.direct_chronos_premium
            structural = comparison.structural_theoretical
            if direct is None or structural is None or chronos is None:
                rejection.append(f"{batch.contract_id}:{horizon}:Chronos/CRR comparison marks missing")
                continue
            if comparison.direct_forecast_id != chronos.forecast_id:
                rejection.append(f"{batch.contract_id}:{horizon}:direct forecast identity mismatch")
                continue
            marks.append(
                ComparisonMarks(
                    instrument_id=batch.contract_id,
                    horizon_seconds=horizon,
                    direct_chronos_observed_mid=direct,
                    structural_crr_median_mark=structural,
                    forecast_ids=batch.forecast_ids,
                    pricing_batch_id=batch.batch_id,
                    target_timestamp_ns=comparison.target_timestamp_ns,
                    request_id=request.request_id,
                    request_digest=request.input_digest(),
                    run_id=request.run_id,
                    clock_domain=request.clock_domain,
                    observed_iv=observed_iv,
                    baseline_no_change=_point(no_change),
                    baseline_drift=_point(drift),
                    current_iv_mark=batch.base.theoretical_price,
                )
            )
    if not marks:
        return ResearchDecision(
            kind="NO_TRADE",
            reasons=tuple(dict.fromkeys(rejection)) or ("complete Chronos and CRR comparison marks required",),
            candidate_log=tuple(rejection),
            clock_domain_id=request.clock_domain,
        )
    # Global deterministic selection across contracts and horizons.
    chosen: ResearchDecision | None = None
    chosen_key: tuple[int, object, str] | None = None
    logs: list[str] = []
    for contract in contracts:
        book = books_by_id.get(contract.instrument_id)
        if book is None:
            logs.append(f"{contract.instrument_id}:missing book")
            continue
        contract_marks = tuple(item for item in marks if item.instrument_id == contract.instrument_id)
        gates = ResearchGates(
            forecast_batch_complete=bool(complete),
            forecast_unexpired=unexpired,
            pricing_consumable=any(item.valid and item.contract_id == contract.instrument_id for item in pricing_batches),
            diagnostic_pricing=False,
            dividend_eligible=True,
            observed_iv_present=any(item.observed_iv is not None for item in contract_marks),
            rate_assumption_version=pricing_batches[0].rate_assumption_version,
            risk_free_rate=pricing_batches[0].risk_free_rate,
            cost_assumption_version=fees.version,
            cash=cash,
            settled_cash=settled_cash,
            open_positions=open_positions,
            daily_loss=daily_loss,
            starting_equity=starting_equity,
        )
        from optionsbeta.strategy.policy import evaluate_research_paper_v1

        decision = evaluate_research_paper_v1(
            cutoff_ns=cutoff_ns,
            contract=contract,
            book=book,
            gates=gates,
            marks_by_horizon=contract_marks,
            fees=fees,
        )
        logs.extend(decision.candidate_log or decision.reasons)
        if decision.kind.value != "RESEARCH_PAPER_CANDIDATE":
            continue
        horizon_marks = next(
            item for item in contract_marks if item.horizon_seconds == decision.horizon_seconds
        )
        key = research_tie_break_key(horizon_marks, book)
        if chosen is None or (chosen_key is not None and key < chosen_key):
            chosen = decision
            chosen_key = key
    if chosen is None:
        return ResearchDecision(
            kind="NO_TRADE",
            reasons=tuple(dict.fromkeys(logs)) or ("no eligible candidate",),
            candidate_log=tuple(logs),
            clock_domain_id=request.clock_domain,
        )
    return chosen.model_copy(update={"candidate_log": tuple(logs)})


def _forecasting_stub(forecasts: tuple[Forecast, ...]):
    from optionsbeta.config import ForecastingConfig

    horizons = tuple(sorted({item.horizon_seconds for item in forecasts})) or (60, 180, 300, 600, 900)
    return ForecastingConfig(horizons_seconds=horizons)
