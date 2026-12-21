"""Research scoring bound to Phase 4/5 batches. ranking_score stays unset."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_batch import require_complete_operational_batch
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_types import Forecast, ForecastRequest, TargetKind
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.pricing.dividends import require_v1_trade_eligible_dividends
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.handoff import take_complete_forecast_batch
from optionsbeta.pricing.publication import (
    require_publication_forecast_identity,
    require_publication_request_binding,
)
from optionsbeta.pricing.types import PricingBatch
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.fills import CLOCK_LEAD_NS, FRESH_NS, SKEW_NS, STREAM_LAG_NS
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


def _abstain(*reasons: str) -> ResearchDecision:
    return ResearchDecision(kind="ABSTAIN", reasons=reasons)


def _health_matches(health: ForecastHealth | None, request: ForecastRequest) -> bool:
    if health is None or health.shutdown or not health.clock_ok:
        return False
    return (
        health.epoch == request.health_epoch
        and health.generation == request.generation
        and health.stream_generation == request.stream_generation
        and health.revision == request.revision
        and health.clock_domain == request.clock_domain
        and health.run_id == request.run_id
    )


def _complete_forecasts(
    *,
    request: ForecastRequest,
    forecasts: tuple[Forecast, ...],
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    registry: ForecastRegistry | None,
    now_ns: int,
    now_mono_ns: int,
) -> tuple[Forecast, ...]:
    kronos = True
    chronos = True
    if registry is not None:
        return take_complete_forecast_batch(
            registry,
            request,
            forecasting=forecasting,
            pricing=pricing,
            kronos=kronos,
            chronos=chronos,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
        )
    return require_complete_operational_batch(
        forecasts,
        request,
        forecasting,
        kronos=kronos,
        chronos=chronos,
    )


def _dividend_eligible(batch: PricingBatch) -> bool:
    try:
        require_v1_trade_eligible_dividends(
            batch.dividend_schedule,
            as_of_ns=batch.cutoff_ns,
            contractual_expiration_ns=batch.contractual_expiration_ns,
            schedule_kind=batch.dividend_schedule_kind,
        )
    except PricingRejected:
        return False
    return True


def _observational_fresh_at(book: ResearchBook, *, now_ns: int) -> bool:
    if book.available_ns > now_ns:
        return False
    lead = max(book.source_ns, book.quote_time_ns)
    if lead > now_ns + CLOCK_LEAD_NS or lead > book.receipt_ns + CLOCK_LEAD_NS:
        return False
    if book.observation_kind == "source_change" and book.receipt_ns - book.source_ns > STREAM_LAG_NS:
        return False
    if book.request_ns is not None:
        age = now_ns - book.request_ns
    else:
        age = now_ns - book.receipt_ns
    return 0 <= age <= FRESH_NS


def _health_current(
    health: ForecastHealth | ForecastHealthFence | None,
    request: ForecastRequest,
    *,
    validation_ns: int | None = None,
) -> ForecastHealth | None:
    snapshot = health.snapshot() if isinstance(health, ForecastHealthFence) else health
    if not _health_matches(snapshot, request):
        return None
    if snapshot is None:
        return None
    limit_ns = request.cutoff_ns if validation_ns is None else validation_ns
    if snapshot.utc_ns > limit_ns + CLOCK_LEAD_NS:
        return None
    return snapshot


def _book_skew_ok(book: ResearchBook, underlying: ResearchBook | None) -> bool:
    if underlying is None:
        return False
    option_age_stamp = book.request_ns if book.request_ns is not None else book.receipt_ns
    under_age_stamp = underlying.request_ns if underlying.request_ns is not None else underlying.receipt_ns
    return abs(option_age_stamp - under_age_stamp) <= SKEW_NS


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
    forecasting: ForecastingConfig | None = None,
    pricing: PricingConfig | None = None,
    health: ForecastHealth | ForecastHealthFence | None = None,
    registry: ForecastRegistry | None = None,
    underlying_books: tuple[ResearchBook, ...] = (),
    horizons: tuple[int, ...] | None = None,
    validation_ns: int | None = None,
    valid_until_by_contract: dict[str, int] | None = None,
) -> ResearchDecision:
    if research_mode == "real" and fees.synthetic:
        raise ValueError("fixture fee schedule cannot enter real research")
    if request is None or not forecasts or not pricing_batches or not contracts or not books:
        return _abstain("bound forecast, pricing, contract, and book inputs required")
    if forecasting is None or pricing is None:
        return _abstain("configured forecasting and pricing policy required")
    snapshot = _health_current(health, request, validation_ns=validation_ns)
    if snapshot is None:
        return _abstain("owner health fence unpublished or mismatched")
    if cutoff_ns != request.cutoff_ns or now_ns < cutoff_ns:
        return _abstain("scoring cutoff must match the request")
    health_age_limit = FRESH_NS
    if validation_ns is not None and forecasting.decision_compute_budget_ms is not None:
        health_age_limit = (forecasting.decision_compute_budget_ms + 2000) * 1_000_000
    if isinstance(health, ForecastHealth) and health.utc_ns + health_age_limit < now_ns:
        return _abstain("stale owner health snapshot cannot authorize scoring")
    try:
        complete = _complete_forecasts(
            request=request,
            forecasts=forecasts,
            forecasting=forecasting,
            pricing=pricing,
            registry=registry,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
        )
    except (ForecastRejected, PricingRejected, ValueError):
        return _abstain("complete configured operational forecast batch required")
    books_by_id = {item.instrument_id: item for item in books}
    under_by_id = {item.instrument_id: item for item in underlying_books}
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
        if batch.publication_timestamp_ns is None or now_ns < batch.publication_timestamp_ns:
            rejection.append("pricing batch is unpublished or used before publication")
            continue
        if now_ns >= batch.earliest_forecast_valid_until_ns or now_mono_ns >= batch.earliest_forecast_valid_until_mono_ns:
            rejection.append("pricing batch validity deadline has expired")
            continue
        if batch.request_digest != request.input_digest():
            rejection.append("pricing batch digest does not match the request")
            continue
        if batch.clock_domain != request.clock_domain or batch.run_id != request.run_id:
            rejection.append("pricing batch clock/run identity mismatch")
            continue
        try:
            require_publication_request_binding(
                batch,
                request,
                complete,
                kronos_model=forecasting.kronos_model,
                chronos_model=forecasting.chronos_model,
                horizons_seconds=tuple(forecasting.horizons_seconds),
                candle_interval_seconds=forecasting.candle_interval_seconds,
            )
            if batch.scenarios:
                require_publication_forecast_identity(batch, complete)
        except PricingRejected as exc:
            rejection.append(str(exc))
            continue
        contract = contracts_by_id.get(batch.contract_id)
        book = books_by_id.get(batch.contract_id)
        if contract is None or book is None:
            rejection.append("pricing batch has no matching contract/book")
            continue
        if book.clock_domain_id != request.clock_domain:
            rejection.append("book clock domain does not match the request")
            continue
        if book.instrument_id != batch.contract_id:
            rejection.append("observed book identity does not match the pricing contract")
            continue
        if not _observational_fresh_at(book, now_ns=now_ns):
            rejection.append("observed book is not observationally fresh at the scoring clock")
            continue
        underlying = under_by_id.get(contract.underlying)
        if underlying is None:
            rejection.append("underlying book missing")
            continue
        if underlying.clock_domain_id != request.clock_domain or underlying.clock_domain_id != book.clock_domain_id:
            rejection.append("underlying clock identity mismatch")
            continue
        if not _observational_fresh_at(underlying, now_ns=now_ns):
            rejection.append("underlying book is not observationally fresh at the scoring clock")
            continue
        if not _book_skew_ok(book, underlying):
            rejection.append("observational skew exceeds 1 s or underlying book missing")
            continue
        if batch.observed.contract_id != batch.contract_id or batch.observed.iv is None:
            rejection.append("observed IV identity missing")
            continue
        if batch.observed.iv_available_ns > cutoff_ns or batch.observed.spot_available_ns > cutoff_ns:
            rejection.append("observed inputs leak past the cutoff")
            continue
        if not batch.valid:
            rejection.append("diagnostic pricing batch is not consumable")
            continue
        if not _dividend_eligible(batch):
            rejection.append("V1 dividend eligibility failed")
            continue
        observed_iv = batch.observed.iv
        for comparison in batch.comparisons:
            horizon = comparison.horizon_seconds
            if horizons is not None and horizon not in horizons:
                continue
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
            if comparison.target_timestamp_ns != chronos.target_timestamp_ns:
                rejection.append(f"{batch.contract_id}:{horizon}:actual target timestamp mismatch")
                continue
            session_end = min(contract.decision_end_ns, contract.session_decision_end_ns)
            if comparison.target_timestamp_ns > session_end:
                rejection.append(f"{batch.contract_id}:{horizon}:actual target exceeds decision_end")
                continue
            if chronos.quantile_levels and Decimal("0.5") not in {
                Decimal(str(level)) for level in chronos.quantile_levels
            }:
                rejection.append(f"{batch.contract_id}:{horizon}:required quantile missing")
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
    snapshot = _health_current(health, request, validation_ns=validation_ns)
    if snapshot is None:
        return _abstain("owner health fence unpublished or mismatched at final clock")
    if not marks:
        return ResearchDecision(
            kind="NO_TRADE",
            reasons=tuple(dict.fromkeys(rejection)) or ("complete Chronos and CRR comparison marks required",),
            candidate_log=tuple(rejection),
            clock_domain_id=request.clock_domain,
        )
    chosen: ResearchDecision | None = None
    chosen_key: tuple[int, object, str] | None = None
    logs: list[str] = []
    for contract in contracts:
        book = books_by_id.get(contract.instrument_id)
        if book is None:
            logs.append(f"{contract.instrument_id}:missing book")
            continue
        contract_batches = tuple(item for item in pricing_batches if item.contract_id == contract.instrument_id)
        contract_marks = tuple(item for item in marks if item.instrument_id == contract.instrument_id)
        if len(contract_batches) != 1:
            logs.append(f"{contract.instrument_id}:exactly one pricing batch per contract required")
            continue
        if not contract_marks:
            logs.append(f"{contract.instrument_id}:no bound comparison marks")
            continue
        batch = contract_batches[0]
        gates = ResearchGates(
            forecast_batch_complete=True,
            forecast_unexpired=unexpired,
            pricing_consumable=batch.valid and bool(batch.comparisons),
            diagnostic_pricing=not batch.valid,
            dividend_eligible=_dividend_eligible(batch),
            observed_iv_present=batch.observed.iv is not None,
            rate_assumption_version=batch.rate_assumption_version,
            risk_free_rate=batch.risk_free_rate,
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
            validation_ns=validation_ns,
            valid_until_ns=None if valid_until_by_contract is None else valid_until_by_contract.get(contract.instrument_id),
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


_ = FRESH_NS
