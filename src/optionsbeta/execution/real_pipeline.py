"""Real-observation forecast, pricing, and scoring path.

Gated test doubles and later admitted Webull frames use this module.
Synthetic fixture requests stay on the accepted fixture pipeline.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.core.clock import Clock
from optionsbeta.core.schemas import OptionContract
from optionsbeta.execution.fixture_pipeline import (
    CLOCK_LEAD_NS,
    FRESH_NS,
    PipelineCompute,
    PipelineResult,
    clock_is_ok,
    load_fixture_models,
    make_workers,
    observational_age_ok,
    observational_skew_ok,
    publish_health,
    recompute_books,
)
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_types import (
    Forecast,
    ForecastRequest,
    require_real_observation_request,
)
from optionsbeta.intelligence.forecast_worker import ForecastWorker
from optionsbeta.intelligence.health import ForecastHealthFence
from optionsbeta.market_data.state import standard
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.handoff import take_complete_forecast_batch
from optionsbeta.pricing.registry import PricingRegistry
from optionsbeta.pricing.types import ObservedPricingInputs, PricingBatch
from optionsbeta.pricing.worker import PricingWorker
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import _research_contract
from optionsbeta.strategy.score import score_bound_research
from optionsbeta.strategy.types import ResearchBook, ResearchContract, ResearchDecision

REAL_UNDERLYING = "AAPL"


@dataclass(frozen=True, slots=True)
class RealFrame:
    """One admitted real or gated-test frame. Synthetic frames are denied."""

    request: ForecastRequest
    contract: OptionContract
    option_book: ResearchBook
    underlying_book: ResearchBook
    observed_iv: Decimal | None
    source_kind: str
    synthetic: bool = False
    cycle_candidates: tuple["RealFrame", ...] = ()


@dataclass(frozen=True, slots=True)
class RealPipelineCompute:
    frame: RealFrame
    request: ForecastRequest
    forecasts: tuple[Forecast, ...]
    pricing_batch: PricingBatch | None
    contract: ResearchContract
    kronos: bool
    chronos: bool
    stages_ns: dict[str, tuple[int, int]]
    abstain_reasons: tuple[str, ...]
    forecast_published_utc_ns: int | None
    pricing_published_utc_ns: int | None
    clock_ok: bool
    pricing_batches: tuple[PricingBatch, ...] = ()
    contracts: tuple[ResearchContract, ...] = ()
    option_books: tuple[ResearchBook, ...] = ()
    underlying_books: tuple[ResearchBook, ...] = ()


def real_forecasting(base: ForecastingConfig) -> ForecastingConfig:
    return base.model_copy(update={"enabled": True})


def real_pricing(base: PricingConfig) -> PricingConfig:
    return base.model_copy(update={"enabled": True})


def require_real_frame(
    frame: RealFrame,
    *,
    expected_source_kind: str | None = None,
) -> RealFrame:
    if frame.synthetic or frame.request.synthetic:
        raise ValueError("synthetic frames are denied on the real observation path")
    require_real_observation_request(frame.request)
    if frame.request.symbol != REAL_UNDERLYING or frame.contract.underlying != REAL_UNDERLYING:
        raise ValueError("real observation path admits dated AAPL scope only")
    if frame.source_kind not in {"real_webull_observation", "gated_test_double"}:
        raise ValueError("real frame source kind is not admitted")
    if expected_source_kind is not None and frame.source_kind != expected_source_kind:
        raise ValueError("real frame source kind does not match owner provenance")
    if not standard(frame.contract):
        raise ValueError("contract is not a standard American physically settled multiplier-100 option")
    if frame.option_book.instrument_id != frame.contract.instrument_id:
        raise ValueError("option book is not bound to the admitted contract")
    if frame.underlying_book.instrument_id != frame.contract.underlying:
        raise ValueError("underlying book is not bound to the admitted underlying")
    for candidate in frame.cycle_candidates:
        if candidate.source_kind != frame.source_kind:
            raise ValueError("cycle candidate provenance mismatch")
        require_real_frame(candidate, expected_source_kind=expected_source_kind)
    return frame


def greeks_missing_reasons(frame: RealFrame) -> tuple[str, ...]:
    reasons = []
    if frame.observed_iv is None:
        reasons.append("observed IV is missing")
    return tuple(reasons)


def compute_real_forecast_pricing(
    frame: RealFrame,
    *,
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    worker: ForecastWorker,
    registry: ForecastRegistry,
    pricing_worker: PricingWorker,
    fence: ForecastHealthFence,
    clock: Clock,
    now_ns: int,
    now_mono_ns: int,
    clock_domain_id: str,
) -> RealPipelineCompute:
    checked = require_real_frame(frame)
    request = checked.request.model_copy(update={"mono_ns": now_mono_ns})
    option_book, underlying_book = recompute_books(
        checked.option_book,
        checked.underlying_book,
        now_ns=now_ns,
    )
    stages: dict[str, tuple[int, int]] = {}
    clock_ok = clock_is_ok(
        request,
        option_book,
        underlying_book,
        now_ns=now_ns,
        clock_domain_id=clock_domain_id,
    )
    health = publish_health(fence, request, utc_ns=now_ns, mono_ns=now_mono_ns, clock_ok=clock_ok)
    kronos = worker._kronos is not None
    chronos = worker._chronos is not None
    research = _research_contract(checked.contract, cutoff_ns=request.cutoff_ns)
    admitted = RealFrame(
        request=request,
        contract=checked.contract,
        option_book=option_book,
        underlying_book=underlying_book,
        observed_iv=checked.observed_iv,
        source_kind=checked.source_kind,
        synthetic=False,
        cycle_candidates=checked.cycle_candidates,
    )
    missing = list(greeks_missing_reasons(checked))
    if not observational_age_ok(option_book, now_ns=now_ns) or not observational_age_ok(underlying_book, now_ns=now_ns):
        missing.append("current books are not observationally fresh")
    if not observational_skew_ok(option_book, underlying_book):
        missing.append("paired observational skew exceeds 1 s")
    if checked.observed_iv is None:
        started = clock.monotonic_ns()
        ended = clock.monotonic_ns()
        stages["forecast"] = (started, ended)
        return RealPipelineCompute(
            frame=admitted,
            request=request,
            forecasts=(),
            pricing_batch=None,
            contract=research,
            kronos=kronos,
            chronos=chronos,
            stages_ns=stages,
            abstain_reasons=tuple(missing) or ("observed IV is missing",),
            forecast_published_utc_ns=None,
            pricing_published_utc_ns=None,
            clock_ok=clock_ok,
        )
    started = clock.monotonic_ns()
    try:
        forecasts = worker.process_request(request)
        registry.publish_batch(
            forecasts,
            health=health,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            expected_digest=request.input_digest(),
            request=request,
        )
        complete = take_complete_forecast_batch(
            registry,
            request,
            forecasting=forecasting,
            pricing=pricing,
            kronos=kronos,
            chronos=chronos,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
        )
    except (ForecastRejected, PricingRejected, ValueError) as exc:
        ended = clock.monotonic_ns()
        stages["forecast"] = (started, ended)
        reasons = tuple(missing) + (str(exc) or "complete operational forecast batch required",)
        return RealPipelineCompute(
            frame=admitted,
            request=request,
            forecasts=(),
            pricing_batch=None,
            contract=research,
            kronos=kronos,
            chronos=chronos,
            stages_ns=stages,
            abstain_reasons=reasons,
            forecast_published_utc_ns=None,
            pricing_published_utc_ns=None,
            clock_ok=clock_ok,
        )
    ended = clock.monotonic_ns()
    stages["forecast"] = (started, ended)
    published_stamps = [
        item.publication_timestamp_ns
        for item in complete
        if item.publication_timestamp_ns is not None
    ]
    forecast_published = min(published_stamps) if published_stamps else now_ns
    observed = ObservedPricingInputs(
        cutoff_ns=request.cutoff_ns,
        underlying_id=request.symbol,
        contract_id=checked.contract.instrument_id,
        spot=underlying_book.bid,
        spot_timestamp_ns=underlying_book.source_ns,
        spot_available_ns=underlying_book.available_ns,
        iv=checked.observed_iv,
        iv_timestamp_ns=option_book.source_ns,
        iv_available_ns=option_book.available_ns,
        synthetic=False,
    )
    started = clock.monotonic_ns()
    try:
        batch = pricing_worker.price_request(
            request,
            checked.contract,
            observed=observed,
            kronos=kronos,
            chronos=chronos,
        )
    except (PricingRejected, ForecastRejected, ValueError) as exc:
        ended = clock.monotonic_ns()
        stages["pricing"] = (started, ended)
        reasons = tuple(missing) + (str(exc) or "consumable CRR pricing batch required",)
        return RealPipelineCompute(
            frame=admitted,
            request=request,
            forecasts=complete,
            pricing_batch=None,
            contract=research,
            kronos=kronos,
            chronos=chronos,
            stages_ns=stages,
            abstain_reasons=reasons,
            forecast_published_utc_ns=forecast_published,
            pricing_published_utc_ns=None,
            clock_ok=clock_ok,
        )
    ended = clock.monotonic_ns()
    stages["pricing"] = (started, ended)
    pricing_published = batch.publication_timestamp_ns if batch.publication_timestamp_ns is not None else now_ns
    batches: list[PricingBatch] = [batch]
    contracts: list[ResearchContract] = [research]
    option_books: list[ResearchBook] = [option_book]
    underlying_books: list[ResearchBook] = [underlying_book]
    for candidate in checked.cycle_candidates:
        if candidate.contract.instrument_id == checked.contract.instrument_id:
            continue
        if candidate.observed_iv is None:
            continue
        cand_option, cand_under = recompute_books(
            candidate.option_book,
            candidate.underlying_book,
            now_ns=now_ns,
        )
        if not observational_age_ok(cand_option, now_ns=now_ns) or not observational_age_ok(cand_under, now_ns=now_ns):
            continue
        if not observational_skew_ok(cand_option, cand_under):
            continue
        # Shared primary request digest: one decision cycle, many contracts.
        cand_observed = ObservedPricingInputs(
            cutoff_ns=request.cutoff_ns,
            underlying_id=request.symbol,
            contract_id=candidate.contract.instrument_id,
            spot=cand_under.bid,
            spot_timestamp_ns=cand_under.source_ns,
            spot_available_ns=cand_under.available_ns,
            iv=candidate.observed_iv,
            iv_timestamp_ns=cand_option.source_ns,
            iv_available_ns=cand_option.available_ns,
            synthetic=False,
        )
        try:
            cand_batch = pricing_worker.price_request(
                request,
                candidate.contract,
                observed=cand_observed,
                kronos=kronos,
                chronos=chronos,
            )
        except (PricingRejected, ForecastRejected, ValueError):
            continue
        batches.append(cand_batch)
        contracts.append(_research_contract(candidate.contract, cutoff_ns=request.cutoff_ns))
        option_books.append(cand_option)
        underlying_books.append(cand_under)
        if cand_batch.publication_timestamp_ns is not None:
            pricing_published = max(pricing_published, cand_batch.publication_timestamp_ns)
    return RealPipelineCompute(
        frame=admitted,
        request=request,
        forecasts=complete,
        pricing_batch=batch,
        contract=research,
        kronos=kronos,
        chronos=chronos,
        stages_ns=stages,
        abstain_reasons=tuple(missing),
        forecast_published_utc_ns=forecast_published,
        pricing_published_utc_ns=pricing_published,
        clock_ok=clock_ok,
        pricing_batches=tuple(batches),
        contracts=tuple(contracts),
        option_books=tuple(option_books),
        underlying_books=tuple(underlying_books),
    )


def score_real_pipeline(
    computed: RealPipelineCompute,
    *,
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    registry: ForecastRegistry,
    published: PricingRegistry,
    fence: ForecastHealthFence,
    clock: Clock,
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    open_positions: int,
    now_ns: int,
    now_mono_ns: int,
) -> PipelineResult:
    stages = dict(computed.stages_ns)
    option_book, underlying_book = recompute_books(
        computed.frame.option_book,
        computed.frame.underlying_book,
        now_ns=now_ns,
    )
    stale_reasons: list[str] = list(computed.abstain_reasons)
    if computed.forecast_published_utc_ns is not None and now_ns - computed.forecast_published_utc_ns > FRESH_NS:
        stale_reasons.append("stale forecast publications dropped")
    if computed.pricing_published_utc_ns is not None and now_ns - computed.pricing_published_utc_ns > FRESH_NS:
        stale_reasons.append("stale pricing publications dropped")
    if now_ns - computed.request.cutoff_ns > FRESH_NS or now_mono_ns - computed.request.mono_ns > FRESH_NS:
        stale_reasons.append("forecast request exceeded the 2 s freshness gate")
    if not option_book.observational_fresh or not underlying_book.observational_fresh:
        stale_reasons.append("current books are not observationally fresh")
    if fees.synthetic:
        stale_reasons.append("fixture fee schedule cannot enter real research")
    if computed.pricing_batch is None or stale_reasons:
        _ = published
        return PipelineResult(
            forecasts=computed.forecasts,
            pricing_batch=computed.pricing_batch,
            decision=ResearchDecision(
                kind="ABSTAIN",
                reasons=tuple(stale_reasons) or ("consumable CRR pricing batch required",),
                clock_domain_id=computed.request.clock_domain,
            ),
            contract=computed.contract,
            kronos=computed.kronos,
            chronos=computed.chronos,
            stages_ns=stages,
            forecast_published_utc_ns=computed.forecast_published_utc_ns,
            pricing_published_utc_ns=computed.pricing_published_utc_ns,
        )
    started = clock.monotonic_ns()
    pricing_batches = computed.pricing_batches or ((computed.pricing_batch,) if computed.pricing_batch is not None else ())
    contracts = computed.contracts or (computed.contract,)
    books = computed.option_books or (option_book,)
    under_books = computed.underlying_books or (underlying_book,)
    if option_book.instrument_id == books[0].instrument_id:
        books = (option_book, *books[1:])
        under_books = (underlying_book, *under_books[1:])
    decision = score_bound_research(
        cutoff_ns=computed.request.cutoff_ns,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        request=computed.request,
        forecasts=computed.forecasts,
        pricing_batches=pricing_batches,
        contracts=contracts,
        books=books,
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        open_positions=open_positions,
        research_mode="real",
        chronos_model=forecasting.chronos_model,
        forecasting=forecasting,
        pricing=pricing,
        health=fence,
        registry=registry,
        underlying_books=under_books,
    )
    ended = clock.monotonic_ns()
    stages["score"] = (started, ended)
    return PipelineResult(
        forecasts=computed.forecasts,
        pricing_batch=computed.pricing_batch,
        decision=decision,
        contract=computed.contract,
        kronos=computed.kronos,
        chronos=computed.chronos,
        stages_ns=stages,
        forecast_published_utc_ns=computed.forecast_published_utc_ns,
        pricing_published_utc_ns=computed.pricing_published_utc_ns,
    )


def run_real_pipeline(
    frame: RealFrame,
    *,
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    worker: ForecastWorker,
    registry: ForecastRegistry,
    pricing_worker: PricingWorker,
    published: PricingRegistry,
    fence: ForecastHealthFence,
    clock: Clock,
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    open_positions: int,
    now_ns: int,
    now_mono_ns: int,
) -> PipelineResult:
    computed = compute_real_forecast_pricing(
        frame,
        forecasting=forecasting,
        pricing=pricing,
        worker=worker,
        registry=registry,
        pricing_worker=pricing_worker,
        fence=fence,
        clock=clock,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        clock_domain_id=frame.request.clock_domain,
    )
    return score_real_pipeline(
        computed,
        forecasting=forecasting,
        pricing=pricing,
        registry=registry,
        published=published,
        fence=fence,
        clock=clock,
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        open_positions=open_positions,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
    )


_ = (PipelineCompute, load_fixture_models, make_workers, CLOCK_LEAD_NS)
