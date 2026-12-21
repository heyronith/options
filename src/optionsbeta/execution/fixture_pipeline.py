"""Fixture-only production forecast, pricing, and scoring path.

Labeled synthetic AAPL fixtures feed accepted Phase 4/5/6 components.
This module does not invent forecasts, theoretical marks, or fills.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.core.decision_timing import computation_age_limit_ms, separated_compute
from optionsbeta.core.clock import Clock
from optionsbeta.core.schemas import (
    Candle,
    DataQuality,
    EquityTerms,
    ExerciseStyle,
    OptionContract,
    OptionRight,
    SettlementType,
)
from optionsbeta.intelligence.chronos_engine import ChronosEngine
from optionsbeta.intelligence.errors import ForecastRejected, ForecastUnavailable
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap
from optionsbeta.intelligence.forecast_types import (
    Forecast,
    ForecastRequest,
    FrozenCandle,
    require_trusted_fixture_request,
    trusted_synthetic_fixture_series,
)
from optionsbeta.intelligence.forecast_worker import ForecastWorker
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.intelligence.kronos_engine import KronosEngine
from optionsbeta.intelligence.weights import require_local_weights
from optionsbeta.market_data.sessions import MINUTE, instant
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.handoff import take_complete_forecast_batch
from optionsbeta.pricing.registry import PricingRegistry
from optionsbeta.pricing.types import ObservedPricingInputs, PricingBatch
from optionsbeta.pricing.worker import PricingWorker
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import _research_contract
from optionsbeta.strategy.score import score_bound_research
from optionsbeta.strategy.types import ResearchBook, ResearchContract, ResearchDecision

FIXTURE_SESSION = date(2026, 12, 14)
FIXTURE_OPEN_NS = instant(FIXTURE_SESSION, 9, 30)
FIXTURE_DECISION_END_NS = instant(FIXTURE_SESSION, 16, 0)
FIXTURE_EXPIRY_NS = instant(date(2026, 12, 18), 23, 59)
FIXTURE_CLOCK_DOMAIN = "synth-domain"
FIXTURE_RUN_ID = "synth-run"
FIXTURE_UNDERLYING = "AAPL"
FIXTURE_CONTRACT_ID = "AAPL-OPT"
FRESH_NS = 2_000_000_000
SKEW_NS = 1_000_000_000
CLOCK_LEAD_NS = 150_000_000
PROVIDER_EVENT_LAG_NS = 2_000_000_000


@dataclass(frozen=True, slots=True)
class FixtureFrame:
    """One labeled synthetic admitted frame. Nonsynthetic frames are rejected."""

    request: ForecastRequest
    contract: OptionContract
    option_book: ResearchBook
    underlying_book: ResearchBook
    observed_iv: Decimal
    synthetic: bool = True


@dataclass(frozen=True, slots=True)
class PipelineCompute:
    """Immutable forecast/pricing result produced off the owner thread."""

    frame: FixtureFrame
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


@dataclass(frozen=True, slots=True)
class PipelineResult:
    forecasts: tuple[Forecast, ...]
    pricing_batch: PricingBatch | None
    decision: ResearchDecision
    contract: ResearchContract
    kronos: bool
    chronos: bool
    stages_ns: dict[str, tuple[int, int]]
    forecast_published_utc_ns: int | None = None
    pricing_published_utc_ns: int | None = None
    # Winner-bound books/request for multi-contract cycles (real path). Fixture leaves unset.
    decision_option_book: ResearchBook | None = None
    decision_underlying_book: ResearchBook | None = None
    decision_request: ForecastRequest | None = None
    # Implied volatility bound to the post-compute observation used for the decision.
    decision_observed_iv: Decimal | None = None
    decision_iv_known: bool = False
    # One post-compute validation record for each admitted contract.
    postcompute_contract_results: tuple[dict[str, object], ...] = ()


def fixture_forecasting(base: ForecastingConfig) -> ForecastingConfig:
    return base.model_copy(update={"enabled": True, "allow_amount_proxy": True})


def fixture_pricing() -> PricingConfig:
    return PricingConfig(
        enabled=True,
        risk_free_rate=Decimal("0.05"),
        rate_assumption_version="synthetic-rate-v1",
        dividend_assumption="explicit_synthetic",
        dividend_schedule_kind="continuous_yield",
        dividend_yield=Decimal("0"),
        dividend_assumption_version="synthetic-zero-yield-v1",
    )


def synthetic_aapl_candles(*, count: int = 32, generation: int = 1) -> tuple[FrozenCandle, ...]:
    rows: list[FrozenCandle] = []
    for index in range(count):
        start = FIXTURE_OPEN_NS + index * MINUTE
        close = Decimal("100")
        candle = Candle(
            instrument_id=FIXTURE_UNDERLYING,
            start_ns=start,
            end_ns=start + MINUTE,
            open=close - Decimal("0.05"),
            high=close + Decimal("0.20"),
            low=close - Decimal("0.20"),
            close=close,
            volume=Decimal("50") + Decimal(index),
            amount=Decimal("5000") + Decimal(index),
            is_complete=True,
            data_quality=DataQuality.SYNTHETIC,
        )
        rows.append(
            FrozenCandle(
                candle=candle,
                received_ns=candle.end_ns,
                available_ns=candle.end_ns,
                generation=generation,
            )
        )
    return tuple(rows)


def synthetic_aapl_request(
    *,
    cutoff_ns: int | None = None,
    mono_ns: int = 0,
    generation: int = 1,
    request_id: str = "synthetic-aapl-forecast-1",
) -> ForecastRequest:
    candles = synthetic_aapl_candles(generation=generation)
    last_end = candles[-1].candle.end_ns
    cutoff = cutoff_ns if cutoff_ns is not None else last_end + 15_000_000_000
    timestamps = []
    values_iv = []
    values_premium = []
    for index in range(len(candles)):
        stamp = FIXTURE_OPEN_NS + (index + 1) * MINUTE
        timestamps.append(stamp)
        values_iv.append(Decimal("0.05") + Decimal(index) * Decimal("0.0001"))
        values_premium.append(Decimal("0.25") + Decimal(index) * Decimal("0.0002"))
    iv = trusted_synthetic_fixture_series(
        run_id=FIXTURE_RUN_ID,
        contract_id=FIXTURE_CONTRACT_ID,
        timestamps_ns=timestamps,
        available_ns=timestamps,
        values=values_iv,
    )
    premium = trusted_synthetic_fixture_series(
        run_id=FIXTURE_RUN_ID,
        contract_id=FIXTURE_CONTRACT_ID,
        timestamps_ns=timestamps,
        available_ns=timestamps,
        values=values_premium,
    )
    return ForecastRequest(
        request_id=request_id,
        cutoff_ns=cutoff,
        mono_ns=mono_ns,
        generation=generation,
        stream_generation=1,
        revision=1,
        run_id=FIXTURE_RUN_ID,
        clock_domain=FIXTURE_CLOCK_DOMAIN,
        health_epoch=1,
        symbol=FIXTURE_UNDERLYING,
        candles=candles,
        iv_series=iv,
        premium_series=premium,
        contract_id=FIXTURE_CONTRACT_ID,
        option_expiration_ns=FIXTURE_DECISION_END_NS,
        iv_unit="annualized_decimal",
        synthetic=True,
    )


def synthetic_aapl_contract() -> OptionContract:
    terms = EquityTerms(
        source_revision="synthetic-aapl-monthly-v1",
        underlying_id=FIXTURE_UNDERLYING,
        clearing_method="PHYSICAL",
        effective_ns=instant(FIXTURE_SESSION, 0),
        last_regular_ns=FIXTURE_DECISION_END_NS,
        last_curb_ns=FIXTURE_DECISION_END_NS + 15 * 60 * 1_000_000_000,
        expiration_ns=FIXTURE_EXPIRY_NS,
        low_tick="0.01",
        high_tick="0.05",
        threshold="3",
    )
    return OptionContract(
        instrument_id=FIXTURE_CONTRACT_ID,
        option_symbol=FIXTURE_CONTRACT_ID,
        underlying=FIXTURE_UNDERLYING,
        strike="100",
        expiration_timestamp_ns=FIXTURE_EXPIRY_NS,
        right=OptionRight.CALL,
        exercise_style=ExerciseStyle.AMERICAN,
        settlement_type=SettlementType.PHYSICAL,
        contract_multiplier=100,
        equity_terms=terms,
        tradable=True,
    )


def synthetic_book(
    *,
    instrument_id: str,
    available_ns: int,
    bid: str,
    ask: str,
    bid_size: int = 5,
    ask_size: int = 5,
    observational_fresh: bool | None = None,
    observational_skew_ok: bool | None = None,
) -> ResearchBook:
    fresh = True if observational_fresh is None else observational_fresh
    skew = True if observational_skew_ok is None else observational_skew_ok
    return ResearchBook(
        instrument_id=instrument_id,
        bid=bid,
        ask=ask,
        bid_size=bid_size,
        ask_size=ask_size,
        source_ns=available_ns,
        quote_time_ns=available_ns,
        request_ns=available_ns,
        receipt_ns=available_ns,
        available_ns=available_ns,
        clock_domain_id=FIXTURE_CLOCK_DOMAIN,
        observation_kind="source_change",
        observational_fresh=fresh,
        observational_skew_ok=skew,
    )


def default_fixture_frame(*, ask: str = "0.04", bid: str = "0.01") -> FixtureFrame:
    request = synthetic_aapl_request()
    return FixtureFrame(
        request=request,
        contract=synthetic_aapl_contract(),
        option_book=synthetic_book(
            instrument_id=FIXTURE_CONTRACT_ID,
            available_ns=request.cutoff_ns,
            bid=bid,
            ask=ask,
        ),
        underlying_book=synthetic_book(
            instrument_id=FIXTURE_UNDERLYING,
            available_ns=request.cutoff_ns,
            bid="100.00",
            ask="100.05",
        ),
        observed_iv=Decimal("0.05"),
        synthetic=True,
    )


def require_synthetic_frame(frame: FixtureFrame) -> FixtureFrame:
    if not frame.synthetic or not frame.request.synthetic:
        raise ValueError("nonsynthetic fixture frames are denied before journal mutation")
    require_trusted_fixture_request(frame.request)
    if frame.contract.underlying != FIXTURE_UNDERLYING:
        raise ValueError("fixture pipeline admits only labeled synthetic AAPL contracts")
    return frame


def book_is_valid(book: ResearchBook | None) -> bool:
    if book is None:
        return False
    return book.bid > 0 and book.ask > 0 and book.ask >= book.bid and book.bid_size > 0 and book.ask_size > 0


def source_stamps_ok(book: ResearchBook, *, now_ns: int) -> bool:
    """Source/quote-change stamps may not lead receipt or now beyond clock uncertainty.

    Stream (source_change) books also fail when receipt lags the provider event
    by more than the provider-event lag bound. No as-of is inferred.
    """
    lead = max(book.source_ns, book.quote_time_ns)
    if lead > now_ns + CLOCK_LEAD_NS or lead > book.receipt_ns + CLOCK_LEAD_NS:
        return False
    if book.observation_kind == "source_change" and book.receipt_ns - book.source_ns > PROVIDER_EVENT_LAG_NS:
        return False
    return True


def observational_age_ok(book: ResearchBook, *, now_ns: int) -> bool:
    if book.available_ns > now_ns:
        return False
    if not source_stamps_ok(book, now_ns=now_ns):
        return False
    stamp = book.request_ns if book.request_ns is not None else book.receipt_ns
    age = now_ns - stamp
    return 0 <= age <= FRESH_NS


def observational_skew_ok(option: ResearchBook, underlying: ResearchBook) -> bool:
    option_stamp = option.request_ns if option.request_ns is not None else option.receipt_ns
    underlying_stamp = underlying.request_ns if underlying.request_ns is not None else underlying.receipt_ns
    return abs(option_stamp - underlying_stamp) <= SKEW_NS


def recompute_books(
    option: ResearchBook,
    underlying: ResearchBook,
    *,
    now_ns: int,
) -> tuple[ResearchBook, ResearchBook]:
    skew = observational_skew_ok(option, underlying)
    option_fresh = observational_age_ok(option, now_ns=now_ns) and book_is_valid(option)
    underlying_fresh = observational_age_ok(underlying, now_ns=now_ns) and book_is_valid(underlying)
    return (
        option.model_copy(update={"observational_fresh": option_fresh, "observational_skew_ok": skew}),
        underlying.model_copy(
            update={"observational_fresh": underlying_fresh, "observational_skew_ok": skew}
        ),
    )


def load_fixture_models(
    forecasting: ForecastingConfig,
    *,
    models_root,
) -> tuple[KronosEngine | None, ChronosEngine | None]:
    try:
        require_local_weights(
            models_root,
            kronos_model=forecasting.kronos_model,
            chronos_model=forecasting.chronos_model,
        )
    except ForecastUnavailable:
        return None, None
    return (
        KronosEngine(forecasting, models_root=models_root),
        ChronosEngine(forecasting, models_root=models_root),
    )


def clock_is_ok(
    request: ForecastRequest,
    option: ResearchBook,
    underlying: ResearchBook,
    *,
    now_ns: int,
    clock_domain_id: str,
) -> bool:
    if request.clock_domain != clock_domain_id:
        return False
    if option.clock_domain_id != clock_domain_id or underlying.clock_domain_id != clock_domain_id:
        return False
    if option.source_ns > now_ns + CLOCK_LEAD_NS or underlying.source_ns > now_ns + CLOCK_LEAD_NS:
        return False
    return True


def publish_health(
    fence: ForecastHealthFence,
    request: ForecastRequest,
    *,
    utc_ns: int,
    mono_ns: int,
    clock_ok: bool,
) -> ForecastHealth:
    health = ForecastHealth(
        epoch=request.health_epoch,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=clock_ok,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=utc_ns,
        mono_ns=mono_ns,
        shutdown=False,
    )
    fence.publish(health)
    return health


def compute_forecast_pricing(
    frame: FixtureFrame,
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
    input_clock_ns: int | None = None,
) -> PipelineCompute:
    checked = require_synthetic_frame(frame)
    # Fixture requests carry a synthetic monotonic stamp that is not on the owner
    # clock domain. Align it to the computation clock as before. Observation
    # timestamps on the books are not changed.
    request = checked.request.model_copy(update={"mono_ns": now_mono_ns})
    option_book, underlying_book = recompute_books(
        checked.option_book,
        checked.underlying_book,
        now_ns=input_clock_ns if input_clock_ns is not None else now_ns,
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
    admitted = FixtureFrame(
        request=request,
        contract=checked.contract,
        option_book=option_book,
        underlying_book=underlying_book,
        observed_iv=checked.observed_iv,
        synthetic=True,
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
        return PipelineCompute(
            frame=admitted,
            request=request,
            forecasts=(),
            pricing_batch=None,
            contract=research,
            kronos=kronos,
            chronos=chronos,
            stages_ns=stages,
            abstain_reasons=(str(exc) or "complete operational forecast batch required",),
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
        spot_timestamp_ns=request.cutoff_ns,
        spot_available_ns=request.cutoff_ns,
        iv=checked.observed_iv,
        iv_timestamp_ns=request.cutoff_ns,
        iv_available_ns=request.cutoff_ns,
        synthetic=True,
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
        return PipelineCompute(
            frame=admitted,
            request=request,
            forecasts=complete,
            pricing_batch=None,
            contract=research,
            kronos=kronos,
            chronos=chronos,
            stages_ns=stages,
            abstain_reasons=(str(exc) or "consumable CRR pricing batch required",),
            forecast_published_utc_ns=forecast_published,
            pricing_published_utc_ns=None,
            clock_ok=clock_ok,
        )
    ended = clock.monotonic_ns()
    stages["pricing"] = (started, ended)
    pricing_published = batch.publication_timestamp_ns if batch.publication_timestamp_ns is not None else now_ns
    return PipelineCompute(
        frame=admitted,
        request=request,
        forecasts=complete,
        pricing_batch=batch,
        contract=research,
        kronos=kronos,
        chronos=chronos,
        stages_ns=stages,
        abstain_reasons=(),
        forecast_published_utc_ns=forecast_published,
        pricing_published_utc_ns=pricing_published,
        clock_ok=clock_ok,
    )


def score_computed_pipeline(
    computed: PipelineCompute,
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
    if stale_reasons:
        return PipelineResult(
            forecasts=computed.forecasts,
            pricing_batch=computed.pricing_batch,
            decision=ResearchDecision(
                kind="ABSTAIN",
                reasons=tuple(stale_reasons),
                clock_domain_id=computed.request.clock_domain,
            ),
            contract=computed.contract,
            kronos=computed.kronos,
            chronos=computed.chronos,
            stages_ns=stages,
            forecast_published_utc_ns=computed.forecast_published_utc_ns,
            pricing_published_utc_ns=computed.pricing_published_utc_ns,
        )
    assert computed.pricing_batch is not None
    started = clock.monotonic_ns()
    decision = score_bound_research(
        cutoff_ns=computed.request.cutoff_ns,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        request=computed.request,
        forecasts=computed.forecasts,
        pricing_batches=(computed.pricing_batch,),
        contracts=(computed.contract,),
        books=(option_book,),
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        open_positions=open_positions,
        research_mode="fixture",
        chronos_model=forecasting.chronos_model,
        forecasting=forecasting,
        pricing=pricing,
        health=fence,
        registry=registry,
        underlying_books=(underlying_book,),
    )
    ended = clock.monotonic_ns()
    stages["score"] = (started, ended)
    _ = published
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


def run_production_pipeline(
    frame: FixtureFrame,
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
    computed = compute_forecast_pricing(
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
    return score_computed_pipeline(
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


def make_workers(
    *,
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    clock: Clock,
    kronos: KronosEngine | None,
    chronos: ChronosEngine | None,
) -> tuple[ForecastHealthFence, ForecastRegistry, ForecastWorker, PricingWorker, PricingRegistry]:
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence, max_items=max(forecasting.queue_max_items, 256))
    tap = ForecastTap(
        max_items=forecasting.queue_max_items,
        max_bytes=forecasting.queue_max_bytes,
        max_request_bytes=forecasting.max_request_bytes,
    )
    worker = ForecastWorker(
        config=forecasting,
        tap=tap,
        registry=registry,
        health=fence,
        kronos=kronos,
        chronos=chronos,
        clock=clock,
    )
    published = PricingRegistry(
        health=fence,
        max_items=max(pricing.cache_max_items, 1),
        request_max_age_ms=computation_age_limit_ms(pricing),
        clock=clock,
    )
    pricing_worker = PricingWorker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        published=published,
        health=fence,
        clock=clock,
    )
    return fence, registry, worker, pricing_worker, published
