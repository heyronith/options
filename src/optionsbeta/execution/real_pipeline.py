"""Real-observation forecast, pricing, and scoring path.

Gated test doubles and later admitted Webull frames use this module.
Synthetic fixture requests stay on the accepted fixture pipeline.

Each cycle candidate is forecast, priced, and scored on its own
contract-bound request/IV/premium histories. Eligible winners are compared
with research_tie_break_key. OMS routing must use the winner's contract and
current executable quote — never a non-winning primary book.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.core.clock import Clock
from optionsbeta.core.decision_timing import separated_compute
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
from optionsbeta.strategy.score import research_tie_break_key, score_bound_research
from optionsbeta.strategy.types import (
    ComparisonMarks,
    ResearchBook,
    ResearchContract,
    ResearchDecision,
)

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
class BookUpdate:
    """Per-instrument executable book for held/pending safety. Not a decision frame."""

    contract: OptionContract
    option_book: ResearchBook
    underlying_book: ResearchBook
    source_kind: str
    observed_iv: Decimal | None = None
    observed_iv_known: bool = False


@dataclass(frozen=True, slots=True)
class SampleCycle:
    """One source sample: optional decision frame plus every deliverable book."""

    frame: RealFrame | None
    books: tuple[BookUpdate, ...] = ()


def book_updates_from_frame(frame: RealFrame | None) -> tuple[BookUpdate, ...]:
    if frame is None:
        return ()
    return tuple(
        BookUpdate(
            contract=item.contract,
            option_book=item.option_book,
            underlying_book=item.underlying_book,
            source_kind=item.source_kind,
            observed_iv=item.observed_iv,
            observed_iv_known=True,
        )
        for item in (frame, *frame.cycle_candidates)
    )


@dataclass(frozen=True, slots=True)
class ContractCompute:
    """Independent forecast/pricing result for one option ID."""

    frame: RealFrame
    request: ForecastRequest
    forecasts: tuple[Forecast, ...]
    pricing_batch: PricingBatch | None
    contract: ResearchContract
    option_book: ResearchBook
    underlying_book: ResearchBook
    abstain_reasons: tuple[str, ...]
    forecast_published_utc_ns: int | None
    pricing_published_utc_ns: int | None
    clock_ok: bool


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
    contract_computes: tuple[ContractCompute, ...] = ()
    # Legacy multi-batch fields retained for callers that inspect them.
    pricing_batches: tuple[PricingBatch, ...] = ()
    contracts: tuple[ResearchContract, ...] = ()
    option_books: tuple[ResearchBook, ...] = ()
    underlying_books: tuple[ResearchBook, ...] = ()
    underlying_reuses: int = 0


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
    if frame.request.contract_id is not None and frame.request.contract_id != frame.contract.instrument_id:
        raise ValueError("forecast request contract_id does not match the admitted contract")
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


def _cycle_frames(frame: RealFrame) -> tuple[RealFrame, ...]:
    seen: set[str] = set()
    ordered: list[RealFrame] = []
    for item in (frame, *frame.cycle_candidates):
        instrument_id = item.contract.instrument_id
        if instrument_id in seen:
            continue
        seen.add(instrument_id)
        ordered.append(item)
    return tuple(ordered)


def _post_clock(
    clock: Clock, *, floor_ns: int, floor_mono_ns: int, preserve_actual: bool = False
) -> tuple[int, int]:
    """Paired wall/mono read taken after a compute step.

    Version 3 keeps the actual clock readings so a backwards clock remains visible.
    """
    if preserve_actual:
        return clock.utc_now_ns(), clock.monotonic_ns()
    return max(clock.utc_now_ns(), floor_ns), max(clock.monotonic_ns(), floor_mono_ns)


@dataclass(frozen=True, slots=True)
class _ForecastStep:
    checked: RealFrame
    admitted: RealFrame
    request: ForecastRequest
    research: ResearchContract
    option_book: ResearchBook
    underlying_book: ResearchBook
    missing: tuple[str, ...]
    clock_ok: bool
    complete: tuple[Forecast, ...] | None
    forecast_published_utc_ns: int | None
    post_ns: int
    post_mono_ns: int
    failure: tuple[str, ...] = ()


def _abstained(step: _ForecastStep, reasons: tuple[str, ...], *, forecasts=(), forecast_published=None) -> ContractCompute:
    return ContractCompute(
        frame=step.admitted,
        request=step.request,
        forecasts=forecasts,
        pricing_batch=None,
        contract=step.research,
        option_book=step.option_book,
        underlying_book=step.underlying_book,
        abstain_reasons=reasons,
        forecast_published_utc_ns=forecast_published,
        pricing_published_utc_ns=None,
        clock_ok=step.clock_ok,
    )


def _forecast_one_contract(
    frame: RealFrame,
    *,
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    worker: ForecastWorker,
    registry: ForecastRegistry,
    fence: ForecastHealthFence,
    clock: Clock,
    now_ns: int,
    now_mono_ns: int,
    clock_domain_id: str,
    input_clock_ns: int | None = None,
) -> _ForecastStep:
    checked = require_real_frame(frame)
    # Freeze/sample mono stays authoritative; it bounds request age end to end.
    request = checked.request
    input_now_ns = input_clock_ns if input_clock_ns is not None else now_ns
    option_book, underlying_book = recompute_books(
        checked.option_book,
        checked.underlying_book,
        now_ns=input_now_ns,
    )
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
    )
    missing = list(greeks_missing_reasons(checked))
    if not observational_age_ok(option_book, now_ns=input_now_ns) or not observational_age_ok(underlying_book, now_ns=input_now_ns):
        missing.append("current books are not observationally fresh")
    if not observational_skew_ok(option_book, underlying_book):
        missing.append("paired observational skew exceeds 1 s")
    step = _ForecastStep(
        checked=checked,
        admitted=admitted,
        request=request,
        research=research,
        option_book=option_book,
        underlying_book=underlying_book,
        missing=tuple(missing),
        clock_ok=clock_ok,
        complete=None,
        forecast_published_utc_ns=None,
        post_ns=now_ns,
        post_mono_ns=now_mono_ns,
    )
    if checked.observed_iv is None:
        return _replace_step(step, failure=tuple(missing) or ("observed IV is missing",))
    try:
        forecasts = worker.process_request(request)
        post_ns, post_mono = _post_clock(
            clock,
            floor_ns=now_ns,
            floor_mono_ns=now_mono_ns,
            preserve_actual=separated_compute(forecasting),
        )
        registry.publish_batch(
            forecasts,
            health=health,
            now_ns=post_ns,
            now_mono_ns=post_mono,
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
            now_ns=post_ns,
            now_mono_ns=post_mono,
        )
    except (ForecastRejected, PricingRejected, ValueError) as exc:
        return _replace_step(step, failure=tuple(missing) + (str(exc) or "complete operational forecast batch required",))
    stamps = [item.publication_timestamp_ns for item in complete]
    if not complete or any(stamp is None for stamp in stamps):
        return _replace_step(
            step,
            complete=complete,
            post_ns=post_ns,
            post_mono_ns=post_mono,
            failure=tuple(missing) + ("forecast publication timestamp is missing",),
        )
    return _replace_step(
        step,
        complete=complete,
        forecast_published_utc_ns=min(int(stamp) for stamp in stamps if stamp is not None),
        post_ns=post_ns,
        post_mono_ns=post_mono,
    )


def _replace_step(step: _ForecastStep, **changes: object) -> _ForecastStep:
    return replace(step, **changes)  # type: ignore[arg-type]


def _price_one_contract(
    step: _ForecastStep,
    *,
    pricing_worker: PricingWorker,
    kronos: bool,
    chronos: bool,
) -> ContractCompute:
    if step.failure or step.complete is None or step.forecast_published_utc_ns is None:
        return _abstained(
            step,
            step.failure or ("complete operational forecast batch required",),
            forecasts=step.complete or (),
            forecast_published=step.forecast_published_utc_ns,
        )
    checked = step.checked
    request = step.request
    option_book = step.option_book
    underlying_book = step.underlying_book
    complete = step.complete
    forecast_published = step.forecast_published_utc_ns
    missing = list(step.missing)
    research = step.research
    admitted = step.admitted
    clock_ok = step.clock_ok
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
    try:
        batch = pricing_worker.price_request(
            request,
            checked.contract,
            observed=observed,
            kronos=kronos,
            chronos=chronos,
        )
    except (PricingRejected, ForecastRejected, ValueError) as exc:
        reasons = tuple(missing) + (str(exc) or "consumable CRR pricing batch required",)
        return ContractCompute(
            frame=admitted,
            request=request,
            forecasts=complete,
            pricing_batch=None,
            contract=research,
            option_book=option_book,
            underlying_book=underlying_book,
            abstain_reasons=reasons,
            forecast_published_utc_ns=forecast_published,
            pricing_published_utc_ns=None,
            clock_ok=clock_ok,
        )
    pricing_published = batch.publication_timestamp_ns
    if pricing_published is None:
        return _abstained(
            step,
            tuple(missing) + ("pricing publication timestamp is missing",),
            forecasts=complete,
            forecast_published=forecast_published,
        )
    return ContractCompute(
        frame=admitted,
        request=request,
        forecasts=complete,
        pricing_batch=batch,
        contract=research,
        option_book=option_book,
        underlying_book=underlying_book,
        abstain_reasons=tuple(missing),
        forecast_published_utc_ns=forecast_published,
        pricing_published_utc_ns=pricing_published,
        clock_ok=clock_ok,
    )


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
    input_clock_ns: int | None = None,
) -> RealPipelineCompute:
    checked = require_real_frame(frame)
    stages: dict[str, tuple[int, int]] = {}
    kronos = worker._kronos is not None
    chronos = worker._chronos is not None
    reuses_before = int(getattr(worker, "underlying_reuses", 0))
    started = clock.monotonic_ns()
    # Forecast every contract first: shared-candle Kronos passes are reused across contracts.
    steps = [
        _forecast_one_contract(
            item,
            forecasting=forecasting,
            pricing=pricing,
            worker=worker,
            registry=registry,
            fence=fence,
            clock=clock,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            clock_domain_id=clock_domain_id,
            input_clock_ns=input_clock_ns,
        )
        for item in _cycle_frames(checked)
    ]
    forecast_ended = clock.monotonic_ns()
    computes = [
        _price_one_contract(step, pricing_worker=pricing_worker, kronos=kronos, chronos=chronos)
        for step in steps
    ]
    ended = clock.monotonic_ns()
    stages["forecast"] = (started, forecast_ended)
    stages["pricing"] = (forecast_ended, ended)
    underlying_reuses = int(getattr(worker, "underlying_reuses", 0)) - reuses_before
    primary = next(
        (item for item in computes if item.frame.contract.instrument_id == checked.contract.instrument_id),
        computes[0] if computes else None,
    )
    if primary is None:
        research = _research_contract(checked.contract, cutoff_ns=checked.request.cutoff_ns)
        return RealPipelineCompute(
            frame=checked,
            request=checked.request,
            forecasts=(),
            pricing_batch=None,
            contract=research,
            kronos=kronos,
            chronos=chronos,
            stages_ns=stages,
            abstain_reasons=("no contract computes produced",),
            forecast_published_utc_ns=None,
            pricing_published_utc_ns=None,
            clock_ok=False,
        )
    batches = tuple(item.pricing_batch for item in computes if item.pricing_batch is not None)
    return RealPipelineCompute(
        frame=RealFrame(
            request=primary.request,
            contract=primary.frame.contract,
            option_book=primary.option_book,
            underlying_book=primary.underlying_book,
            observed_iv=primary.frame.observed_iv,
            source_kind=checked.source_kind,
            synthetic=False,
            cycle_candidates=tuple(
                item.frame for item in computes if item.frame.contract.instrument_id != primary.frame.contract.instrument_id
            ),
        ),
        request=primary.request,
        forecasts=primary.forecasts,
        pricing_batch=primary.pricing_batch,
        contract=primary.contract,
        kronos=kronos,
        chronos=chronos,
        stages_ns=stages,
        abstain_reasons=primary.abstain_reasons,
        forecast_published_utc_ns=primary.forecast_published_utc_ns,
        pricing_published_utc_ns=primary.pricing_published_utc_ns,
        clock_ok=primary.clock_ok,
        contract_computes=tuple(computes),
        pricing_batches=batches,
        contracts=tuple(item.contract for item in computes),
        option_books=tuple(item.option_book for item in computes),
        underlying_books=tuple(item.underlying_book for item in computes),
        underlying_reuses=underlying_reuses,
    )


def _stale_reasons(
    computed: ContractCompute,
    *,
    now_ns: int,
    now_mono_ns: int,
    fees: VerifiedFeeSchedule,
) -> list[str]:
    reasons: list[str] = list(computed.abstain_reasons)
    if computed.forecast_published_utc_ns is not None and now_ns - computed.forecast_published_utc_ns > FRESH_NS:
        reasons.append("stale forecast publications dropped")
    if computed.pricing_published_utc_ns is not None and now_ns - computed.pricing_published_utc_ns > FRESH_NS:
        reasons.append("stale pricing publications dropped")
    if now_ns - computed.request.cutoff_ns > FRESH_NS or now_mono_ns - computed.request.mono_ns > FRESH_NS:
        reasons.append("forecast request exceeded the 2 s freshness gate")
    option_book, underlying_book = recompute_books(
        computed.option_book,
        computed.underlying_book,
        now_ns=now_ns,
    )
    if not option_book.observational_fresh or not underlying_book.observational_fresh:
        reasons.append("current books are not observationally fresh")
    if fees.synthetic:
        reasons.append("fixture fee schedule cannot enter real research")
    return reasons


def _marks_for_tie_break(decision: ResearchDecision) -> ComparisonMarks | None:
    if decision.kind.value != "RESEARCH_PAPER_CANDIDATE" or decision.horizon_seconds is None:
        return None
    if decision.instrument_id is None:
        return None
    # Tie-break key uses horizon, spread (from book), and instrument_id only.
    return ComparisonMarks(
        instrument_id=decision.instrument_id,
        horizon_seconds=int(decision.horizon_seconds),
        direct_chronos_observed_mid=Decimal("0"),
        structural_crr_median_mark=Decimal("0"),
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
    _ = published
    stages = dict(computed.stages_ns)
    started = clock.monotonic_ns()
    contract_computes = computed.contract_computes or (
        ContractCompute(
            frame=computed.frame,
            request=computed.request,
            forecasts=computed.forecasts,
            pricing_batch=computed.pricing_batch,
            contract=computed.contract,
            option_book=computed.frame.option_book,
            underlying_book=computed.frame.underlying_book,
            abstain_reasons=computed.abstain_reasons,
            forecast_published_utc_ns=computed.forecast_published_utc_ns,
            pricing_published_utc_ns=computed.pricing_published_utc_ns,
            clock_ok=computed.clock_ok,
        ),
    )
    chosen: ResearchDecision | None = None
    chosen_key: tuple[int, object, str] | None = None
    chosen_compute: ContractCompute | None = None
    scored_any = False
    logs: list[str] = []
    for item in contract_computes:
        stale = _stale_reasons(item, now_ns=now_ns, now_mono_ns=now_mono_ns, fees=fees)
        if item.pricing_batch is None or stale:
            logs.extend(stale or ("consumable CRR pricing batch required",))
            continue
        scored_any = True
        option_book, underlying_book = recompute_books(
            item.option_book,
            item.underlying_book,
            now_ns=now_ns,
        )
        decision = score_bound_research(
            cutoff_ns=item.request.cutoff_ns,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            request=item.request,
            forecasts=item.forecasts,
            pricing_batches=(item.pricing_batch,),
            contracts=(item.contract,),
            books=(option_book,),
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
            underlying_books=(underlying_book,),
        )
        logs.extend(decision.candidate_log or decision.reasons)
        if decision.kind.value != "RESEARCH_PAPER_CANDIDATE":
            continue
        marks = _marks_for_tie_break(decision)
        if marks is None:
            continue
        key = research_tie_break_key(marks, option_book)
        if chosen is None or (chosen_key is not None and key < chosen_key):
            chosen = decision
            chosen_key = key
            chosen_compute = ContractCompute(
                frame=item.frame,
                request=item.request,
                forecasts=item.forecasts,
                pricing_batch=item.pricing_batch,
                contract=item.contract,
                option_book=option_book,
                underlying_book=underlying_book,
                abstain_reasons=item.abstain_reasons,
                forecast_published_utc_ns=item.forecast_published_utc_ns,
                pricing_published_utc_ns=item.pricing_published_utc_ns,
                clock_ok=item.clock_ok,
            )
    ended = clock.monotonic_ns()
    stages["score"] = (started, ended)
    if chosen is None or chosen_compute is None:
        # ABSTAIN when gates blocked scoring (stale/fees/missing batch); NO_TRADE when scored with no winner.
        kind = "NO_TRADE" if scored_any else "ABSTAIN"
        return PipelineResult(
            forecasts=computed.forecasts,
            pricing_batch=computed.pricing_batch,
            decision=ResearchDecision(
                kind=kind,
                reasons=tuple(dict.fromkeys(logs)) or ("no eligible candidate",),
                candidate_log=tuple(logs),
                clock_domain_id=computed.request.clock_domain,
            ),
            contract=computed.contract,
            kronos=computed.kronos,
            chronos=computed.chronos,
            stages_ns=stages,
            forecast_published_utc_ns=computed.forecast_published_utc_ns,
            pricing_published_utc_ns=computed.pricing_published_utc_ns,
            decision_option_book=computed.frame.option_book,
            decision_underlying_book=computed.frame.underlying_book,
            decision_request=computed.request,
        )
    return PipelineResult(
        forecasts=chosen_compute.forecasts,
        pricing_batch=chosen_compute.pricing_batch,
        decision=chosen.model_copy(update={"candidate_log": tuple(logs)}),
        contract=chosen_compute.contract,
        kronos=computed.kronos,
        chronos=computed.chronos,
        stages_ns=stages,
        forecast_published_utc_ns=chosen_compute.forecast_published_utc_ns,
        pricing_published_utc_ns=chosen_compute.pricing_published_utc_ns,
        decision_option_book=chosen_compute.option_book,
        decision_underlying_book=chosen_compute.underlying_book,
        decision_request=chosen_compute.request,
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
