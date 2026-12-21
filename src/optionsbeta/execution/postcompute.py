"""Post-compute revalidation against fresh owner-loop observations.

The original forecast cutoff, horizon, and target remain unchanged. Fresh
books are checked at the validation clock. The original model marks are
compared again with the fresh ask plus verified round-trip costs and with
the fresh spread through the unchanged research policy.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal

from optionsbeta.core.decision_timing import (
    OBSERVATION_FRESHNESS_MS,
    fresh_quote_valid_until_ns,
    input_change_invalidation,
    separated_compute,
)
from optionsbeta.execution.fixture_pipeline import (
    PipelineCompute,
    PipelineResult,
    observational_age_ok,
    observational_skew_ok,
    recompute_books,
)
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.score import research_tie_break_key, score_bound_research
from optionsbeta.strategy.types import ComparisonMarks, ResearchDecision


@dataclass(frozen=True, slots=True)
class FreshObservation:
    contract: object
    option_book: object
    underlying_book: object
    observed_iv: Decimal | None
    observed_iv_known: bool = True


def publication_age_limit_ns(forecasting: object) -> int:
    if separated_compute(forecasting):
        from optionsbeta.core.decision_timing import computation_age_limit_ms

        return computation_age_limit_ms(forecasting) * 1_000_000
    return OBSERVATION_FRESHNESS_MS * 1_000_000


def _contract_identity(contract: object) -> object:
    dump = getattr(contract, "model_dump", None)
    if callable(dump):
        return dump(mode="json")
    return contract


def fresh_observation_reasons(
    item: object,
    fresh: FreshObservation | None,
    *,
    validation_ns: int,
) -> list[str]:
    reasons: list[str] = []
    if fresh is None:
        return ["fresh post-compute quote is unavailable"]
    original_contract = item.frame.contract
    if _contract_identity(fresh.contract) != _contract_identity(original_contract):
        reasons.append("post-compute contract identity or terms changed")
    option, underlying = recompute_books(fresh.option_book, fresh.underlying_book, now_ns=validation_ns)
    if option.instrument_id != original_contract.instrument_id:
        reasons.append("fresh option book identity does not match the computed contract")
    if underlying.instrument_id != original_contract.underlying:
        reasons.append("fresh underlying book identity does not match the computed contract")
    if option.clock_domain_id != underlying.clock_domain_id or option.clock_domain_id != item.request.clock_domain:
        reasons.append("fresh post-compute books have incompatible clock domains")
    if not observational_age_ok(option, now_ns=validation_ns) or not observational_age_ok(underlying, now_ns=validation_ns):
        reasons.append("fresh post-compute books are not observationally fresh within 2 s")
    if not observational_skew_ok(option, underlying):
        reasons.append("fresh post-compute observational skew exceeds 1 s")
    if option.ask < option.bid or option.bid_size <= 0 or option.ask_size <= 0:
        reasons.append("fresh post-compute option book is not two-sided")
    batch = item.pricing_batch
    if batch is None:
        reasons.append("consumable CRR pricing batch required")
        return reasons
    if not fresh.observed_iv_known:
        reasons.append("fresh post-compute implied volatility was not observed")
        return reasons
    invalid = input_change_invalidation(
        pricing_spot=batch.observed.spot,
        pricing_iv=batch.observed.iv,
        fresh_underlying_bid=underlying.bid,
        fresh_iv=fresh.observed_iv,
        delta=batch.base.delta.value,
        vega_per_unit_vol=batch.base.vega_per_unit_vol.value,
        fresh_option_spread=option.ask - option.bid,
    )
    if invalid is not None:
        reasons.append(invalid)
    if validation_ns >= batch.earliest_forecast_valid_until_ns:
        reasons.append("original forecast validity expired before post-compute validation")
    if validation_ns >= batch.decision_end_ns or validation_ns >= batch.contractual_expiration_ns:
        reasons.append("contract or session decision deadline expired before post-compute validation")
    return reasons


def _valid_until(item: object, fresh: FreshObservation) -> int:
    batch = item.pricing_batch
    return fresh_quote_valid_until_ns(
        option_book=fresh.option_book,
        underlying_book=fresh.underlying_book,
        forecast_valid_until_ns=batch.earliest_forecast_valid_until_ns,
        contract_end_ns=min(batch.decision_end_ns, item.contract.decision_end_ns),
        session_end_ns=item.contract.session_decision_end_ns,
    )


def _computation_reasons(item: object, *, now_ns: int, forecasting: object, fees: VerifiedFeeSchedule) -> list[str]:
    reasons = list(item.abstain_reasons)
    limit = publication_age_limit_ns(forecasting)
    if item.forecast_published_utc_ns is not None:
        age = now_ns - item.forecast_published_utc_ns
        if age < 0 or age > limit:
            reasons.append("forecast publication is outside the decision computation bound")
    if item.pricing_published_utc_ns is not None:
        age = now_ns - item.pricing_published_utc_ns
        if age < 0 or age > limit:
            reasons.append("pricing publication is outside the decision computation bound")
    if not item.clock_ok:
        reasons.append("clock health is not valid")
    if fees.synthetic and not getattr(item.frame, "synthetic", False):
        reasons.append("fixture fee schedule cannot enter real research")
    return reasons


def score_with_fresh_observations(
    items: tuple[object, ...],
    *,
    fresh: dict[str, FreshObservation],
    forecasting: object,
    pricing: object,
    registry: object,
    fence: object,
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    open_positions: int,
    now_ns: int,
    now_mono_ns: int,
    research_mode: str,
    require_captured_observation: bool = False,
    contract_results: list[dict[str, object]] | None = None,
) -> tuple[ResearchDecision, object | None, FreshObservation | None, list[str]]:
    chosen: ResearchDecision | None = None
    chosen_key = None
    chosen_item = None
    chosen_fresh = None
    logs: list[str] = []
    scored_any = False
    for item in items:
        instrument_id = item.contract.instrument_id
        observation = fresh.get(instrument_id)
        captured = observation is not None
        if observation is None and not require_captured_observation:
            # No later owner-loop observation exists for this admitted frame.
            # Its own books are used only if they are still fresh at validation.
            observation = FreshObservation(
                contract=item.frame.contract,
                option_book=item.frame.option_book,
                underlying_book=item.frame.underlying_book,
                observed_iv=getattr(item.frame, "observed_iv", None),
                observed_iv_known=True,
            )
        reasons = _computation_reasons(item, now_ns=now_ns, forecasting=forecasting, fees=fees)
        reasons.extend(fresh_observation_reasons(item, observation, validation_ns=now_ns))
        if require_captured_observation and not captured:
            reasons.append("fresh post-compute quote capture is unavailable for this admitted contract")
        record: dict[str, object] = {
            "contract_id": instrument_id,
            "captured": captured,
            "valid": False,
            "input_change_veto": False,
            "reasons": list(reasons),
            "decision_kind": None,
        }
        if contract_results is not None:
            contract_results.append(record)
        if item.pricing_batch is None or reasons or observation is None:
            # A material input change is a valid veto of a prediction whose fresh
            # evidence was otherwise usable. Missing or unusable refreshed evidence
            # remains missing evidence.
            other_reasons = [
                reason
                for reason in reasons
                if "invalidates the input-dependent prediction" not in reason
            ]
            record["input_change_veto"] = (
                any("invalidates the input-dependent prediction" in reason for reason in reasons)
                and not other_reasons
                and item.pricing_batch is not None
                and observation is not None
            )
            record["valid"] = bool(record["input_change_veto"])
            logs.extend(f"{instrument_id}:{reason}" for reason in (reasons or ["consumable CRR pricing batch required"]))
            continue
        option, underlying = recompute_books(observation.option_book, observation.underlying_book, now_ns=now_ns)
        scored_any = True
        decision = score_bound_research(
            cutoff_ns=item.request.cutoff_ns,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            request=item.request,
            forecasts=item.forecasts,
            pricing_batches=(item.pricing_batch,),
            contracts=(item.contract,),
            books=(option,),
            fees=fees,
            cash=cash,
            settled_cash=settled_cash,
            daily_loss=daily_loss,
            open_positions=open_positions,
            research_mode=research_mode,
            chronos_model=forecasting.chronos_model,
            forecasting=forecasting,
            pricing=pricing,
            health=fence,
            registry=registry,
            underlying_books=(underlying,),
            validation_ns=now_ns,
            valid_until_by_contract={instrument_id: _valid_until(item, observation)},
        )
        logs.extend(decision.candidate_log or decision.reasons)
        record["decision_kind"] = decision.kind.value
        record["reasons"] = list(decision.reasons)
        record["valid"] = decision.kind.value in {"RESEARCH_PAPER_CANDIDATE", "NO_TRADE"}
        if decision.kind.value != "RESEARCH_PAPER_CANDIDATE" or decision.horizon_seconds is None:
            continue
        key = research_tie_break_key(
            ComparisonMarks(
                instrument_id=instrument_id,
                horizon_seconds=int(decision.horizon_seconds),
                direct_chronos_observed_mid=Decimal("0"),
                structural_crr_median_mark=Decimal("0"),
            ),
            option,
        )
        if chosen is None or key < chosen_key:
            chosen = decision
            chosen_key = key
            chosen_item = item
            chosen_fresh = FreshObservation(
                contract=observation.contract,
                option_book=option,
                underlying_book=underlying,
                observed_iv=observation.observed_iv,
                observed_iv_known=observation.observed_iv_known,
            )
    if chosen is None:
        return (
            ResearchDecision(
                kind="NO_TRADE" if scored_any else "ABSTAIN",
                reasons=tuple(dict.fromkeys(logs)) or ("no eligible candidate",),
                candidate_log=tuple(logs),
                clock_domain_id=items[0].request.clock_domain if items else "synth-domain",
            ),
            None,
            None,
            logs,
        )
    return chosen.model_copy(update={"candidate_log": tuple(logs)}), chosen_item, chosen_fresh, logs


def score_real_postcompute(computed, *, fresh, forecasting, pricing, registry, fence, clock, fees, cash, settled_cash, daily_loss, open_positions, now_ns, now_mono_ns, published=None, require_captured_observation=False) -> PipelineResult:
    _ = published
    from optionsbeta.execution.real_pipeline import ContractCompute

    items = computed.contract_computes or (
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
    started = clock.monotonic_ns()
    contract_results: list[dict[str, object]] = []
    decision, item, observation, _logs = score_with_fresh_observations(
        tuple(items),
        fresh=fresh,
        require_captured_observation=require_captured_observation,
        contract_results=contract_results,
        forecasting=forecasting,
        pricing=pricing,
        registry=registry,
        fence=fence,
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        open_positions=open_positions,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        research_mode="real",
    )
    stages = dict(computed.stages_ns)
    stages["score"] = (started, clock.monotonic_ns())
    if item is None or observation is None:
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
            decision_option_book=computed.frame.option_book,
            decision_underlying_book=computed.frame.underlying_book,
            decision_request=computed.request,
            postcompute_contract_results=tuple(contract_results),
        )
    return PipelineResult(
        forecasts=item.forecasts,
        pricing_batch=item.pricing_batch,
        decision=decision,
        contract=item.contract,
        kronos=computed.kronos,
        chronos=computed.chronos,
        stages_ns=stages,
        forecast_published_utc_ns=item.forecast_published_utc_ns,
        pricing_published_utc_ns=item.pricing_published_utc_ns,
        decision_option_book=observation.option_book,
        decision_underlying_book=observation.underlying_book,
        decision_request=item.request,
        decision_observed_iv=observation.observed_iv,
        decision_iv_known=observation.observed_iv_known and observation.observed_iv is not None,
        postcompute_contract_results=tuple(contract_results),
    )


def score_fixture_postcompute(computed: PipelineCompute, *, fresh, forecasting, pricing, registry, fence, clock, fees, cash, settled_cash, daily_loss, open_positions, now_ns, now_mono_ns, published=None) -> PipelineResult:
    _ = published
    started = clock.monotonic_ns()
    decision, item, observation, _logs = score_with_fresh_observations(
        (computed,),
        fresh=fresh,
        forecasting=forecasting,
        pricing=pricing,
        registry=registry,
        fence=fence,
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        open_positions=open_positions,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        research_mode="fixture",
    )
    stages = dict(computed.stages_ns)
    stages["score"] = (started, clock.monotonic_ns())
    option = computed.frame.option_book if observation is None else observation.option_book
    underlying = computed.frame.underlying_book if observation is None else observation.underlying_book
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
        decision_option_book=option,
        decision_underlying_book=underlying,
        decision_request=computed.request,
        decision_observed_iv=None if observation is None else observation.observed_iv,
        decision_iv_known=observation is not None
        and observation.observed_iv_known
        and observation.observed_iv is not None,
    )


_ = replace
