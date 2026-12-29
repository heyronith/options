"""Strict full-load preflight: both models, five complete contracts, measured clocks.

Success requires healthy Kronos and Chronos, actual complete per-contract
forecast/pricing for the frozen shortlist (SHORTLIST_SIZE), scoring at a paired
end clock with routing disabled, and digests of actual file content. ABSTAIN
from missing evidence is not readiness success. Legitimate NO_TRADE after
complete marks is allowed. Does not authorize live orders.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path

from optionsbeta.activation.retention import (
    AUTHORIZATION_BASIS,
    POLICY_AMENDMENT_ID,
    evaluate_permissions,
    genuine_execution_permitted,
)
from optionsbeta.activation.review import content_digest
from optionsbeta.activation.risk_diagnostic import RiskDiagnostic
from optionsbeta.activation.scope import MAX_MONITORED_CONTRACTS, MIN_READY_FOR_ENTRY
from optionsbeta.config import AppConfig, ForecastingConfig, PricingConfig
from optionsbeta.core.clock import Clock
from optionsbeta.execution.fixture_pipeline import load_fixture_models, make_workers
from optionsbeta.execution.real_pipeline import (
    ContractCompute,
    RealFrame,
    compute_real_forecast_pricing,
    score_real_pipeline,
)
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import DecisionKind

MISSING_EVIDENCE_MARKERS = (
    "missing",
    "stale",
    "incomplete",
    "unavailable",
    "required",
    "iv is missing",
    "fee schedule cannot enter",
    "fixture fee",
    "no contract computes",
    "consumable crr",
    "complete operational forecast",
    "owner health",
    "not observationally fresh",
    "skew exceeds",
)


@dataclass(frozen=True, slots=True)
class FullPreflightResult:
    load_ok: bool
    health_ok: bool
    pipeline_ok: bool
    routing_disabled: bool
    context_bars: int
    shortlist_count: int
    completed_contracts: int
    decision_kind: str
    contract_id: str | None
    reasons: tuple[str, ...]
    digests: dict[str, str]
    authorization_basis: str | None
    policy_amendment: str
    measurements: dict[str, object]
    abstention_class: str
    live_routing: bool = False

    @property
    def success(self) -> bool:
        return (
            self.load_ok
            and self.health_ok
            and self.pipeline_ok
            and self.routing_disabled
            and not self.live_routing
            and self.completed_contracts >= MIN_READY_FOR_ENTRY
            and self.completed_contracts == self.shortlist_count
            and self.shortlist_count <= MAX_MONITORED_CONTRACTS
            and self.abstention_class in {"legitimate_no_trade", "paper_candidate"}
        )


def file_content_digest(path: str | Path | None) -> str:
    if path is None or str(path).strip() == "":
        return ""
    file_path = Path(path)
    if not file_path.is_file():
        return ""
    return content_digest(file_path.read_text(encoding="utf-8"))


def _missing_evidence(reasons: tuple[str, ...]) -> bool:
    lowered = " | ".join(reasons).lower()
    return any(marker in lowered for marker in MISSING_EVIDENCE_MARKERS)


def _contract_complete(
    item: ContractCompute,
    *,
    now_ns: int,
    now_mono_ns: int,
    fees: VerifiedFeeSchedule,
    compute_age_limit_ns: int = 2_000_000_000,
) -> bool:
    if item.pricing_batch is None or not item.forecasts:
        return False
    if item.forecast_published_utc_ns is None or item.pricing_published_utc_ns is None:
        return False
    if item.abstain_reasons:
        return False
    if not item.clock_ok:
        return False
    if fees.synthetic:
        return False
    if now_ns - item.request.cutoff_ns < 0 or now_mono_ns - item.request.mono_ns < 0:
        return False
    if now_ns - item.request.cutoff_ns > compute_age_limit_ns:
        return False
    if now_mono_ns - item.request.mono_ns > compute_age_limit_ns:
        return False
    batch = item.pricing_batch
    if not batch.valid or not batch.comparisons:
        return False
    return True


def warm_models(
    forecasting: ForecastingConfig,
    *,
    models_root: Path,
    load_models: bool = True,
) -> tuple[object | None, object | None, tuple[str, ...]]:
    if not load_models:
        return None, None, ("models were not requested for this preflight",)
    kronos, chronos = load_fixture_models(forecasting, models_root=models_root)
    reasons: list[str] = []
    if kronos is None:
        reasons.append("Kronos model failed to load")
    if chronos is None:
        reasons.append("Chronos model failed to load")
    return kronos, chronos, tuple(reasons)


def filter_frame_to_ready(frame: RealFrame, ready_ids: tuple[str, ...]) -> RealFrame:
    """Rebuild frame so primary + cycle_candidates are exactly ``ready_ids`` in order."""
    from dataclasses import replace

    if not ready_ids or len(set(ready_ids)) != len(ready_ids):
        raise ValueError("ready set must be nonempty unique identities")
    by_id = {
        item.contract.instrument_id: item
        for item in (frame, *frame.cycle_candidates)
    }
    missing = [item for item in ready_ids if item not in by_id]
    if missing:
        raise ValueError(f"frame missing ready contracts: {missing}")
    extras = set(by_id) - set(ready_ids)
    if extras:
        # Allowed in the raw sample; filtered out of the cycle frame.
        pass
    ordered = [by_id[item] for item in ready_ids]
    primary = ordered[0]
    return replace(primary, cycle_candidates=tuple(ordered[1:]))


def frame_capture_epoch(source: object, frame: object) -> tuple[object, ...] | None:
    """Return the full membership and continuity epoch recorded for this capture."""
    epochs = getattr(source, "_frame_epochs", None)
    if not isinstance(epochs, dict) or frame is None:
        return None
    recorded = epochs.get(id(frame))
    if recorded is None or recorded[0] is not frame:
        return None
    return tuple(recorded[1])


def remember_filtered_epoch(source: object, original: object, filtered: object) -> None:
    epoch = frame_capture_epoch(source, original)
    epochs = getattr(source, "_frame_epochs", None)
    if epoch is not None and isinstance(epochs, dict) and filtered is not None:
        epochs[id(filtered)] = (filtered, epoch)


def run_full_load_preflight(
    frame: RealFrame,
    *,
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    fees: VerifiedFeeSchedule,
    clock: Clock,
    config: AppConfig,
    shortlist: tuple[str, ...],
    membership_shortlist: tuple[str, ...] | None = None,
    models_root: Path | None = None,
    load_models: bool = True,
    cash: Decimal = Decimal("100.00"),
    attestation_path: str | None = None,
    inputs_path: str | None = None,
    git_head: str,
    kronos: object | None = None,
    chronos: object | None = None,
    models_already_warm: bool = False,
    risk_diagnostic: RiskDiagnostic | None = None,
    refresh_frame=None,
) -> FullPreflightResult:
    wall_start = time.perf_counter_ns()
    from optionsbeta.core.decision_timing import computation_age_limit_ms, separated_compute

    budget = config.session.decision_compute_budget_ms
    if budget is not None:
        forecasting = forecasting.model_copy(update={"decision_compute_budget_ms": budget})
        pricing = pricing.model_copy(update={"decision_compute_budget_ms": budget})
    separated = separated_compute(forecasting) and separated_compute(pricing)
    permissions = evaluate_permissions(attestation_path=attestation_path)
    empty_measurements: dict[str, object] = {
        "models_warmed_before_sample": models_already_warm,
        "routing_disabled": True,
        "live_routing": False,
    }
    if not genuine_execution_permitted(permissions):
        return FullPreflightResult(
            load_ok=False,
            health_ok=False,
            pipeline_ok=False,
            routing_disabled=True,
            context_bars=len(frame.request.candles),
            shortlist_count=len(shortlist),
            completed_contracts=0,
            decision_kind="ABSTAIN",
            contract_id=None,
            reasons=(permissions.limitation,),
            digests={},
            authorization_basis=permissions.authorization_basis,
            policy_amendment=POLICY_AMENDMENT_ID,
            measurements=empty_measurements,
            abstention_class="missing_evidence",
        )
    if fees.synthetic:
        raise ValueError("fixture fee schedule cannot enter real preflight")
    if config.execution.order_submission_enabled or config.execution.live_trading_enabled:
        raise ValueError("live or broker order submission must remain disabled for preflight")
    if (
        len(shortlist) < MIN_READY_FOR_ENTRY
        or len(shortlist) > MAX_MONITORED_CONTRACTS
        or len(set(shortlist)) != len(shortlist)
    ):
        return FullPreflightResult(
            load_ok=False,
            health_ok=False,
            pipeline_ok=False,
            routing_disabled=True,
            context_bars=len(frame.request.candles),
            shortlist_count=len(shortlist),
            completed_contracts=0,
            decision_kind="ABSTAIN",
            contract_id=None,
            reasons=(
                f"monitored membership must contain {MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS}"
                " unique contracts for full-load preflight",
            ),
            digests={},
            authorization_basis=permissions.authorization_basis,
            policy_amendment=POLICY_AMENDMENT_ID,
            measurements=empty_measurements,
            abstention_class="missing_evidence",
        )

    context_bars = len(frame.request.candles)
    load_ok = context_bars >= forecasting.context_bars
    root = models_root if models_root is not None else Path.cwd()
    model_reasons: tuple[str, ...] = ()
    if kronos is None and chronos is None:
        kronos, chronos, model_reasons = warm_models(forecasting, models_root=root, load_models=load_models)
    else:
        if kronos is None:
            model_reasons = (*model_reasons, "Kronos model failed to load")
        if chronos is None:
            model_reasons = (*model_reasons, "Chronos model failed to load")
    health_ok = load_ok and kronos is not None and chronos is not None and not model_reasons
    fence, registry, worker, pricing_worker, published = make_workers(
        forecasting=forecasting,
        pricing=pricing,
        clock=clock,
        kronos=kronos,  # type: ignore[arg-type]
        chronos=chronos,  # type: ignore[arg-type]
    )

    if separated:
        # Actual admission clock. A cutoff ahead of admission is checked below
        # against the clock-uncertainty bound, and is not used to restamp the clock.
        sample_utc_ns = clock.utc_now_ns()
    else:
        sample_utc_ns = max(clock.utc_now_ns(), frame.request.cutoff_ns)
    sample_mono_ns = clock.monotonic_ns()
    admission_mono_ns = sample_mono_ns
    admission_utc_ns = sample_utc_ns
    compute_started = time.perf_counter_ns()
    computed = compute_real_forecast_pricing(
        frame,
        forecasting=forecasting,
        pricing=pricing,
        worker=worker,
        registry=registry,
        pricing_worker=pricing_worker,
        fence=fence,
        clock=clock,
        now_ns=sample_utc_ns,
        now_mono_ns=sample_mono_ns,
        clock_domain_id=frame.request.clock_domain,
        input_clock_ns=sample_utc_ns if separated else None,
    )
    compute_ended = time.perf_counter_ns()
    # Paired end clock after compute, before score — observational freshness at decision time.
    if separated:
        end_utc_ns = clock.utc_now_ns()
    else:
        end_utc_ns = max(clock.utc_now_ns(), sample_utc_ns)
    end_mono_ns = clock.monotonic_ns()
    score_started = time.perf_counter_ns()
    refresh_reasons: list[str] = []
    fresh_frame = None
    capture_meta = None
    if separated:
        from optionsbeta.execution.postcompute import FreshObservation, score_real_postcompute
        from optionsbeta.core.decision_timing import input_age_reason, paired_budget_exceeded

        refresh_started_mono = clock.monotonic_ns()
        capture_meta = None
        if refresh_frame is None:
            refresh_reasons.append("fresh post-compute quote capture is unavailable")
        else:
            try:
                import inspect

                params = inspect.signature(refresh_frame).parameters
                accepts_kwargs = any(item.kind == inspect.Parameter.VAR_KEYWORD for item in params.values())
                kwargs = {}
                if accepts_kwargs or "admission_mono_ns" in params:
                    kwargs = {
                        "admission_mono_ns": admission_mono_ns,
                        "admission_utc_ns": admission_utc_ns,
                        "clock": clock,
                    }
                refreshed = refresh_frame(**kwargs) if kwargs else refresh_frame()
            except Exception as exc:
                refresh_reasons.append(f"fresh post-compute quote capture failed: {type(exc).__name__}")
                refreshed = None
            from optionsbeta.execution.postcompute_capture import PostcomputeCapture

            if isinstance(refreshed, PostcomputeCapture):
                capture_meta = refreshed
                fresh_frame = refreshed.frame
                refresh_reasons.extend(refreshed.reasons)
            else:
                fresh_frame = refreshed
        fresh: dict[str, FreshObservation] = {}
        if fresh_frame is not None:
            original_members = [item.contract.instrument_id for item in (frame, *frame.cycle_candidates)]
            original_ids = set(original_members)
            refreshed_ids = {item.contract.instrument_id for item in (fresh_frame, *fresh_frame.cycle_candidates)}
            if (
                refreshed_ids != original_ids
                or len(original_ids) != len(original_members)
                or len(refreshed_ids) != len((fresh_frame, *fresh_frame.cycle_candidates))
            ):
                refresh_reasons.append(
                    "post-compute capture membership does not match the full admitted membership"
                )
            for original in (frame, *frame.cycle_candidates):
                refreshed = next(
                    (
                        item
                        for item in (fresh_frame, *fresh_frame.cycle_candidates)
                        if item.contract.instrument_id == original.contract.instrument_id
                    ),
                    None,
                )
                if refreshed is None:
                    continue
                # State generation and revision can advance with new observations.
                # Stream generation, health epoch, run, and clock domain identify continuity.
                if (
                    refreshed.request.stream_generation != original.request.stream_generation
                    or refreshed.request.health_epoch != original.request.health_epoch
                    or refreshed.request.run_id != original.request.run_id
                    or refreshed.request.clock_domain != original.request.clock_domain
                ):
                    refresh_reasons.append("post-compute series continuity or membership epoch changed")
            for item in (fresh_frame, *fresh_frame.cycle_candidates):
                fresh[item.contract.instrument_id] = FreshObservation(
                    contract=item.contract,
                    option_book=item.option_book,
                    underlying_book=item.underlying_book,
                    observed_iv=item.observed_iv,
                    observed_iv_known=True,
                )
        end_utc_ns = clock.utc_now_ns()
        end_mono_ns = clock.monotonic_ns()
        from optionsbeta.core.decision_timing import CLOCK_UNCERTAINTY_MS

        for item in (frame, *frame.cycle_candidates):
            if item.request.cutoff_ns > admission_utc_ns + CLOCK_UNCERTAINTY_MS * 1_000_000:
                refresh_reasons.append("immutable decision cutoff is after admission beyond clock uncertainty")
            for book in (item.option_book, item.underlying_book):
                reason = input_age_reason(book, capture_ns=admission_utc_ns)
                if reason is not None:
                    refresh_reasons.append(reason)
        budget_reason = paired_budget_exceeded(
            admission_mono_ns=admission_mono_ns,
            admission_utc_ns=admission_utc_ns,
            now_mono_ns=end_mono_ns,
            now_utc_ns=end_utc_ns,
        )
        if budget_reason is not None:
            refresh_reasons.append(budget_reason)
        result = score_real_postcompute(
            computed,
            fresh=fresh,
            forecasting=forecasting,
            pricing=pricing,
            registry=registry,
            fence=fence,
            clock=clock,
            fees=fees,
            cash=cash,
            settled_cash=cash,
            daily_loss=Decimal("0"),
            open_positions=0,
            now_ns=end_utc_ns,
            now_mono_ns=end_mono_ns,
            require_captured_observation=True,
        )
        final_clock_utc = clock.utc_now_ns()
        final_clock_mono = clock.monotonic_ns()
        budget_reason = paired_budget_exceeded(
            admission_mono_ns=admission_mono_ns,
            admission_utc_ns=admission_utc_ns,
            now_mono_ns=final_clock_mono,
            now_utc_ns=final_clock_utc,
        )
        if budget_reason is not None:
            refresh_reasons.append(budget_reason)
        refresh_ended_mono = final_clock_mono
    else:
        final_clock_utc = end_utc_ns
        final_clock_mono = end_mono_ns
        result = score_real_pipeline(
            computed,
            forecasting=forecasting,
            pricing=pricing,
            registry=registry,
            published=published,
            fence=fence,
            clock=clock,
            fees=fees,
            cash=cash,
            settled_cash=cash,
            daily_loss=Decimal("0"),
            open_positions=0,
            now_ns=end_utc_ns,
            now_mono_ns=end_mono_ns,
        )
    score_ended = time.perf_counter_ns()
    if separated and refresh_reasons:
        from optionsbeta.strategy.types import ResearchDecision

        result = replace(
            result,
            decision=ResearchDecision(
                kind="ABSTAIN",
                reasons=tuple(dict.fromkeys(refresh_reasons)),
                clock_domain_id=result.decision.clock_domain_id,
            ),
        )

    observed_ids = tuple(
        item.contract.instrument_id for item in (computed.frame, *computed.frame.cycle_candidates)
    )
    # Prefer contract_computes identities when present.
    if computed.contract_computes:
        observed_ids = tuple(item.contract.instrument_id for item in computed.contract_computes)
    shortlist_set = set(shortlist)
    observed_set = set(observed_ids)
    complete_items = [
        item
        for item in (computed.contract_computes or ())
        if item.contract.instrument_id in shortlist_set
        and _contract_complete(
            item,
            now_ns=final_clock_utc if separated else end_utc_ns,
            now_mono_ns=final_clock_mono if separated else end_mono_ns,
            fees=fees,
            compute_age_limit_ns=computation_age_limit_ms(forecasting) * 1_000_000,
        )
    ]
    postcompute_results = {
        str(record["contract_id"]): record for record in result.postcompute_contract_results
    }
    if separated:
        complete_items = [
            item
            for item in complete_items
            if bool(postcompute_results.get(item.contract.instrument_id, {}).get("valid"))
        ]
    completed_contracts = len({item.contract.instrument_id for item in complete_items})
    input_change_only = (
        separated
        and bool(shortlist_set)
        and all(
            bool(postcompute_results.get(contract_id, {}).get("input_change_veto"))
            or postcompute_results.get(contract_id, {}).get("decision_kind") == DecisionKind.NO_TRADE.value
            for contract_id in shortlist_set
        )
        and any(
            bool(postcompute_results.get(contract_id, {}).get("input_change_veto"))
            for contract_id in shortlist_set
        )
    )
    membership_n = len(shortlist_set)
    coverage_ok = shortlist_set == observed_set and len(observed_set) == membership_n
    shortlist_complete = completed_contracts == membership_n and coverage_ok and membership_n >= MIN_READY_FOR_ENTRY

    decision_kind = result.decision.kind.value
    reasons = tuple(result.decision.reasons) + model_reasons
    if not coverage_ok:
        reasons = reasons + (
            "observed contracts do not match the admitted monitored membership for this cycle",
        )
    if completed_contracts != membership_n:
        reasons = reasons + (
            "complete healthy per-contract forecast/pricing required for all admitted contracts;"
            f" completed={completed_contracts}/{membership_n}",
        )

    per_contract_missing = separated and any(
        not bool(postcompute_results.get(contract_id, {}).get("valid")) for contract_id in shortlist_set
    )
    if separated and refresh_reasons:
        per_contract_missing = True
    if input_change_only and shortlist_complete and not refresh_reasons and decision_kind == DecisionKind.ABSTAIN.value:
        abstention_class = "legitimate_no_trade"
        pipeline_ok = True
        decision_kind = DecisionKind.NO_TRADE.value
    elif (
        not shortlist_complete
        or per_contract_missing
        or _missing_evidence(reasons)
        or decision_kind == DecisionKind.ABSTAIN.value
    ):
        abstention_class = "missing_evidence"
        pipeline_ok = False
    elif decision_kind == DecisionKind.RESEARCH_PAPER_CANDIDATE.value:
        abstention_class = "paper_candidate"
        pipeline_ok = True
    elif decision_kind == DecisionKind.NO_TRADE.value:
        abstention_class = "legitimate_no_trade"
        pipeline_ok = True
    else:
        abstention_class = "missing_evidence"
        pipeline_ok = False

    attestation_file = permissions.attestation.path if permissions.attestation else (attestation_path or "")
    membership = membership_shortlist if membership_shortlist is not None else shortlist
    def _book_identity(book) -> dict[str, object]:
        # Content identity: a new HTTP retrieval of unchanged BBO + quote_time is a reobservation.
        return {
            "instrument_id": book.instrument_id,
            "liquidity_identity": list(book.liquidity_identity()),
        }

    arrival_parts = []
    for item in (frame, *frame.cycle_candidates):
        arrival_parts.append(
            {
                "contract_id": item.contract.instrument_id,
                "option": _book_identity(item.option_book),
                "underlying": _book_identity(item.underlying_book),
                "generation": item.request.generation,
                "health_epoch": item.request.health_epoch,
            }
        )
    arrival_digest = content_digest(
        {
            "observations": arrival_parts,
            "contract_ids": list(observed_ids),
        }
    )
    digests = {
        "git_head": git_head,
        # Handoff digest binds the FULL frozen membership, not the cycle ready subset.
        "shortlist_digest": content_digest({"shortlist": list(membership)}),
        "ready_set_digest": content_digest({"ready": list(shortlist)}),
        "arrival_digest": arrival_digest,
        "epoch_digest": content_digest(
            {
                "epochs": [
                    {
                        "contract_id": item.contract.instrument_id,
                    }
                    for item in (frame, *frame.cycle_candidates)
                ],
                "membership": list(membership),
            }
        ),
        "inputs_digest": file_content_digest(inputs_path),
        "attestation_digest": file_content_digest(attestation_file),
        "config_digest": content_digest(config.model_dump(mode="json")),
        "frame_digest": content_digest(
            {
                "request_id": frame.request.request_id,
                "contract_ids": list(observed_ids),
                "context_bars": context_bars,
                "source_kind": frame.source_kind,
            }
        ),
        "decision_digest": content_digest(
            {
                "kind": decision_kind,
                "instrument_id": result.contract.instrument_id,
                "completed_contracts": completed_contracts,
                "abstention_class": abstention_class,
                "reasons": list(reasons[:12]),
            }
        ),
    }
    measurements: dict[str, object] = {
        "models_warmed_before_sample": models_already_warm,
        "kronos_loaded": kronos is not None,
        "chronos_loaded": chronos is not None,
        "sample_utc_ns": sample_utc_ns,
        "end_utc_ns": end_utc_ns,
        "end_mono_ns": end_mono_ns,
        "compute_latency_ns": compute_ended - compute_started,
        "score_latency_ns": score_ended - score_started,
        "wall_latency_ns": time.perf_counter_ns() - wall_start,
        "stages_ns": {key: list(value) for key, value in result.stages_ns.items()},
        "observed_contract_ids": list(observed_ids),
        "completed_contract_ids": [item.contract.instrument_id for item in complete_items],
        "membership_shortlist": list(membership),
        "ready_set": list(shortlist),
        "arrival_digest": arrival_digest,
        "routing_disabled": True,
        "live_routing": False,
        # Scoring assumes a flat book; that is not an exercise of risk/OMS gates.
        "risk_scored_with_flat_book_assumption": True,
        "risk_exercised": bool(risk_diagnostic is not None and risk_diagnostic.exercised),
        "risk_diagnostic": None if risk_diagnostic is None else risk_diagnostic.dump(),
        "underlying_reuses": computed.underlying_reuses,
        "open_positions": 0,
        "separated_compute_budget": separated,
        "decision_compute_budget_ms": budget,
        "observation_freshness_ms": 2000,
        "input_age_at_admission_ms": [
            {
                "contract_id": item.contract.instrument_id,
                "option_ms": (admission_utc_ns - (item.option_book.request_ns if item.option_book.request_ns is not None else item.option_book.receipt_ns)) / 1_000_000,
                "underlying_ms": (admission_utc_ns - (item.underlying_book.request_ns if item.underlying_book.request_ns is not None else item.underlying_book.receipt_ns)) / 1_000_000,
            }
            for item in (frame, *frame.cycle_candidates)
        ],
        "compute_and_queue_ms": (compute_ended - compute_started) / 1_000_000,
        "admission_to_validation_mono_ms": (final_clock_mono - admission_mono_ns) / 1_000_000,
        "final_utc_ns": final_clock_utc,
        "final_mono_ns": final_clock_mono,
        "postcompute_contract_results": [dict(record) for record in result.postcompute_contract_results],
        "postcompute_refresh_revalidation_ms": (
            (refresh_ended_mono - refresh_started_mono) / 1_000_000 if separated else None
        ),
        "admission_book_age_ms": [
            {
                "option_ms": (admission_utc_ns - (item.option_book.request_ns if item.option_book.request_ns is not None else item.option_book.receipt_ns)) / 1_000_000,
                "underlying_ms": (admission_utc_ns - (item.underlying_book.request_ns if item.underlying_book.request_ns is not None else item.underlying_book.receipt_ns)) / 1_000_000,
            }
            for item in (frame, *frame.cycle_candidates)
        ],
        "refreshed_book_age_ms": None
        if capture_meta is None or not capture_meta.refreshed
        else [
            {"option_ms": option_ms, "underlying_ms": underlying_ms}
            for option_ms, underlying_ms in zip(
                capture_meta.refreshed_option_age_ms, capture_meta.refreshed_underlying_age_ms, strict=True
            )
        ],
        "postcompute_capture_attempts": None if capture_meta is None else capture_meta.attempts,
        "postcompute_capture_wait_ms": None if capture_meta is None else capture_meta.wait_ms,
        "postcompute_refresh_version": None
        if capture_meta is None
        else __import__("optionsbeta.execution.postcompute_capture", fromlist=["POSTCOMPUTE_REFRESH_VERSION"]).POSTCOMPUTE_REFRESH_VERSION,
        "postcompute_quote_age_ms": (
            None
            if (
                not separated
                or result.decision_option_book is None
                or not all(bool(record.get("captured")) for record in result.postcompute_contract_results)
            )
            else (
                final_clock_utc
                - (
                    result.decision_option_book.request_ns
                    if result.decision_option_book.request_ns is not None
                    else result.decision_option_book.receipt_ns
                )
            )
            / 1_000_000
        ),
        "submit_time_quote_age_ms": None,
        "submission": "preflight is routing-disabled; submission-time age is measured by the paper owner",
        "postcompute_refresh_reasons": refresh_reasons,
    }
    publication = FullPreflightResult(
        load_ok=load_ok,
        health_ok=health_ok,
        pipeline_ok=pipeline_ok,
        routing_disabled=True,
        context_bars=context_bars,
        shortlist_count=len(shortlist),
        completed_contracts=completed_contracts,
        decision_kind=decision_kind,
        contract_id=result.contract.instrument_id,
        reasons=tuple(dict.fromkeys(reasons)),
        digests=digests,
        authorization_basis=permissions.authorization_basis,
        policy_amendment=POLICY_AMENDMENT_ID,
        measurements=measurements,
        abstention_class=abstention_class,
        live_routing=False,
    )
    if separated:
        from optionsbeta.core.decision_timing import paired_budget_exceeded

        publication_utc_ns = clock.utc_now_ns()
        publication_mono_ns = clock.monotonic_ns()
        measurements["publication_utc_ns"] = publication_utc_ns
        measurements["publication_mono_ns"] = publication_mono_ns
        measurements["admission_to_publication_mono_ms"] = (
            publication_mono_ns - admission_mono_ns
        ) / 1_000_000
        captured_all = bool(result.postcompute_contract_results) and all(
            bool(record.get("captured")) for record in result.postcompute_contract_results
        )
        if result.decision_option_book is not None and captured_all:
            option_book = result.decision_option_book
            measurements["postcompute_quote_age_ms"] = (
                publication_utc_ns
                - (option_book.request_ns if option_book.request_ns is not None else option_book.receipt_ns)
            ) / 1_000_000
        elif separated:
            measurements["postcompute_quote_age_ms"] = None
        publication_budget = paired_budget_exceeded(
            admission_mono_ns=admission_mono_ns,
            admission_utc_ns=admission_utc_ns,
            now_mono_ns=publication_mono_ns,
            now_utc_ns=publication_utc_ns,
        )
        if publication_budget is not None:
            measurements["postcompute_refresh_reasons"] = [*refresh_reasons, publication_budget]
            publication = replace(
                publication,
                pipeline_ok=False,
                decision_kind=DecisionKind.ABSTAIN.value,
                abstention_class="missing_evidence",
                reasons=tuple(dict.fromkeys((*publication.reasons, publication_budget))),
            )
    return publication


def dump_full_preflight(result: FullPreflightResult) -> dict[str, object]:
    return {
        "success": result.success,
        "load_ok": result.load_ok,
        "health_ok": result.health_ok,
        "pipeline_ok": result.pipeline_ok,
        "routing_disabled": result.routing_disabled,
        "context_bars": result.context_bars,
        "shortlist_count": result.shortlist_count,
        "completed_contracts": result.completed_contracts,
        "decision_kind": result.decision_kind,
        "contract_id": result.contract_id,
        "reasons": list(result.reasons),
        "digests": result.digests,
        "authorization_basis": result.authorization_basis,
        "policy_amendment": result.policy_amendment,
        "measurements": result.measurements,
        "abstention_class": result.abstention_class,
        "live_routing": result.live_routing,
        "recorded_as": "full_load_preflight_routing_disabled_strict",
    }


# Distinct valid full-pipeline cycles; independent of monitored membership size.
SUSTAINED_BATCHES_REQUIRED = 5


def _percentile(values: list[int], q: float) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(q * (len(ordered) - 1)))))
    return ordered[index]


def _reason_category(reason: str) -> str:
    lowered = reason.lower()
    for marker in MISSING_EVIDENCE_MARKERS:
        if marker in lowered:
            return marker
    return "other"


@dataclass(frozen=True, slots=True)
class SustainedPreflight:
    """Aggregate of consecutive strict batches. Carries no raw market values."""

    batches: tuple[FullPreflightResult, ...]
    required_batches: int = SUSTAINED_BATCHES_REQUIRED
    max_backlog: int = 0

    @property
    def complete_valid_batches(self) -> int:
        return sum(1 for item in self.batches if item.success)

    @property
    def distinct_arrival_digests(self) -> tuple[str, ...]:
        seen: list[str] = []
        for item in self.batches:
            if not item.success:
                continue
            digest = str(item.digests.get("arrival_digest") or item.measurements.get("arrival_digest") or "")
            if digest and digest not in seen:
                seen.append(digest)
        return tuple(seen)

    @property
    def success(self) -> bool:
        return (
            len(self.batches) == self.required_batches
            and self.complete_valid_batches == self.required_batches
            and len(self.distinct_arrival_digests) == self.required_batches
            and self.max_backlog <= 1
        )

    def metrics(self) -> dict[str, object]:
        latencies = [
            int(item.measurements["wall_latency_ns"])
            for item in self.batches
            if isinstance(item.measurements.get("wall_latency_ns"), int)
        ]
        abstention: dict[str, int] = {}
        decisions: dict[str, int] = {}
        categories: dict[str, int] = {}
        for item in self.batches:
            abstention[item.abstention_class] = abstention.get(item.abstention_class, 0) + 1
            decisions[item.decision_kind] = decisions.get(item.decision_kind, 0) + 1
            for reason in item.reasons:
                key = _reason_category(reason)
                categories[key] = categories.get(key, 0) + 1
        return {
            "sample_size": len(self.batches),
            "required_batches": self.required_batches,
            "complete_valid_batches": self.complete_valid_batches,
            "distinct_arrival_digests": len(self.distinct_arrival_digests),
            "wall_latency_ns": {
                "p50": _percentile(latencies, 0.50),
                "p95": _percentile(latencies, 0.95),
                "p99": _percentile(latencies, 0.99),
                "max": max(latencies) if latencies else None,
            },
            "max_backlog": self.max_backlog,
            "abstention_class_counts": abstention,
            "decision_kind_counts": decisions,
            "reason_category_counts": categories,
        }


def write_full_preflight_json(path: Path, result: FullPreflightResult) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(dump_full_preflight(result), indent=2, sort_keys=True) + "\n", encoding="utf-8")
