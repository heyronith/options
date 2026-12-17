"""Full-load digest-bound preflight: model/price/score/risk/paper with routing disabled.

Does not authorize live orders. Owner attestation under 7818703537 is the
internal permission basis for no-retention preflight — not independent
verification of Webull terms and not G1 evidence.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from optionsbeta.activation.retention import (
    AUTHORIZATION_BASIS,
    POLICY_AMENDMENT_ID,
    evaluate_permissions,
    genuine_execution_permitted,
)
from optionsbeta.activation.review import content_digest
from optionsbeta.config import AppConfig, ForecastingConfig, PricingConfig
from optionsbeta.core.clock import Clock
from optionsbeta.execution.fixture_pipeline import load_fixture_models, make_workers
from optionsbeta.execution.real_pipeline import RealFrame, run_real_pipeline
from optionsbeta.strategy.costs import VerifiedFeeSchedule


@dataclass(frozen=True, slots=True)
class FullPreflightResult:
    load_ok: bool
    health_ok: bool
    pipeline_ok: bool
    routing_disabled: bool
    context_bars: int
    shortlist_count: int
    decision_kind: str
    contract_id: str | None
    reasons: tuple[str, ...]
    digests: dict[str, str]
    authorization_basis: str | None
    policy_amendment: str
    live_routing: bool = False


def run_full_load_preflight(
    frame: RealFrame,
    *,
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    fees: VerifiedFeeSchedule,
    clock: Clock,
    config: AppConfig,
    shortlist: tuple[str, ...],
    models_root: Path | None = None,
    load_models: bool = True,
    cash: Decimal = Decimal("100.00"),
    attestation_path: str | None = None,
    git_head: str,
) -> FullPreflightResult:
    permissions = evaluate_permissions(attestation_path=attestation_path)
    if not genuine_execution_permitted(permissions):
        return FullPreflightResult(
            load_ok=False,
            health_ok=False,
            pipeline_ok=False,
            routing_disabled=True,
            context_bars=len(frame.request.candles),
            shortlist_count=len(shortlist),
            decision_kind="ABSTAIN",
            contract_id=None,
            reasons=(permissions.limitation,),
            digests={},
            authorization_basis=permissions.authorization_basis,
            policy_amendment=POLICY_AMENDMENT_ID,
        )
    if fees.synthetic:
        raise ValueError("fixture fee schedule cannot enter real preflight")
    if config.execution.order_submission_enabled or config.execution.live_trading_enabled:
        raise ValueError("live or broker order submission must remain disabled for preflight")
    context_bars = len(frame.request.candles)
    load_ok = context_bars >= forecasting.context_bars
    root = models_root if models_root is not None else Path.cwd()
    kronos = chronos = None
    if load_models:
        kronos, chronos = load_fixture_models(forecasting, models_root=root)
    fence, registry, worker, pricing_worker, published = make_workers(
        forecasting=forecasting,
        pricing=pricing,
        clock=clock,
        kronos=kronos,
        chronos=chronos,
    )
    now_ns = max(clock.utc_now_ns(), frame.request.cutoff_ns)
    now_mono_ns = clock.monotonic_ns()
    result = run_real_pipeline(
        frame,
        forecasting=forecasting,
        pricing=pricing,
        worker=worker,
        registry=registry,
        pricing_worker=pricing_worker,
        published=published,
        fence=fence,
        clock=clock,
        fees=fees,
        cash=cash,
        settled_cash=cash,
        daily_loss=Decimal("0"),
        open_positions=0,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
    )
    health_ok = load_ok and (bool(kronos or chronos) or not load_models)
    pipeline_ok = result.decision.kind.value in {"ABSTAIN", "NO_TRADE", "RESEARCH_PAPER_CANDIDATE"}
    digests = {
        "git_head": git_head,
        "shortlist_digest": content_digest({"shortlist": list(shortlist)}),
        "inputs_digest": content_digest(
            {
                "fee_version": fees.version,
                "rate_assumption_version": pricing.rate_assumption_version,
                "dividend_assumption_version": pricing.dividend_assumption_version,
            }
        ),
        "attestation_digest": content_digest(
            {
                "path": permissions.attestation.path if permissions.attestation else "",
                "policy_amendment": POLICY_AMENDMENT_ID,
                "authorization_basis": AUTHORIZATION_BASIS,
                "recorded_as": permissions.attestation.recorded_as if permissions.attestation else "",
            }
        ),
        "config_digest": content_digest(config.model_dump(mode="json")),
        "frame_digest": content_digest(
            {
                "request_id": frame.request.request_id,
                "contract_id": frame.contract.instrument_id,
                "context_bars": context_bars,
                "candidates": [item.contract.instrument_id for item in frame.cycle_candidates],
            }
        ),
        "decision_digest": content_digest(
            {
                "kind": result.decision.kind.value,
                "instrument_id": result.contract.instrument_id,
                "reasons": list(result.decision.reasons[:8]),
            }
        ),
    }
    return FullPreflightResult(
        load_ok=load_ok,
        health_ok=health_ok,
        pipeline_ok=pipeline_ok,
        routing_disabled=True,
        context_bars=context_bars,
        shortlist_count=len(shortlist),
        decision_kind=result.decision.kind.value,
        contract_id=result.contract.instrument_id,
        reasons=tuple(result.decision.reasons),
        digests=digests,
        authorization_basis=permissions.authorization_basis,
        policy_amendment=POLICY_AMENDMENT_ID,
        live_routing=False,
    )


def dump_full_preflight(result: FullPreflightResult) -> dict[str, object]:
    return {
        "load_ok": result.load_ok,
        "health_ok": result.health_ok,
        "pipeline_ok": result.pipeline_ok,
        "routing_disabled": result.routing_disabled,
        "context_bars": result.context_bars,
        "shortlist_count": result.shortlist_count,
        "decision_kind": result.decision_kind,
        "contract_id": result.contract_id,
        "reasons": list(result.reasons),
        "digests": result.digests,
        "authorization_basis": result.authorization_basis,
        "policy_amendment": result.policy_amendment,
        "live_routing": result.live_routing,
        "recorded_as": "full_load_preflight_routing_disabled",
    }


def write_full_preflight_json(path: Path, result: FullPreflightResult) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(dump_full_preflight(result), indent=2, sort_keys=True) + "\n", encoding="utf-8")
