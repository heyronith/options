"""Start the local dashboard. Loopback only; defaults stay offline/mock."""

from __future__ import annotations

import os
from pathlib import Path

import uvicorn

from optionsbeta.activation.inputs import InputsRejected, inputs_path_from_env, load_verified_inputs
from optionsbeta.activation.retention import evaluate_permissions, genuine_execution_permitted, retention_mode_from_env
from optionsbeta.activation.scope import load_frozen_shortlist, require_dated_scope
from optionsbeta.config import AppConfig, load_config
from optionsbeta.core.clock import ReplayClock, SystemClock
from optionsbeta.dashboard.api import create_app
from optionsbeta.dashboard.security import LOOPBACK_HOSTS, DashboardSecurity
from optionsbeta.execution.fixture_pipeline import default_fixture_frame
from optionsbeta.execution.owner import FixtureRuntimeOwner
from optionsbeta.execution.real_owner import RealRuntimeOwner
from optionsbeta.execution.real_source import (
    GATED_SOURCE,
    REAL_SOURCE,
    GatedTestMarketSource,
    SourceRejected,
    WebullReadOnlySource,
    gated_real_frame,
)
from optionsbeta.strategy.costs import VerifiedFeeSchedule

REAL_RUNTIME_ROOT = Path(".local/real-operator")
GATED_RUNTIME_ROOT = Path(".local/gated-operator")


def _gated_fees() -> VerifiedFeeSchedule:
    return VerifiedFeeSchedule(
        version="gated-test-fee-not-live-v1",
        per_contract_open="0.01",
        per_contract_close="0.01",
        synthetic=False,
    )


def main() -> None:
    config = load_config("config/system.yaml")
    dashboard = config.dashboard
    if dashboard.bind_host not in LOOPBACK_HOSTS:
        raise SystemExit("dashboard bind host must be loopback")
    if config.execution.live_trading_enabled or config.execution.order_submission_enabled:
        raise SystemExit("live or broker order submission is disabled")
    path = Path(config.storage.sqlite_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    real_path = REAL_RUNTIME_ROOT / "session.sqlite"
    gated_path = GATED_RUNTIME_ROOT / "session.sqlite"
    real_path.parent.mkdir(parents=True, exist_ok=True)
    gated_path.parent.mkdir(parents=True, exist_ok=True)
    fees = VerifiedFeeSchedule(
        version="synthetic-fee-v1",
        per_contract_open="0.01",
        per_contract_close="0.01",
        synthetic=True,
    )
    real_runtime = os.environ.get("OPTIONSBETA_REAL_RUNTIME") == "1"
    gated_runtime = os.environ.get("OPTIONSBETA_GATED_RUNTIME") == "1"
    fixture_runtime = os.environ.get("OPTIONSBETA_FIXTURE_RUNTIME") == "1"
    paper_session = os.environ.get("OPTIONSBETA_PAPER_SESSION") == "1"
    if real_runtime:
        if gated_runtime:
            owner = RealRuntimeOwner(
                gated_path,
                fees=_gated_fees(),
                config=config,
                paper_submission_enabled=True,
                shadow=False,
                clock=SystemClock(),
                clock_domain_id="gated-real-domain",
                load_models=os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1",
                pricing=config.pricing.model_copy(
                    update={
                        "enabled": True,
                        "risk_free_rate": "0.05",
                        "rate_assumption_version": "gated-test-rate-not-live-v1",
                        "dividend_assumption": "explicit_verified",
                        "dividend_schedule_kind": "continuous_yield",
                        "dividend_yield": "0",
                        "dividend_assumption_version": "gated-test-dividend-not-live-v1",
                    }
                ),
                forecasting=config.forecasting.model_copy(update={"enabled": True}),
                provenance_mode=GATED_SOURCE,
                source=GatedTestMarketSource(frames=(gated_real_frame(),)),
            )
            owner.start()
        else:
            try:
                inputs = load_verified_inputs(inputs_path_from_env() or None)
                shortlist = load_frozen_shortlist(os.environ.get("OPTIONSBETA_SHORTLIST_PATH"))
                require_dated_scope(
                    now_ns=SystemClock().utc_now_ns(),
                    shortlist=shortlist,
                )
            except (InputsRejected, Exception) as exc:
                raise SystemExit(f"real dashboard requires bound verified inputs and dated scope: {exc}") from exc
            permissions = evaluate_permissions(retention_mode=retention_mode_from_env())
            if not genuine_execution_permitted(permissions):
                raise SystemExit(permissions.limitation)
            source = WebullReadOnlySource(
                shortlist=shortlist,
                clock_domain_id="real-operator",
                context_bars=config.forecasting.context_bars,
            )
            try:
                source.connect(mode="paper_session" if paper_session else "read_only_preflight")
            except SourceRejected as exc:
                raise SystemExit(str(exc)) from exc
            owner = RealRuntimeOwner(
                real_path,
                fees=inputs.fees,
                config=config,
                paper_submission_enabled=paper_session,
                shadow=not paper_session,
                clock=SystemClock(),
                clock_domain_id="real-operator",
                load_models=os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS", "1" if paper_session else "0") == "1",
                pricing=inputs.pricing,
                forecasting=config.forecasting.model_copy(update={"enabled": True}),
                provenance_mode=REAL_SOURCE,
                retention_mode=retention_mode_from_env(),
                source=source,
            )
            owner.start()
    elif fixture_runtime:
        frame = default_fixture_frame()
        owner = FixtureRuntimeOwner(
            path,
            fees=fees,
            config=config,
            paper_submission_enabled=False,
            shadow=True,
            clock=ReplayClock(frame.request.cutoff_ns),
            clock_domain_id=frame.request.clock_domain,
            load_models=os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1",
        )
        owner.start()
        owner.ingest_default_frame()
    else:
        owner = FixtureRuntimeOwner(
            path,
            fees=fees,
            config=config,
            paper_submission_enabled=False,
            shadow=True,
            clock=SystemClock(),
            clock_domain_id="local-operator",
            load_models=False,
        )
        owner.start()
    serve_owner(owner, config=config)


def serve_owner(owner: FixtureRuntimeOwner, *, config: AppConfig) -> None:
    """Serve the loopback dashboard for an already-started owner; closes it on exit."""
    dashboard = config.dashboard
    if dashboard.bind_host not in LOOPBACK_HOSTS:
        owner.close()
        raise SystemExit("dashboard bind host must be loopback")
    security = DashboardSecurity(
        bind_host=dashboard.bind_host,
        bind_port=dashboard.bind_port,
        token=os.environ.get("OPTIONSBETA_DASHBOARD_TOKEN"),
    )
    app = create_app(owner, config=config, security=security, static_dir=Path("dashboard/dist"))
    try:
        uvicorn.run(app, host=dashboard.bind_host, port=dashboard.bind_port, log_level="info")
    finally:
        owner.close()


if __name__ == "__main__":
    main()
