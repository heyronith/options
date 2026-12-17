"""Start the local dashboard. Loopback only; defaults stay offline/mock."""

from __future__ import annotations

import os
from pathlib import Path

import uvicorn

from optionsbeta.config import load_config
from optionsbeta.core.clock import SystemClock
from optionsbeta.dashboard.api import create_app
from optionsbeta.dashboard.security import LOOPBACK_HOSTS, DashboardSecurity
from optionsbeta.execution.owner import FixtureRuntimeOwner
from optionsbeta.strategy.costs import VerifiedFeeSchedule


def main() -> None:
    config = load_config("config/system.yaml")
    dashboard = config.dashboard
    if dashboard.bind_host not in LOOPBACK_HOSTS:
        raise SystemExit("dashboard bind host must be loopback")
    if config.execution.live_trading_enabled or config.execution.order_submission_enabled:
        raise SystemExit("live or broker order submission is disabled")
    path = Path(config.storage.sqlite_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fees = VerifiedFeeSchedule(
        version="synthetic-fee-v1",
        per_contract_open="0.01",
        per_contract_close="0.01",
        synthetic=True,
    )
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

