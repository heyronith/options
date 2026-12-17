"""Start the local dashboard. Loopback only; defaults stay offline/mock."""

from __future__ import annotations

import os
import time
from pathlib import Path

import uvicorn

from optionsbeta.config import load_config
from optionsbeta.dashboard.api import create_app
from optionsbeta.dashboard.security import LOOPBACK_HOSTS, DashboardSecurity
from optionsbeta.execution.paper_loop import PaperLoop
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.risk.types import ClockSample, HealthSample
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.sqlite_store import SqliteOperationalStore
from optionsbeta.strategy.costs import VerifiedFeeSchedule


def _local_clock() -> ClockSample:
    return ClockSample(
        utc_ns=time.time_ns(),
        mono_ns=time.monotonic_ns(),
        clock_domain_id="local-operator",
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
    store = SqliteOperationalStore(
        path,
        fence=make_fence(path.with_suffix(".catalog.json")),
        budgets=StorageBudgets(),
    )
    store.open()
    fees = VerifiedFeeSchedule(
        version="synthetic-fee-v1",
        per_contract_open="0.01",
        per_contract_close="0.01",
        synthetic=True,
    )
    runtime = PaperRuntime(
        store,
        fees=fees,
        paper_submission_enabled=False,
        live_trading_enabled=False,
        committed_runtime=True,
    )
    runtime.recover()
    loop = PaperLoop(runtime, fees=fees, config=config, shadow=True)
    clock = _local_clock()
    loop.reconcile(
        clock,
        HealthSample(
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            ready=False,
            reasons=("authenticated market data is unavailable",),
        ),
    )
    security = DashboardSecurity(
        bind_host=dashboard.bind_host,
        bind_port=dashboard.bind_port,
        token=os.environ.get("OPTIONSBETA_DASHBOARD_TOKEN"),
    )
    app = create_app(loop, config=config, security=security, static_dir=Path("dashboard/dist"))
    try:
        uvicorn.run(app, host=dashboard.bind_host, port=dashboard.bind_port, log_level="info")
    finally:
        runtime.close()
        store.close()


if __name__ == "__main__":
    main()
