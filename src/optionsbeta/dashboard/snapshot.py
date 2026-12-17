"""Immutable dashboard snapshot derived from backend authority."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.config import AppConfig
from optionsbeta.execution.paper_loop import PaperLoop
from optionsbeta.risk.exposure_limits import remaining_trade_budget
from optionsbeta.risk.types import SupervisorState

FRESH_NS = 2_000_000_000


def build_snapshot(
    loop: PaperLoop,
    *,
    config: AppConfig,
    dashboard_connected: bool,
    websocket_connected: bool | None = None,
    owner=None,
    snapshot_version: int | None = None,
    heartbeat: bool = False,
    snapshot_age_ns: int | None = None,
) -> dict[str, object]:
    runtime = loop.runtime
    snap = runtime.snapshot()
    ledger = runtime.ledger
    supervisor = runtime.supervisor.state
    reasons = list(runtime.supervisor.reasons)
    health_fields = tuple(loop.health.matrix())
    required_missing = [
        field.field_id
        for field in health_fields
        if field.required and not field.available
    ]
    engine_ready_states = {SupervisorState.READY, SupervisorState.TRADING}
    if supervisor is SupervisorState.HALTED:
        engine_readiness = "HALTED"
    elif (
        runtime.reconciled
        and runtime.health_ok
        and runtime.started
        and supervisor in engine_ready_states
    ):
        engine_readiness = "READY"
    else:
        engine_readiness = "NOT_READY"
        if not runtime.started:
            reasons.append("trading start latch is off")
        if required_missing:
            reasons.append("required health fields unavailable: " + ",".join(required_missing[:8]))
    fixture_admitted = owner is not None and owner.last_frame is not None
    fixture_readiness = "READY" if fixture_admitted and runtime.health_ok else "NOT_READY"
    paper_readiness = "READY" if runtime.paper_submission_enabled and runtime.started else "NOT_READY"
    if not runtime.paper_submission_enabled:
        reasons.append("paper routing is disabled")
    stale = snapshot_age_ns is not None and snapshot_age_ns > FRESH_NS
    if stale:
        reasons.append("dashboard snapshot is stale")
    if not dashboard_connected:
        readiness = "NOT_READY"
        reasons.append("dashboard snapshot may be stale or disconnected")
    elif stale or paper_readiness != "READY" or engine_readiness != "READY":
        readiness = "NOT_READY"
    else:
        readiness = "READY"
    allocated = runtime.config.allocated_capital
    trade_pct = _pct(runtime.config.max_risk_per_trade, allocated)
    daily_pct = _pct(runtime.config.max_daily_loss, allocated)
    remaining = remaining_trade_budget(runtime.config, ledger)
    open_qty = runtime.positions.open_quantity()
    unrealized: str | None
    if open_qty > 0 and not runtime.mark_available:
        unrealized = None
    else:
        unrealized = format(ledger.unrealized_pnl, "f")
    unresolved = [
        instrument_id
        for instrument_id, position in runtime.positions.positions.items()
        if position.unresolved and position.quantity > 0
    ]
    ws_connected = dashboard_connected if websocket_connected is None else websocket_connected
    snapshot_utc = None if loop.last_clock is None else loop.last_clock.utc_ns
    return {
        "snapshot_utc_ns": snapshot_utc,
        "snapshot_version": snapshot_version,
        "heartbeat": heartbeat,
        "snapshot_age_ns": snapshot_age_ns,
        "mode": config.system.mode.value,
        "broker": config.broker.provider.value,
        "paper_routing": "simulated_paper" if runtime.paper_submission_enabled else "disabled",
        "live_routing": False,
        "supervisor": supervisor.value,
        "readiness": readiness,
        "engine_readiness": engine_readiness,
        "fixture_readiness": fixture_readiness,
        "paper_readiness": paper_readiness,
        "blocking_reasons": reasons,
        "dashboard_connected": dashboard_connected,
        "websocket_connected": ws_connected,
        "engine_continues_without_dashboard": True,
        "identities": loop.identities(),
        "session": {
            "version": runtime.config.version,
            "allocated_capital": format(allocated, "f"),
            "max_risk_per_trade": format(runtime.config.max_risk_per_trade, "f"),
            "max_risk_per_trade_pct": trade_pct,
            "max_daily_loss": format(runtime.config.max_daily_loss, "f"),
            "max_daily_loss_pct": daily_pct,
            "daily_net_realized_profit_target": None
            if runtime.config.daily_net_realized_profit_target is None
            else format(runtime.config.daily_net_realized_profit_target, "f"),
            "profit_target_blocks_entries": (
                runtime.config.daily_net_realized_profit_target is not None
                and ledger.daily_realized() >= runtime.config.daily_net_realized_profit_target
            ),
            "started": runtime.started,
            "graceful_latched": runtime.graceful_latched,
            "emergency_latched": runtime.emergency_latched,
            "audit": list(runtime.audit),
        },
        "ledger": {
            "cash": format(ledger.cash, "f"),
            "settled_cash": format(ledger.settled_cash, "f"),
            "reserved": format(ledger.reserved, "f"),
            "unsettled": {key: format(item.amount, "f") for key, item in ledger.unsettled.items()},
            "open_premium": format(ledger.open_premium, "f"),
            "daily_loss": format(ledger.daily_loss, "f"),
            "remaining_trade_budget": format(remaining, "f"),
            "remaining_trade_budget_pct": _pct(remaining, allocated),
        },
        "pnl": {
            "realized_closed_subtotal": format(ledger.realized_pnl, "f"),
            "unrealized": unrealized,
            "unresolved_exposure": unresolved,
            "fees_open_remaining": format(
                sum((position.open_fees for position in runtime.positions.positions.values()), Decimal("0")),
                "f",
            ),
            "baseline": None,
            "edge_claimed": False,
        },
        "positions": snap["positions"],
        "orders": snap["orders"],
        "health_matrix": [field.dump() for field in health_fields],
        "latency": loop.latency.snapshot(),
        "activity": list(loop.activity),
        "last_decision": None
        if loop.last_decision is None
        else {
            "kind": loop.last_decision.kind.value,
            "reasons": list(loop.last_decision.reasons),
            "instrument_id": loop.last_decision.instrument_id,
            "quantity": loop.last_decision.quantity,
            "policy_id": loop.last_decision.policy_id,
        },
        "phase9": {
            "forecast_accuracy": None,
            "mark_error": None,
            "drawdown": None,
            "baseline": None,
            "insufficient_sample": True,
            "synthetic_profit_is_not_edge": True,
        },
        "defaults": {
            "paper_submission_enabled": config.execution.paper_submission_enabled,
            "order_submission_enabled": config.execution.order_submission_enabled,
            "live_trading_enabled": config.execution.live_trading_enabled,
            "collection_enabled": config.storage.collection.enabled,
            "real_persistence": config.storage.allow_real_market_persistence,
        },
    }


def _pct(amount: Decimal, allocated: Decimal) -> str | None:
    if allocated <= 0:
        return None
    return format((amount * Decimal("100")) / allocated, "f")
