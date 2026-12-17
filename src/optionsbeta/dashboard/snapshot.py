"""Immutable dashboard snapshot derived from backend authority."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.config import AppConfig
from optionsbeta.execution.paper_loop import PaperLoop
from optionsbeta.risk.types import SupervisorState


def build_snapshot(
    loop: PaperLoop,
    *,
    config: AppConfig,
    dashboard_connected: bool,
    websocket_connected: bool | None = None,
) -> dict[str, object]:
    runtime = loop.runtime
    snap = runtime.snapshot()
    ledger = runtime.ledger
    supervisor = runtime.supervisor.state
    reasons = list(runtime.supervisor.reasons)
    if supervisor is SupervisorState.HALTED:
        engine_readiness = "HALTED"
    elif runtime.reconciled and runtime.health_ok and runtime.started and supervisor is SupervisorState.READY:
        engine_readiness = "READY"
    else:
        engine_readiness = "NOT_READY"
    if not dashboard_connected:
        readiness = "NOT_READY"
        reasons.append("dashboard snapshot may be stale or disconnected")
    else:
        readiness = engine_readiness
    allocated = runtime.config.allocated_capital
    trade_pct = _pct(runtime.config.max_risk_per_trade, allocated)
    daily_pct = _pct(runtime.config.max_daily_loss, allocated)
    occupied = ledger.open_premium + ledger.reserved
    remaining = max(Decimal("0"), runtime.config.max_risk_per_trade - occupied)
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
    return {
        "snapshot_utc_ns": None if loop.last_clock is None else loop.last_clock.utc_ns,
        "mode": config.system.mode.value,
        "broker": config.broker.provider.value,
        "paper_routing": "simulated_paper" if runtime.paper_submission_enabled else "disabled",
        "live_routing": False,
        "supervisor": supervisor.value,
        "readiness": readiness,
        "engine_readiness": engine_readiness,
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
        "health_matrix": [field.dump() for field in loop.health.matrix()],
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
