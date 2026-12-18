"""Immutable dashboard snapshot derived from backend authority."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.config import AppConfig
from optionsbeta.execution.paper_loop import PaperLoop
from optionsbeta.risk.exposure_limits import remaining_affordable_budget
from optionsbeta.risk.types import SupervisorState

FRESH_NS = 2_000_000_000
FIXTURE_REQUIRED_FIELDS = (
    "underlying.bbo",
    "option.quote_size",
    "option.observed_iv",
    "clock.paired",
    "forecast.workers",
    "pricing.workers",
    "storage.rights_fence",
)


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
    current_health=None,
) -> dict[str, object]:
    runtime = loop.runtime
    snap = runtime.snapshot()
    ledger = runtime.ledger
    supervisor = runtime.supervisor.state
    reasons = list(runtime.supervisor.reasons)
    if current_health is None and owner is not None:
        current_health = owner.current_health()
    health = current_health if current_health is not None else loop.last_health
    entry_health = health
    if owner is not None and loop.last_clock is not None:
        entry_health = owner.health_for_sample(owner.sample_clock(), entry=True)
    health_fields = tuple(loop.health.matrix())
    fixture_mode = owner is not None and bool(getattr(owner, "fixture_mode", True))
    required_missing = [
        field.field_id
        for field in health_fields
        if field.required
        and not field.available
        and (not fixture_mode or field.field_id in FIXTURE_REQUIRED_FIELDS or field.kind != "vendor")
    ]
    if fixture_mode:
        vendor_missing = [
            field.field_id
            for field in health_fields
            if field.required and not field.available and field.kind == "vendor"
        ]
        if vendor_missing:
            reasons.append(
                "real-source required fields unavailable while collection is off: "
                + ",".join(vendor_missing[:8])
            )
    current_ready = health is not None and health.ready
    if health is None:
        reasons.append("current health is unknown")
        current_ready = False
    elif not health.ready:
        reasons.extend(health.reasons or ("current health is not ready",))
    engine_ready_states = {SupervisorState.READY, SupervisorState.TRADING}
    if supervisor is SupervisorState.HALTED:
        engine_readiness = "HALTED"
    elif (
        runtime.reconciled
        and runtime.started
        and current_ready
        and not runtime.emergency_latched
        and supervisor in engine_ready_states
    ):
        engine_readiness = "READY"
    else:
        engine_readiness = "NOT_READY"
        if not runtime.started:
            reasons.append("trading start latch is off")
        if runtime.graceful_latched:
            reasons.append("graceful stop is latched")
        if runtime.emergency_latched:
            reasons.append("emergency stop is latched")
        if not runtime.reconciled:
            reasons.append("runtime is not reconciled")
    fixture_admitted = owner is not None and owner.last_frame is not None
    fixture_current = fixture_admitted and current_ready
    fixture_readiness = "READY" if fixture_current else "NOT_READY"
    source_mode = "fixture" if fixture_mode else "real"
    source_readiness = fixture_readiness
    if not fixture_mode:
        if required_missing:
            reasons.append("real-source required fields unavailable: " + ",".join(required_missing[:8]))
            source_readiness = "NOT_READY"
        if owner is None or owner.last_frame is None:
            reasons.append("admitted real-source frame is unavailable")
            source_readiness = "NOT_READY"
    profit_blocked = (
        runtime.config.daily_net_realized_profit_target is not None
        and ledger.daily_realized() >= runtime.config.daily_net_realized_profit_target
    )
    risk_blocked = ledger.daily_loss >= min(runtime.config.max_daily_loss, runtime.config.allocated_capital)
    unknown_blocked = bool(runtime.orders.unknown_orders()) or runtime.ledger.unknown_settlement
    paper_ready = (
        runtime.paper_submission_enabled
        and runtime.started
        and runtime.reconciled
        and current_ready
        and entry_health is not None
        and entry_health.ready
        and supervisor not in {SupervisorState.HALTED, SupervisorState.DEGRADED}
        and not runtime.emergency_latched
        and not runtime.graceful_latched
        and not profit_blocked
        and not risk_blocked
        and not unknown_blocked
    )
    paper_readiness = "READY" if paper_ready else "NOT_READY"
    if not runtime.paper_submission_enabled:
        reasons.append("paper routing is disabled")
    if entry_health is None or not entry_health.ready:
        reasons.append("model or entry health is not ready")
    if profit_blocked:
        reasons.append("daily realized profit target blocks new entries")
    if risk_blocked:
        reasons.append("daily loss cap blocks new entries")
    if unknown_blocked:
        reasons.append("unknown order or settlement state blocks entries")
    if required_missing:
        reasons.append("required health fields unavailable: " + ",".join(required_missing[:8]))
    stale = snapshot_age_ns is not None and snapshot_age_ns > FRESH_NS
    if stale:
        reasons.append("dashboard snapshot is stale")
    if not dashboard_connected:
        readiness = "NOT_READY"
        reasons.append("dashboard snapshot may be stale or disconnected")
    elif (
        stale
        or paper_readiness != "READY"
        or engine_readiness != "READY"
        or required_missing
        or not current_ready
    ):
        readiness = "NOT_READY"
    else:
        readiness = "READY"
    allocated = runtime.config.allocated_capital
    trade_pct = _pct(runtime.config.max_risk_per_trade, allocated)
    daily_pct = _pct(runtime.config.max_daily_loss, allocated)
    remaining = remaining_affordable_budget(runtime.config, ledger)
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
    source_status = _source_status(owner)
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
        "source_mode": source_mode,
        "source_readiness": source_readiness,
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
            "profit_target_blocks_entries": profit_blocked,
            "started": runtime.started,
            "reconciled": runtime.reconciled,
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
            "remaining_affordable_budget": format(remaining, "f"),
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
        "warmup": source_status.get("warmup"),
        "warmup_computed_utc_ns": source_status.get("warmup_computed_utc_ns"),
        "source_health": source_status.get("source_health"),
        "field_presence": source_status.get("field_presence"),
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


def _source_status(owner) -> dict[str, object]:
    """Owner-provided source surfaces; empty when the owner has no real source."""
    provider = getattr(owner, "source_status_snapshot", None) if owner is not None else None
    if provider is None:
        return {}
    try:
        status = provider()
    except Exception:
        return {}
    return dict(status) if isinstance(status, dict) else {}


def _pct(amount: Decimal, allocated: Decimal) -> str | None:
    if allocated <= 0:
        return None
    return format((amount * Decimal("100")) / allocated, "f")
