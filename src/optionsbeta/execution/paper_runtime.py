"""Single-writer paper runtime. Persist intent and reservation before side effects."""

from __future__ import annotations

import json
from decimal import Decimal

from optionsbeta.execution.journal import PaperJournal
from optionsbeta.execution.order_manager import OrderManager, PaperOrder
from optionsbeta.execution.order_state_machine import OrderState, OrderStateMachine
from optionsbeta.execution.paper_adapter import LiveRoutingForbidden, PaperAdapter
from optionsbeta.execution.position_manager import OpenPosition, PositionManager
from optionsbeta.monitoring.safety_supervisor import SafetySupervisor
from optionsbeta.risk.capital_ledger import CapitalLedger
from optionsbeta.risk.risk_engine import RiskDecision, RiskEngine
from optionsbeta.risk.session_config import (
    SessionTradingConfig,
    default_session_config,
    validate_session_config,
)
from optionsbeta.risk.types import ClockSample, ControlEvent, ControlEventKind, FillIdentity, SupervisorState
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import LimitIntent, ResearchBook, Side
from optionsbeta.storage.sqlite_store import SqliteOperationalStore


class PaperRuntime:
    def __init__(
        self,
        store: SqliteOperationalStore,
        *,
        fees: VerifiedFeeSchedule,
        paper_submission_enabled: bool = False,
        live_trading_enabled: bool = False,
        committed_runtime: bool = True,
        multiplier: int = 100,
    ) -> None:
        if live_trading_enabled:
            raise LiveRoutingForbidden("live trading is disabled")
        self.store = store
        self.journal = PaperJournal(store)
        self.fees = fees
        self.multiplier = multiplier
        self.adapter = PaperAdapter(paper_submission_enabled=paper_submission_enabled)
        self.ledger = CapitalLedger()
        self.positions = PositionManager()
        self.supervisor = SafetySupervisor(committed_runtime=committed_runtime)
        self.orders = OrderManager(
            adapter=self.adapter,
            ledger=self.ledger,
            journal=self.journal,
            fees=fees,
            multiplier=multiplier,
        )
        self.risk = RiskEngine()
        self.config = default_session_config()
        self.audit: list[dict[str, object]] = []

    def snapshot(self) -> dict[str, object]:
        return {
            "config": self.config.model_dump(mode="json"),
            "ledger": self.ledger.snapshot(),
            "supervisor": self.supervisor.state.value,
            "supervisor_reasons": list(self.supervisor.reasons),
            "positions": self.positions.snapshot(),
            "orders": {
                order_id: {
                    "state": order.machine.state.value,
                    "reservation_id": order.reservation_id,
                    "reserved": format(order.reserved, "f"),
                    "filled_qty": order.filled_qty,
                    "remaining_qty": order.remaining_qty,
                    "unknown": order.unknown,
                    "intent": order.intent.model_dump(mode="json"),
                    "fills": [fill.model_dump(mode="json") for fill in order.fills],
                }
                for order_id, order in self.orders.orders.items()
            },
        }

    def persist_snapshot(self, *, event_key: str) -> None:
        self.journal.append(event_key=event_key, kind="phase7_snapshot", payload=self.snapshot())

    def recover(self) -> None:
        snapshots = [item for item in self.journal.events() if item["kind"] == "phase7_snapshot"]
        configs = [item for item in self.journal.events() if item["kind"] == "phase7_config"]
        if configs:
            latest = json.loads(str(configs[-1]["payload_json"]))
            self.config = SessionTradingConfig.model_validate(latest["config"])
            self.audit = list(latest.get("audit") or [])
        if not snapshots:
            return
        payload = json.loads(str(snapshots[-1]["payload_json"]))
        self.config = SessionTradingConfig.model_validate(payload["config"])
        self.ledger = CapitalLedger.from_snapshot(payload["ledger"])
        self.supervisor.state = SupervisorState(payload["supervisor"])
        self.supervisor.reasons = tuple(payload.get("supervisor_reasons") or ())
        self.positions = PositionManager()
        pos_payload = payload.get("positions") or {}
        self.positions.halt_new_entries = bool(pos_payload.get("halt_new_entries"))
        for key, item in (pos_payload.get("positions") or {}).items():
            position = OpenPosition(
                instrument_id=str(key),
                quantity=int(item["quantity"]),
                consideration=Decimal(str(item["consideration"])),
                unresolved=bool(item["unresolved"]),
            )
            position.fills = [FillIdentity.model_validate(fill) for fill in item.get("fills") or ()]
            self.positions.positions[str(key)] = position
        self.orders = OrderManager(
            adapter=self.adapter,
            ledger=self.ledger,
            journal=self.journal,
            fees=self.fees,
            multiplier=self.multiplier,
        )
        for order_id, item in (payload.get("orders") or {}).items():
            intent = LimitIntent.model_validate(item["intent"])
            machine = OrderStateMachine(OrderState(item["state"]))
            order = PaperOrder(
                order_id=str(order_id),
                intent=intent,
                machine=machine,
                reservation_id=str(item["reservation_id"]),
                reserved=Decimal(str(item["reserved"])),
                filled_qty=int(item["filled_qty"]),
                remaining_qty=int(item["remaining_qty"]),
                unknown=bool(item["unknown"]),
            )
            order.fills = [FillIdentity.model_validate(fill) for fill in item.get("fills") or ()]
            self.orders.orders[str(order_id)] = order

    def apply_session_config(self, proposed: SessionTradingConfig, *, clock: ClockSample) -> SessionTradingConfig:
        checked = validate_session_config(
            proposed,
            current=self.config,
            settled_cash=self.ledger.settled_cash,
        )
        if checked.allocated_capital < self.ledger.reserved:
            raise ValueError("allocated capital cannot fall below outstanding reservations")
        record = {
            "from_version": self.config.version,
            "to_version": checked.version,
            "utc_ns": clock.utc_ns,
            "mono_ns": clock.mono_ns,
            "clock_domain_id": clock.clock_domain_id,
            "config": checked.model_dump(mode="json"),
        }
        self.journal.append(
            event_key=f"phase7-config-{checked.version}",
            kind="phase7_config",
            payload={"config": checked.model_dump(mode="json"), "audit": [*self.audit, record]},
        )
        self.audit.append(record)
        self.config = checked
        if checked.emergency_stop:
            self.emergency_stop(clock=clock, reason="session emergency_stop")
        elif checked.graceful_stop:
            self.graceful_stop(clock=clock, reason="session graceful_stop")
        self.persist_snapshot(event_key=f"phase7-snap-config-{checked.version}")
        return checked

    def start(self, clock: ClockSample) -> SupervisorState:
        self.supervisor.mark_warming()
        self.supervisor.mark_ready()
        event = ControlEvent(
            kind=ControlEventKind.TRADING_START,
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            reason="trading start",
        )
        self.journal.append(
            event_key=f"phase7-start-{clock.utc_ns}",
            kind="phase7_control",
            payload=event.model_dump(mode="json"),
        )
        state = self.supervisor.apply(event)
        self.persist_snapshot(event_key=f"phase7-snap-start-{clock.utc_ns}")
        return state

    def graceful_stop(self, *, clock: ClockSample, reason: str) -> SupervisorState:
        event = ControlEvent(
            kind=ControlEventKind.GRACEFUL_STOP,
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            reason=reason,
        )
        self.journal.append(
            event_key=f"phase7-graceful-{clock.utc_ns}",
            kind="phase7_control",
            payload=event.model_dump(mode="json"),
        )
        return self.supervisor.apply(event)

    def emergency_stop(self, *, clock: ClockSample, reason: str) -> SupervisorState:
        event = ControlEvent(
            kind=ControlEventKind.EMERGENCY_STOP,
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            reason=reason,
        )
        self.journal.append(
            event_key=f"phase7-emergency-{clock.utc_ns}",
            kind="phase7_control",
            payload=event.model_dump(mode="json"),
        )
        for order in list(self.orders.orders.values()):
            if order.intent.side is Side.BUY and not order.machine.terminal:
                self.orders.request_cancel(order.order_id, now_ns=clock.utc_ns)
                self.orders.confirm_cancel(order.order_id, now_ns=clock.utc_ns)
        self.persist_snapshot(event_key=f"phase7-snap-emergency-{clock.utc_ns}")
        return self.supervisor.apply(event)

    def try_entry(
        self,
        *,
        order_id: str,
        intent: LimitIntent,
        ask: Decimal,
        clock: ClockSample,
        stale: bool = False,
        decision_expired: bool = False,
    ) -> tuple[RiskDecision, PaperOrder | None]:
        self.ledger.apply_settlements(clock.utc_ns)
        decision = self.risk.evaluate_entry(
            ask=ask,
            multiplier=self.multiplier,
            fees=self.fees,
            config=self.config,
            ledger=self.ledger,
            supervisor=self.supervisor.state,
            open_positions=1 if self.positions.open_quantity() > 0 else 0,
            pending_entries=self.orders.pending_entries(),
            stale=stale or self.positions.halt_new_entries,
            decision_expired=decision_expired,
            now_ns=clock.utc_ns,
        )
        if self.orders.unknown_orders() or self.ledger.unknown_settlement:
            return (
                RiskDecision(False, 0, Decimal("0"), ("unknown state freezes entry",)),
                None,
            )
        if not decision.approved:
            return decision, None
        order = self.orders.submit_entry(
            order_id=order_id,
            intent=intent.model_copy(update={"quantity": decision.quantity}),
            reserve=decision.reserve,
            clock_utc_ns=clock.utc_ns,
        )
        self.persist_snapshot(event_key=f"phase7-snap-entry-{order_id}")
        return decision, order

    def on_book(self, order_id: str, book: ResearchBook | None, *, clock: ClockSample) -> PaperOrder:
        order = self.orders.apply_book(order_id, book, now_ns=clock.utc_ns)
        known = {fill.fill_id for pos in self.positions.positions.values() for fill in pos.fills}
        for fill in order.fills:
            if fill.fill_id in known:
                continue
            if order.intent.side is Side.BUY:
                self.positions.apply_buy(fill)
            else:
                pnl = self.positions.apply_sell(fill, fees=self.fees, multiplier=self.multiplier)
                proceeds = fill.consideration * Decimal(self.multiplier) - self.fees.per_contract_close * Decimal(
                    fill.quantity
                )
                self.ledger.record_sell_proceeds(
                    credit_id=fill.fill_id,
                    proceeds=proceeds if proceeds > 0 else Decimal("0"),
                    trade_ns=clock.utc_ns,
                )
                self.ledger.record_realized(pnl)
        self.persist_snapshot(event_key=f"phase7-snap-book-{order_id}-{clock.utc_ns}")
        return order

    def session_end(self, *, clock: ClockSample, instrument_id: str) -> None:
        event = ControlEvent(
            kind=ControlEventKind.SESSION_END,
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            reason="session end",
        )
        self.journal.append(
            event_key=f"phase7-session-end-{clock.utc_ns}",
            kind="phase7_control",
            payload=event.model_dump(mode="json"),
        )
        self.supervisor.apply(event)
        if self.positions.open_quantity() > 0:
            self.positions.mark_unresolved(instrument_id)
        self.persist_snapshot(event_key=f"phase7-snap-session-end-{clock.utc_ns}")
