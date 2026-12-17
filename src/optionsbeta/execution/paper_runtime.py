"""Single-writer paper runtime. Persist intent and reservation before side effects."""

from __future__ import annotations

import json
import threading
from decimal import Decimal
from pathlib import Path

from optionsbeta.execution.journal import PaperJournal
from optionsbeta.execution.order_manager import OrderIdentityConflict, OrderManager, PaperOrder, SimulatedCrash
from optionsbeta.execution.order_state_machine import OrderState, OrderStateMachine, OrderTransitionError
from optionsbeta.execution.paper_adapter import LiveRoutingForbidden, PaperAdapter
from optionsbeta.execution.position_manager import OpenPosition, PositionManager
from optionsbeta.market_data.sessions import in_session, market_date, regular_session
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
from optionsbeta.strategy.engine import LATENCY_V1_NS, TIMEOUT_V1_NS
from optionsbeta.strategy.exit import exit_intent, independent_exit_reasons
from optionsbeta.strategy.fills import FRESH_NS
from optionsbeta.strategy.types import LimitIntent, ResearchBook, Side, UnresolvedExit
from optionsbeta.storage.sqlite_store import SqliteOperationalStore

_WRITERS: dict[str, threading.RLock] = {}
_WRITERS_GUARD = threading.Lock()


def _writer_lock(path: Path) -> threading.RLock:
    key = str(path.resolve())
    with _WRITERS_GUARD:
        lock = _WRITERS.get(key)
        if lock is None:
            lock = threading.RLock()
            _WRITERS[key] = lock
        return lock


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
        self._lock = _writer_lock(store._path)
        self.journal = PaperJournal(store)
        self.fees = fees
        self.multiplier = multiplier
        self.paper_submission_enabled = paper_submission_enabled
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
        self.risk = RiskEngine(committed_runtime=committed_runtime)
        self.config = default_session_config()
        self.audit: list[dict[str, object]] = []
        self.graceful_latched = False
        self.emergency_latched = False
        self.reconciled = False
        self.health_ok = False
        self.crash_after: str | None = None
        self.applied_fill_ids: set[str] = set()

    def snapshot(self) -> dict[str, object]:
        return {
            "config": self.config.model_dump(mode="json"),
            "ledger": self.ledger.snapshot(),
            "supervisor": self.supervisor.state.value,
            "supervisor_reasons": list(self.supervisor.reasons),
            "positions": self.positions.snapshot(),
            "orders": {order_id: order.dump() for order_id, order in self.orders.orders.items()},
            "liquidity": self.orders.liquidity.snapshot(),
            "fill_seq": self.orders._seq,
            "graceful_latched": self.graceful_latched,
            "emergency_latched": self.emergency_latched,
            "audit": self.audit,
        }

    def persist_snapshot(self, *, event_key: str) -> None:
        payload = self.snapshot()
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        if len(encoded) > 4096:
            self.journal.append(
                event_key=event_key,
                kind="phase7_snapshot",
                payload={"truncated": True, "bytes": len(encoded)},
            )
            return
        self.journal.append(event_key=event_key, kind="phase7_snapshot", payload=payload)

    def recover(self) -> None:
        with self._lock:
            self._reset_memory()
            for item in self.journal.events():
                if item["kind"] == "phase7_snapshot":
                    continue
                payload = json.loads(str(item["payload_json"]))
                self._replay_event(str(item["kind"]), payload)
            self._restore_liquidity_from_fills()
            if self.emergency_latched:
                self.supervisor.halt("durable emergency stop")
            else:
                self.supervisor.mark_reconciling("restart requires reconciliation")
            self.reconciled = False
            self.health_ok = False

    def reconcile(self, clock: ClockSample, *, health_ok: bool) -> SupervisorState:
        with self._lock:
            self.ledger.apply_settlements(clock.utc_ns)
            self.ledger.ensure_session_day(clock.utc_ns)
            self._mark_incomplete_unknown(clock.utc_ns)
            self.health_ok = health_ok
            if self.orders.unknown_orders() or self.ledger.unknown_settlement or self.positions.halt_new_entries:
                self.supervisor.halt("unknown state after reconciliation")
                self.reconciled = False
                self._journal_control(ControlEventKind.UNKNOWN_ORDER, clock, "unknown state after reconciliation")
                return self.supervisor.state
            if not health_ok:
                self.supervisor.degrade("health is not ready")
                self.reconciled = False
                return self.supervisor.state
            if self.emergency_latched:
                self.supervisor.halt("durable emergency stop")
                self.reconciled = True
                return self.supervisor.state
            self.supervisor.mark_ready()
            self.reconciled = True
            self.journal.append(
                event_key=f"phase7-reconcile-runtime-{clock.utc_ns}",
                kind="phase7_reconcile_runtime",
                payload={"utc_ns": clock.utc_ns, "health_ok": health_ok},
            )
            self.persist_snapshot(event_key=f"phase7-snap-reconcile-{clock.utc_ns}")
            return self.supervisor.state

    def apply_session_config(self, proposed: SessionTradingConfig, *, clock: ClockSample) -> SessionTradingConfig:
        with self._lock:
            checked = validate_session_config(
                proposed,
                current=self.config,
                settled_cash=self.ledger.settled_cash,
                invested_and_reserved=self.ledger.invested_and_reserved(),
                daily_loss=self.ledger.daily_loss,
                emergency_latched=self.emergency_latched,
                graceful_latched=self.graceful_latched,
            )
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
        with self._lock:
            if not self.reconciled or not self.health_ok:
                self.supervisor.degrade("start requires current health and reconciliation")
                return self.supervisor.state
            if self.supervisor.state is not SupervisorState.READY:
                return self.supervisor.state
            if self.emergency_latched or self.graceful_latched:
                return self.supervisor.state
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
        with self._lock:
            self.graceful_latched = True
            self.config = self.config.model_copy(update={"graceful_stop": True})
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
                payload={**event.model_dump(mode="json"), "graceful_latched": True},
            )
            state = self.supervisor.apply(event)
            self.persist_snapshot(event_key=f"phase7-snap-graceful-{clock.utc_ns}")
            return state

    def emergency_stop(self, *, clock: ClockSample, reason: str, book: ResearchBook | None = None) -> SupervisorState:
        with self._lock:
            self.emergency_latched = True
            self.config = self.config.model_copy(update={"emergency_stop": True})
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
                payload={**event.model_dump(mode="json"), "emergency_latched": True},
            )
            state = self.supervisor.apply(event)
            for order in list(self.orders.orders.values()):
                if order.intent.side is Side.BUY and not order.machine.terminal:
                    if order.machine.state is OrderState.UNKNOWN:
                        continue
                    self.orders.request_cancel(order.order_id, now_ns=clock.utc_ns)
                    try:
                        self.orders.confirm_cancel(order.order_id, now_ns=clock.utc_ns)
                    except OrderTransitionError:
                        self.orders.mark_unknown(order.order_id, now_ns=clock.utc_ns)
            for instrument_id, position in list(self.positions.positions.items()):
                if position.quantity <= 0:
                    continue
                self.manage_exits(
                    instrument_id=instrument_id,
                    book=book,
                    clock=clock,
                    emergency=True,
                    risk_breached=True,
                )
            self.persist_snapshot(event_key=f"phase7-snap-emergency-{clock.utc_ns}")
            return state

    def try_entry(
        self,
        *,
        order_id: str,
        intent: LimitIntent,
        book: ResearchBook | None = None,
        ask: Decimal | None = None,
        clock: ClockSample,
        stale: bool = False,
        decision_expired: bool = False,
    ) -> tuple[RiskDecision, PaperOrder | None]:
        with self._lock:
            self.orders.crash_after = self.crash_after
            if not self.paper_submission_enabled:
                return (
                    RiskDecision(False, 0, Decimal("0"), ("paper submission is disabled",)),
                    None,
                )
            existing = self.orders.orders.get(order_id)
            if existing is not None:
                sized = intent.model_copy(update={"quantity": existing.intent.quantity})
                if existing.intent.model_dump(mode="json") == sized.model_dump(mode="json"):
                    return RiskDecision(True, existing.intent.quantity, existing.reserved, ("idempotent retry",)), existing
                return RiskDecision(False, 0, Decimal("0"), ("order identity reused with a conflicting intent",)), None
            self.ledger.apply_settlements(clock.utc_ns)
            self.ledger.ensure_session_day(clock.utc_ns)
            reasons = self._admission_reasons(
                intent=intent,
                book=book,
                clock=clock,
                stale=stale,
                decision_expired=decision_expired,
            )
            if reasons:
                return RiskDecision(False, 0, Decimal("0"), reasons), None
            assert book is not None
            decision = self.risk.evaluate_entry(
                ask=intent.limit_price,
                multiplier=self.multiplier,
                fees=self.fees,
                config=self.config,
                ledger=self.ledger,
                supervisor=self.supervisor.state,
                open_positions=1 if self.positions.open_quantity() > 0 else 0,
                pending_entries=self.orders.pending_entries(),
                stale=False,
                decision_expired=False,
                now_ns=clock.utc_ns,
            )
            if self.orders.unknown_orders() or self.ledger.unknown_settlement:
                return (
                    RiskDecision(False, 0, Decimal("0"), ("unknown state freezes entry",)),
                    None,
                )
            if not decision.approved:
                return decision, None
            try:
                order = self.orders.submit_entry(
                    order_id=order_id,
                    intent=intent.model_copy(update={"quantity": decision.quantity}),
                    reserve=decision.reserve,
                    clock_utc_ns=clock.utc_ns,
                )
            except OrderIdentityConflict as exc:
                return RiskDecision(False, 0, Decimal("0"), (str(exc),)), None
            self.persist_snapshot(event_key=f"phase7-snap-entry-{order_id}")
            _ = ask
            return decision, order

    def on_book(self, order_id: str, book: ResearchBook | None, *, clock: ClockSample) -> PaperOrder:
        with self._lock:
            self.orders.crash_after = self.crash_after
            order = self.orders.apply_book(order_id, book, now_ns=clock.utc_ns)
            self._apply_new_fills(order, clock=clock)
            self._mark_from_book(book)
            if order.intent.side is Side.BUY and self.positions.open_quantity() > 0:
                self.manage_exits(
                    instrument_id=order.intent.instrument_id,
                    book=book,
                    clock=clock,
                    emergency=self.emergency_latched,
                    risk_breached=self._risk_breached(),
                )
            self.persist_snapshot(event_key=f"phase7-snap-book-{order_id}-{clock.utc_ns}")
            return self.orders.orders[order_id]

    def manage_exits(
        self,
        *,
        instrument_id: str,
        book: ResearchBook | None,
        clock: ClockSample,
        emergency: bool = False,
        risk_breached: bool = False,
        horizon_seconds: int = 900,
    ) -> PaperOrder | None:
        position = self.positions.positions.get(instrument_id)
        if position is None or position.quantity <= 0:
            return None
        entry_ns = min((fill.utc_ns for fill in position.fills), default=clock.utc_ns)
        session = regular_session(market_date(clock.utc_ns))
        session_end = session.close_ns if session is not None else clock.utc_ns
        reasons = independent_exit_reasons(
            now_ns=clock.utc_ns,
            entry_ns=entry_ns,
            horizon_seconds=horizon_seconds,
            session_decision_end_ns=session_end,
            risk_breached=risk_breached or self._risk_breached(),
            emergency=emergency or self.emergency_latched,
            latency_ns=LATENCY_V1_NS,
            timeout_ns_span=TIMEOUT_V1_NS,
        )
        if not reasons:
            return None
        self._cancel_residual_buys(instrument_id, clock.utc_ns)
        acquired = position.quantity
        pending = self.orders.pending_sells(instrument_id)
        close_qty = acquired - pending
        if close_qty <= 0:
            return None
        try:
            intent_or_unresolved = exit_intent(
                intent_id=f"exit-{instrument_id}-{clock.utc_ns}",
                instrument_id=instrument_id,
                quantity=close_qty,
                book=book,
                submit_ns=clock.utc_ns,
                latency_ns=LATENCY_V1_NS,
                timeout_ns=clock.utc_ns + TIMEOUT_V1_NS,
                decision_end_ns=session_end,
                now_ns=clock.utc_ns,
            )
        except ValueError:
            self.positions.mark_unresolved(instrument_id)
            self.supervisor.halt("exit quote is stale or invalid")
            return None
        if isinstance(intent_or_unresolved, UnresolvedExit):
            self.positions.mark_unresolved(instrument_id)
            self.journal.append(
                event_key=f"phase7-unresolved-{instrument_id}-{clock.utc_ns}",
                kind="phase7_unresolved",
                payload={"instrument_id": instrument_id, "reason": intent_or_unresolved.reason, "utc_ns": clock.utc_ns},
            )
            self.supervisor.halt("unresolved exit")
            return None
        order_id = f"exit-{instrument_id}-{clock.utc_ns}"
        if order_id in self.orders.orders:
            return self.orders.orders[order_id]
        order = self.orders.submit_exit(order_id=order_id, intent=intent_or_unresolved, clock_utc_ns=clock.utc_ns)
        return order

    def session_end(self, *, clock: ClockSample, instrument_id: str, book: ResearchBook | None = None) -> None:
        with self._lock:
            self.manage_exits(
                instrument_id=instrument_id,
                book=book,
                clock=clock,
                emergency=False,
                risk_breached=False,
            )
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

    def roll_session_day(self, clock: ClockSample) -> None:
        with self._lock:
            if not self.reconciled:
                raise RuntimeError("day rollover requires reconciliation")
            if self.orders.unknown_orders() or self.ledger.unknown_settlement:
                raise RuntimeError("day rollover requires resolved unknown state")
            if not in_session(clock.utc_ns) and regular_session(market_date(clock.utc_ns)) is None:
                raise RuntimeError("day rollover requires a supported market session identity")
            self.ledger.roll_session_day(clock.utc_ns)
            self.journal.append(
                event_key=f"phase7-day-{clock.utc_ns}",
                kind="phase7_day",
                payload={"utc_ns": clock.utc_ns, "session_day": self.ledger.session_day.isoformat() if self.ledger.session_day else None},
            )

    def _admission_reasons(
        self,
        *,
        intent: LimitIntent,
        book: ResearchBook | None,
        clock: ClockSample,
        stale: bool,
        decision_expired: bool,
    ) -> tuple[str, ...]:
        reasons: list[str] = []
        if not self.reconciled or not self.health_ok:
            reasons.append("entries require reconciliation and current health")
        if self.emergency_latched or self.config.emergency_stop:
            reasons.append("emergency stop vetoes entry")
        if self.graceful_latched or self.config.graceful_stop:
            reasons.append("graceful stop vetoes new entries")
        if intent.side is not Side.BUY:
            reasons.append("entry orders must be BUY")
        if book is None:
            reasons.append("validated contemporaneous book is required")
            return tuple(reasons)
        if intent.clock_domain_id != clock.clock_domain_id or book.clock_domain_id != clock.clock_domain_id:
            reasons.append("clock domain mismatch")
        if intent.instrument_id != book.instrument_id:
            reasons.append("candidate contract identity mismatch")
        if intent.limit_price != book.ask:
            reasons.append("entry limit must equal the validated candidate ask")
        if book.ask < book.bid or book.bid_size <= 0 or book.ask_size <= 0:
            reasons.append("stale, crossed, or invalid book")
        age = clock.utc_ns - (book.request_ns if book.request_ns is not None else book.receipt_ns)
        if age < 0 or age > FRESH_NS or not book.observational_fresh or not book.observational_skew_ok:
            reasons.append("stale inputs disable entries")
        if stale:
            reasons.append("stale inputs disable entries")
        valid_until = intent.valid_until_ns if intent.valid_until_ns is not None else intent.timeout_ns
        if decision_expired or clock.utc_ns >= valid_until:
            reasons.append("decision expired")
        if self.fees.synthetic is not True and not self.fees.version:
            reasons.append("fee schedule binding mismatch")
        return tuple(reasons)

    def _apply_new_fills(self, order: PaperOrder, *, clock: ClockSample) -> None:
        for fill in order.fills:
            if fill.fill_id in self.applied_fill_ids:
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
                    proceeds=proceeds,
                    trade_ns=clock.utc_ns,
                )
                self.ledger.record_close_premium(fill.consideration * Decimal(self.multiplier))
                self.ledger.record_realized(pnl)
                buy = self._entry_reservation_for(fill.instrument_id)
                if buy is not None:
                    keep = self.orders.close_fee_keep(self.positions.open_quantity())
                    self.ledger.trim_reservation(buy, keep)
            self.applied_fill_ids.add(fill.fill_id)

    def _entry_reservation_for(self, instrument_id: str) -> str | None:
        for order in self.orders.orders.values():
            if order.intent.side is Side.BUY and order.intent.instrument_id == instrument_id and order.reservation_id:
                return order.reservation_id
        return None

    def _mark_from_book(self, book: ResearchBook | None) -> None:
        if book is None or book.bid is None:
            return
        total = Decimal("0")
        for position in self.positions.positions.values():
            if position.quantity <= 0 or position.vwap is None:
                continue
            mark = (book.bid - position.vwap) * Decimal(position.quantity) * Decimal(self.multiplier)
            close_fees = self.fees.per_contract_close * Decimal(position.quantity)
            total += mark - close_fees
        self.ledger.mark_unrealized(total)

    def _risk_breached(self) -> bool:
        cap = min(self.config.max_daily_loss, self.config.allocated_capital)
        return self.ledger.daily_loss >= cap

    def _cancel_residual_buys(self, instrument_id: str, now_ns: int) -> None:
        for order in list(self.orders.orders.values()):
            if (
                order.intent.side is Side.BUY
                and order.intent.instrument_id == instrument_id
                and not order.machine.terminal
                and order.machine.state is not OrderState.UNKNOWN
            ):
                self.orders.request_cancel(order.order_id, now_ns=now_ns)
                try:
                    self.orders.confirm_cancel(order.order_id, now_ns=now_ns)
                except OrderTransitionError:
                    self.orders.mark_unknown(order.order_id, now_ns=now_ns)

    def _mark_incomplete_unknown(self, now_ns: int) -> None:
        for order in list(self.orders.orders.values()):
            if order.machine.state in {
                OrderState.CREATED,
                OrderState.RISK_APPROVED,
                OrderState.SUBMITTING,
                OrderState.ACKNOWLEDGED,
            }:
                self.orders.mark_unknown(order.order_id, now_ns=now_ns)

    def _reset_memory(self) -> None:
        self.ledger = CapitalLedger()
        self.positions = PositionManager()
        self.supervisor = SafetySupervisor(committed_runtime=self.supervisor.committed_runtime)
        self.orders = OrderManager(
            adapter=self.adapter,
            ledger=self.ledger,
            journal=self.journal,
            fees=self.fees,
            multiplier=self.multiplier,
        )
        self.config = default_session_config()
        self.audit = []
        self.graceful_latched = False
        self.emergency_latched = False
        self.reconciled = False
        self.health_ok = False
        self.applied_fill_ids = set()

    def _replay_event(self, kind: str, payload: dict[str, object]) -> None:
        if kind == "phase7_config":
            self.config = SessionTradingConfig.model_validate(payload["config"])
            self.audit = list(payload.get("audit") or [])
            self.graceful_latched = self.graceful_latched or self.config.graceful_stop
            self.emergency_latched = self.emergency_latched or self.config.emergency_stop
            return
        if kind == "phase7_control":
            event_kind = ControlEventKind(str(payload["kind"]))
            event = ControlEvent(
                kind=event_kind,
                utc_ns=int(payload["utc_ns"]),
                mono_ns=int(payload["mono_ns"]),
                clock_domain_id=str(payload["clock_domain_id"]),
                reason=str(payload["reason"]),
            )
            if event_kind is ControlEventKind.GRACEFUL_STOP:
                self.graceful_latched = True
                self.config = self.config.model_copy(update={"graceful_stop": True})
            if event_kind is ControlEventKind.EMERGENCY_STOP:
                self.emergency_latched = True
                self.config = self.config.model_copy(update={"emergency_stop": True})
            if event_kind is ControlEventKind.TRADING_START:
                self.supervisor.mark_warming()
                self.supervisor.mark_ready()
            self.supervisor.apply(event)
            return
        if kind == "phase7_reconcile_runtime":
            self.supervisor.mark_warming()
            self.supervisor.mark_ready()
            self.reconciled = True
            self.health_ok = bool(payload.get("health_ok"))
            return
        if kind == "phase7_day":
            self.ledger.roll_session_day(int(payload["utc_ns"]))
            return
        if kind == "phase7_reserve":
            order_id = str(payload["order_id"])
            intent = LimitIntent.model_validate(payload["intent"])
            amount = Decimal(str(payload["amount"]))
            if payload.get("kind") == "entry":
                self.ledger.reserve(str(payload["reservation_id"] or order_id), amount)
            machine = OrderStateMachine()
            machine.transition(OrderState.RISK_APPROVED)
            self.orders.orders[order_id] = PaperOrder(
                order_id=order_id,
                intent=intent,
                machine=machine,
                reservation_id=str(payload.get("reservation_id") or ""),
                reserved=amount,
                remaining_qty=intent.quantity,
            )
            return
        if kind == "phase7_submit":
            order = self.orders.orders[str(payload["order_id"])]
            if order.machine.state is OrderState.RISK_APPROVED:
                order.machine.transition(OrderState.SUBMITTING)
            return
        if kind == "phase7_working":
            order = self.orders.orders[str(payload["order_id"])]
            if order.machine.state is OrderState.SUBMITTING:
                order.machine.transition(OrderState.ACKNOWLEDGED)
            if order.machine.state is OrderState.ACKNOWLEDGED:
                order.machine.transition(OrderState.WORKING)
            return
        if kind == "phase7_fill":
            order = self.orders.orders[str(payload["order_id"])]
            fill_payload = dict(payload)
            if "fill" not in fill_payload:
                fill_payload["fill"] = {
                    "fill_id": payload["fill_id"],
                    "order_id": payload["order_id"],
                    "instrument_id": order.intent.instrument_id,
                    "quantity": payload["quantity"],
                    "price": payload["price"],
                    "consideration": payload["consideration"],
                    "utc_ns": payload["utc_ns"],
                    "liquidity_identity": payload.get("liquidity_identity"),
                }
            self.orders._apply_fill_memory(order, fill_payload, replay=True)
            fill = FillIdentity.model_validate(fill_payload["fill"])
            if fill.fill_id not in self.applied_fill_ids:
                clock = ClockSample(
                    utc_ns=int(payload["utc_ns"]),
                    mono_ns=1,
                    clock_domain_id=order.intent.clock_domain_id,
                )
                self._apply_new_fills(order, clock=clock)
            return
        if kind == "phase7_cancel_pending":
            order = self.orders.orders[str(payload["order_id"])]
            if order.machine.state is not OrderState.UNKNOWN and not order.machine.terminal:
                if order.machine.state is not OrderState.CANCEL_PENDING:
                    order.machine.transition(OrderState.CANCEL_PENDING)
                order.cancel_pending = True
            return
        if kind == "phase7_canceled":
            order = self.orders.orders[str(payload["order_id"])]
            if order.machine.state is OrderState.CANCEL_PENDING:
                self.orders._apply_cancel_memory(order)
            return
        if kind == "phase7_unknown":
            order = self.orders.orders[str(payload["order_id"])]
            if order.machine.state is not OrderState.UNKNOWN:
                try:
                    order.machine.transition(OrderState.UNKNOWN)
                except OrderTransitionError:
                    order.unknown = True
                    return
            order.unknown = True
            return
        if kind == "phase7_reconcile":
            order = self.orders.orders[str(payload["order_id"])]
            fills = tuple(FillIdentity.model_validate(item) for item in payload.get("fills") or ())
            resolved = OrderState(str(payload["state"]))
            self.orders._apply_reconcile_memory(
                order,
                fills=fills,
                remaining_qty=int(payload.get("remaining_qty") or 0),
                resolved=resolved,
                canceled=bool(payload.get("canceled")),
            )
            self._apply_new_fills(order, clock=ClockSample(utc_ns=int(payload["utc_ns"]), mono_ns=1, clock_domain_id=order.intent.clock_domain_id))
            return
        if kind == "phase7_unresolved":
            self.positions.mark_unresolved(str(payload["instrument_id"]))
            return
        if kind == "phase7_timeout":
            return

    def _restore_liquidity_from_fills(self) -> None:
        for order in self.orders.orders.values():
            for fill in order.fills:
                # replay consume already happened in fill replay; keep seq
                self.orders._seq = max(self.orders._seq, int(fill.fill_id.rsplit("-", 1)[-1]) if fill.fill_id.rsplit("-", 1)[-1].isdigit() else 0)

    def _journal_control(self, kind: ControlEventKind, clock: ClockSample, reason: str) -> None:
        event = ControlEvent(
            kind=kind,
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            reason=reason,
        )
        self.journal.append(
            event_key=f"phase7-{kind.value}-{clock.utc_ns}",
            kind="phase7_control",
            payload=event.model_dump(mode="json"),
        )
        self.supervisor.apply(event)

    def _maybe_crash(self, boundary: str) -> None:
        self.orders.crash_after = self.crash_after
        if self.crash_after == boundary:
            raise SimulatedCrash(boundary)
