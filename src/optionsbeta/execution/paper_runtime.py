"""Single-writer paper runtime. Persist intent and reservation before side effects."""

from __future__ import annotations

import json
import threading
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path

from optionsbeta.execution.journal import PaperJournal
from optionsbeta.execution.order_manager import OrderIdentityConflict, OrderManager, PaperOrder, SimulatedCrash
from optionsbeta.execution.order_state_machine import OrderState, OrderStateMachine, OrderTransitionError
from optionsbeta.execution.paper_adapter import LiveRoutingForbidden, PaperAdapter
from optionsbeta.execution.position_manager import PositionManager
from optionsbeta.market_data.sessions import in_session, market_date, regular_session
from optionsbeta.monitoring.safety_supervisor import SafetySupervisor
from optionsbeta.risk.capital_ledger import CapitalLedger, LedgerError
from optionsbeta.risk.risk_engine import RiskDecision, RiskEngine
from optionsbeta.risk.session_config import (
    SessionTradingConfig,
    default_session_config,
    validate_session_config,
)
from optionsbeta.risk.types import (
    ClockSample,
    ControlEvent,
    ControlEventKind,
    FillIdentity,
    HealthSample,
    SupervisorState,
)
from optionsbeta.strategy.costs import VerifiedFeeSchedule, all_in_entry_reserve
from optionsbeta.strategy.engine import LATENCY_V1_NS, TIMEOUT_V1_NS
from optionsbeta.strategy.entry import entry_intent
from optionsbeta.strategy.exit import exit_intent, independent_exit_reasons
from optionsbeta.strategy.fills import _causal_book
from optionsbeta.strategy.types import (
    DecisionKind,
    LimitIntent,
    ResearchBook,
    ResearchContract,
    ResearchDecision,
    Side,
    UnresolvedExit,
)
from optionsbeta.storage.rights import Provenance
from optionsbeta.storage.sqlite_store import SqliteOperationalStore

def book_for_instrument(
    instrument_id: str,
    book: ResearchBook | None,
    books: Mapping[str, ResearchBook] | None,
) -> ResearchBook | None:
    """Instrument-bound book only. A different contract's book is never a fallback."""
    if books is not None:
        candidate = books.get(instrument_id)
        if candidate is not None and candidate.instrument_id == instrument_id:
            return candidate
    if book is not None and book.instrument_id == instrument_id:
        return book
    return None


_WRITERS: dict[str, threading.RLock] = {}
_OWNERS: dict[str, int] = {}
_WRITERS_GUARD = threading.Lock()


class RuntimeInconsistent(RuntimeError):
    """Durable journal commit succeeded but in-memory apply failed."""


def _store_key(path: Path) -> str:
    return str(path.resolve())


def _writer_lock(path: Path) -> threading.RLock:
    key = _store_key(path)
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
        journal_provenance: Provenance = Provenance.TRUSTED_SYNTHETIC,
    ) -> None:
        if live_trading_enabled:
            raise LiveRoutingForbidden("live trading is disabled")
        self.store = store
        self._owner_key = _store_key(store._path)
        with _WRITERS_GUARD:
            if self._owner_key in _OWNERS:
                raise RuntimeError("paper runtime already owns this operational store")
            _OWNERS[self._owner_key] = id(self)
        self._lock = _writer_lock(store._path)
        self.journal = PaperJournal(store, provenance=journal_provenance)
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
        self.started = False
        self.crash_after: str | None = None
        self.applied_fill_ids: set[str] = set()
        self.inconsistent = False
        self.mark_available = False
        self.forecast_exit_evidence = "missing_later_complete_batch"
        self.entry_horizon: dict[str, int] = {}
        self.closed = False

    def close(self) -> None:
        with self._lock:
            self.closed = True
            with _WRITERS_GUARD:
                if _OWNERS.get(self._owner_key) == id(self):
                    _OWNERS.pop(self._owner_key, None)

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
            "started": self.started,
            "audit": self.audit,
        }

    def persist_snapshot(self, *, event_key: str) -> None:
        self._require_writer()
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
            self._require_writer()
            try:
                self._reset_memory()
                for item in self.journal.events():
                    if item["kind"] == "phase7_snapshot":
                        continue
                    payload = json.loads(str(item["payload_json"]))
                    self._replay_event(str(item["kind"]), payload)
                self.orders.restore_intent_state()
                self._restore_position_meta()
                if self.positions.open_quantity() == 0:
                    self.ledger.mark_unrealized(Decimal("0"))
                    self.mark_available = True
                else:
                    self.mark_available = False
                if self.emergency_latched:
                    self.supervisor.halt("durable emergency stop")
                else:
                    self.supervisor.mark_reconciling("restart requires reconciliation")
                self.reconciled = False
                self.health_ok = False
            except Exception:
                self._poison("recovery failed from durable journal")
                raise

    def reconcile(self, clock: ClockSample, *, health: HealthSample | None = None, health_ok: bool | None = None) -> SupervisorState:
        with self._lock:
            self._require_writer()
            sample = self._health_or_legacy(clock, health=health, health_ok=health_ok)
            try:
                self._apply_due_settlements(clock.utc_ns)
                self._ensure_day(clock.utc_ns)
                self._mark_incomplete_unknown(clock.utc_ns)
                self.health_ok = bool(sample.ready) and self._health_matches(sample, clock)
                if self.positions.open_quantity() > 0 and not self.mark_available:
                    self.supervisor.halt("mark unavailable after recovery")
                    self.reconciled = False
                    return self.supervisor.state
                if self.orders.unknown_orders() or self.ledger.unknown_settlement or self.positions.halt_new_entries:
                    self.supervisor.halt("unknown state after reconciliation")
                    self.reconciled = False
                    self._journal_control(ControlEventKind.UNKNOWN_ORDER, clock, "unknown state after reconciliation")
                    return self.supervisor.state
                if not self.health_ok:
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
                    payload={"utc_ns": clock.utc_ns, "health_ok": self.health_ok},
                )
                self.persist_snapshot(event_key=f"phase7-snap-reconcile-{clock.utc_ns}")
                return self.supervisor.state
            except Exception:
                self._poison("reconcile failed after durable state")
                raise

    def apply_session_config(self, proposed: SessionTradingConfig, *, clock: ClockSample) -> SessionTradingConfig:
        return self._run("config apply failed after journal", lambda: self._apply_session_config(proposed, clock=clock))

    def _apply_session_config(self, proposed: SessionTradingConfig, *, clock: ClockSample) -> SessionTradingConfig:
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
        return self._run("start failed after journal", lambda: self._start(clock))

    def _start(self, clock: ClockSample) -> SupervisorState:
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
        self.started = True
        state = self.supervisor.apply(event)
        self.persist_snapshot(event_key=f"phase7-snap-start-{clock.utc_ns}")
        return state

    def graceful_stop(self, *, clock: ClockSample, reason: str) -> SupervisorState:
        return self._run("graceful stop failed after journal", lambda: self._graceful_stop(clock=clock, reason=reason))

    def _graceful_stop(self, *, clock: ClockSample, reason: str) -> SupervisorState:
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
        return self._run(
            "emergency stop failed after journal",
            lambda: self._emergency_stop(clock=clock, reason=reason, book=book),
        )

    def _emergency_stop(self, *, clock: ClockSample, reason: str, book: ResearchBook | None = None) -> SupervisorState:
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
        clock: ClockSample,
        decision: ResearchDecision | None = None,
        contract: ResearchContract | None = None,
        book: ResearchBook | None = None,
        health: HealthSample | None = None,
        cost_assumption_version: str | None = None,
        intent: LimitIntent | None = None,
        ask: Decimal | None = None,
        stale: bool = False,
        decision_expired: bool = False,
    ) -> tuple[RiskDecision, PaperOrder | None]:
        with self._lock:
            self._require_writer()
            self.orders.crash_after = self.crash_after
            if not self.paper_submission_enabled:
                return (
                    RiskDecision(False, 0, Decimal("0"), ("paper submission is disabled",)),
                    None,
                )
            existing = self.orders.orders.get(order_id)
            if existing is not None:
                if not self._same_entry_retry(existing, decision=decision, contract=contract, book=book):
                    return (
                        RiskDecision(False, 0, Decimal("0"), ("order identity reused with a conflicting candidate",)),
                        None,
                    )
                return RiskDecision(True, existing.intent.quantity, existing.reserved, ("idempotent retry",)), existing
            try:
                self._apply_due_settlements(clock.utc_ns)
                self._ensure_day(clock.utc_ns)
            except SimulatedCrash:
                self.inconsistent = True
                raise
            except Exception:
                self._poison("entry settlement apply failed after journal")
                raise
            reasons = self._admission_reasons(
                decision=decision,
                contract=contract,
                intent=intent,
                book=book,
                clock=clock,
                health=health,
                cost_assumption_version=cost_assumption_version,
                stale=stale,
                decision_expired=decision_expired,
            )
            if reasons:
                return RiskDecision(False, 0, Decimal("0"), reasons), None
            assert decision is not None and contract is not None and book is not None
            built = entry_intent(
                decision,
                intent_id=order_id,
                submit_ns=clock.utc_ns,
                latency_ns=LATENCY_V1_NS,
                timeout_ns=clock.utc_ns + TIMEOUT_V1_NS,
                decision_end_ns=contract.session_decision_end_ns,
            )
            if intent is not None and (
                intent.instrument_id != built.instrument_id
                or intent.limit_price != built.limit_price
                or intent.side is not Side.BUY
            ):
                return RiskDecision(False, 0, Decimal("0"), ("intent does not match validated candidate",)), None
            sized = self.risk.evaluate_entry(
                ask=built.limit_price,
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
            if not sized.approved:
                return sized, None
            qty = min(sized.quantity, decision.quantity)
            if qty < 1:
                return RiskDecision(False, 0, Decimal("0"), ("candidate quantity cannot fund one contract",)), None
            reserve = all_in_entry_reserve(
                ask=built.limit_price,
                quantity=qty,
                multiplier=self.multiplier,
                fees=self.fees,
            )
            bound = built.model_copy(update={"quantity": qty})
            self.entry_horizon[order_id] = int(decision.horizon_seconds or 0)
            self.journal.append(
                event_key=f"phase7-entry-meta-{order_id}",
                kind="phase7_entry_meta",
                payload={
                    "order_id": order_id,
                    "horizon_seconds": int(decision.horizon_seconds or 0),
                    "session_decision_end_ns": contract.session_decision_end_ns,
                    "cost_assumption_version": self.fees.version,
                },
            )
            try:
                order = self.orders.submit_entry(
                    order_id=order_id,
                    intent=bound,
                    reserve=reserve,
                    clock_utc_ns=clock.utc_ns,
                )
            except SimulatedCrash:
                self.inconsistent = True
                raise
            except OrderIdentityConflict as exc:
                self._poison("entry metadata committed before conflicting submit")
                return RiskDecision(False, 0, Decimal("0"), (str(exc),)), None
            except Exception:
                self._poison("entry apply failed after journal")
                raise
            self.persist_snapshot(event_key=f"phase7-snap-entry-{order_id}")
            _ = ask
            return RiskDecision(True, qty, reserve, ("risk approved",)), order

    def on_book(
        self,
        order_id: str,
        book: ResearchBook | None,
        *,
        clock: ClockSample,
        health: HealthSample | None = None,
    ) -> PaperOrder:
        with self._lock:
            self._require_writer()
            self.orders.crash_after = self.crash_after
            try:
                order = self.orders.orders[order_id]
                eligible = self._fill_eligible(order, book, clock=clock, health=health)
                order = self.orders.apply_book(order_id, book, now_ns=clock.utc_ns, fill_eligible=eligible)
                self._apply_new_fills(order, clock=clock)
                self._mark_from_book(book, clock=clock, health=health)
                if order.intent.side is Side.SELL and order.machine.state is OrderState.CANCELED:
                    if self.positions.open_quantity() > 0:
                        self._record_unresolved(order.intent.instrument_id, clock, "residual sell timeout left unresolved exposure")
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
            except SimulatedCrash:
                self.inconsistent = True
                raise
            except Exception:
                self._poison("book apply failed after journal")
                raise

    def on_clock(
        self,
        clock: ClockSample,
        *,
        book: ResearchBook | None = None,
        health: HealthSample | None = None,
        event_seq: int | None = None,
        books: Mapping[str, ResearchBook] | None = None,
    ) -> None:
        self._run(
            "clock apply failed after journal",
            lambda: self._on_clock(clock, book=book, health=health, event_seq=event_seq, books=books),
        )

    def _on_clock(
        self,
        clock: ClockSample,
        *,
        book: ResearchBook | None = None,
        health: HealthSample | None = None,
        event_seq: int | None = None,
        books: Mapping[str, ResearchBook] | None = None,
    ) -> None:
        self._apply_due_settlements(clock.utc_ns)
        for order in list(self.orders.orders.values()):
            if order.machine.working and not order.machine.terminal:
                self.orders.crash_after = self.crash_after
                order_book = book_for_instrument(order.intent.instrument_id, book, books)
                eligible = self._fill_eligible(order, order_book, clock=clock, health=health)
                updated = self.orders.apply_book(
                    order.order_id,
                    order_book,
                    now_ns=clock.utc_ns,
                    fill_eligible=eligible,
                )
                self._apply_new_fills(updated, clock=clock)
                if updated.intent.side is Side.SELL and updated.machine.state is OrderState.CANCELED:
                    if self.positions.open_quantity() > 0:
                        self._record_unresolved(
                            updated.intent.instrument_id,
                            clock,
                            "residual sell timeout left unresolved exposure",
                        )
        held = [item for item, position in self.positions.positions.items() if position.quantity > 0]
        mark_book = book_for_instrument(held[0], book, books) if held else book
        self._mark_from_book(mark_book, clock=clock, health=health, event_seq=event_seq)
        for instrument_id, position in list(self.positions.positions.items()):
            if position.quantity <= 0:
                continue
            self.manage_exits(
                instrument_id=instrument_id,
                book=book_for_instrument(instrument_id, book, books),
                clock=clock,
                emergency=self.emergency_latched,
                risk_breached=self._risk_breached(),
            )
        snap_key = (
            f"phase7-snap-clock-{clock.utc_ns}"
            if event_seq is None
            else f"phase7-snap-clock-{clock.utc_ns}-{event_seq}"
        )
        self.persist_snapshot(event_key=snap_key)

    def manage_exits(
        self,
        *,
        instrument_id: str,
        book: ResearchBook | None,
        clock: ClockSample,
        emergency: bool = False,
        risk_breached: bool = False,
        horizon_seconds: int | None = None,
        forecast_still_clears: bool | None = None,
    ) -> PaperOrder | None:
        return self._run(
            "exit apply failed after journal",
            lambda: self._manage_exits(
                instrument_id=instrument_id,
                book=book,
                clock=clock,
                emergency=emergency,
                risk_breached=risk_breached,
                horizon_seconds=horizon_seconds,
                forecast_still_clears=forecast_still_clears,
            ),
        )

    def _manage_exits(
        self,
        *,
        instrument_id: str,
        book: ResearchBook | None,
        clock: ClockSample,
        emergency: bool = False,
        risk_breached: bool = False,
        horizon_seconds: int | None = None,
        forecast_still_clears: bool | None = None,
    ) -> PaperOrder | None:
        from optionsbeta.strategy.exit import forecast_exit_reasons

        position = self.positions.positions.get(instrument_id)
        if position is None or position.quantity <= 0:
            return None
        if book is not None and book.instrument_id != instrument_id:
            book = None
        entry_ns = min((fill.utc_ns for fill in position.fills), default=clock.utc_ns)
        session_end = position.session_decision_end_ns or clock.utc_ns
        horizon = horizon_seconds if horizon_seconds is not None else position.horizon_seconds
        reasons = independent_exit_reasons(
            now_ns=clock.utc_ns,
            entry_ns=entry_ns,
            horizon_seconds=horizon,
            session_decision_end_ns=session_end,
            risk_breached=risk_breached or self._risk_breached(),
            emergency=emergency or self.emergency_latched,
            latency_ns=LATENCY_V1_NS,
            timeout_ns_span=TIMEOUT_V1_NS,
        ) + forecast_exit_reasons(still_clears=forecast_still_clears)
        if not reasons:
            return None
        self._cancel_residual_buys(instrument_id, clock.utc_ns)
        acquired = position.quantity
        pending = self.orders.pending_sells(instrument_id)
        close_qty = acquired - pending
        if close_qty <= 0:
            return None
        if self._exit_quote_reason(book, clock=clock) is not None:
            self._record_unresolved(instrument_id, clock, "exit quote is stale or invalid")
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
            self._record_unresolved(instrument_id, clock, "exit quote is stale or invalid")
            return None
        if isinstance(intent_or_unresolved, UnresolvedExit):
            self._record_unresolved(instrument_id, clock, intent_or_unresolved.reason)
            return None
        order_id = f"exit-{instrument_id}-{clock.utc_ns}"
        if order_id in self.orders.orders:
            return self.orders.orders[order_id]
        order = self.orders.submit_exit(order_id=order_id, intent=intent_or_unresolved, clock_utc_ns=clock.utc_ns)
        return order

    def session_end(self, *, clock: ClockSample, instrument_id: str, book: ResearchBook | None = None) -> None:
        self._run(
            "session end failed after journal",
            lambda: self._session_end(clock=clock, instrument_id=instrument_id, book=book),
        )

    def _session_end(self, *, clock: ClockSample, instrument_id: str, book: ResearchBook | None = None) -> None:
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
            self._record_unresolved(instrument_id, clock, "session end left unresolved exposure")
        self.persist_snapshot(event_key=f"phase7-snap-session-end-{clock.utc_ns}")

    def roll_session_day(self, clock: ClockSample) -> None:
        self._run("day rollover failed after journal", lambda: self._roll_session_day(clock))

    def _roll_session_day(self, clock: ClockSample) -> None:
        if not self.reconciled:
            raise RuntimeError("day rollover requires reconciliation")
        if self.orders.unknown_orders() or self.ledger.unknown_settlement:
            raise RuntimeError("day rollover requires resolved unknown state")
        if self.positions.open_quantity() > 0 or self.orders.pending_entries() or self.positions.halt_new_entries:
            raise RuntimeError("open, pending, or unresolved exposure cannot reset daily risk")
        if not in_session(clock.utc_ns) and regular_session(market_date(clock.utc_ns)) is None:
            raise RuntimeError("day rollover requires a supported market session identity")
        self._apply_due_settlements(clock.utc_ns)
        self.ledger.roll_session_day(clock.utc_ns)
        self.journal.append(
            event_key=f"phase7-day-{clock.utc_ns}",
            kind="phase7_day",
            payload={
                "utc_ns": clock.utc_ns,
                "session_day": self.ledger.session_day.isoformat() if self.ledger.session_day else None,
                "start_of_day_equity": format(self.ledger.start_of_day_equity, "f"),
                "start_of_day_realized": format(self.ledger.start_of_day_realized, "f"),
            },
        )

    def mark_unknown(self, order_id: str, *, clock: ClockSample) -> PaperOrder:
        return self._run(
            "unknown mark failed after journal",
            lambda: self.orders.mark_unknown(order_id, now_ns=clock.utc_ns),
        )

    def request_cancel(self, order_id: str, *, clock: ClockSample) -> PaperOrder:
        return self._run(
            "cancel request failed after journal",
            lambda: self.orders.request_cancel(order_id, now_ns=clock.utc_ns),
        )

    def confirm_cancel(self, order_id: str, *, clock: ClockSample) -> PaperOrder:
        return self._run(
            "cancel confirm failed after journal",
            lambda: self.orders.confirm_cancel(order_id, now_ns=clock.utc_ns),
        )

    def reconcile_unknown(
        self,
        order_id: str,
        *,
        clock: ClockSample,
        fills: tuple[FillIdentity, ...] = (),
        remaining_qty: int,
        canceled: bool = False,
        rejected: bool = False,
    ) -> PaperOrder:
        def _apply() -> PaperOrder:
            order = self.orders.reconcile_unknown(
                order_id,
                now_ns=clock.utc_ns,
                fills=fills,
                remaining_qty=remaining_qty,
                canceled=canceled,
                rejected=rejected,
            )
            self._apply_new_fills(order, clock=clock)
            return order

        return self._run("unknown reconciliation failed after journal", _apply)

    def _admission_reasons(
        self,
        *,
        decision: ResearchDecision | None,
        contract: ResearchContract | None,
        intent: LimitIntent | None,
        book: ResearchBook | None,
        clock: ClockSample,
        health: HealthSample | None,
        cost_assumption_version: str | None,
        stale: bool,
        decision_expired: bool,
    ) -> tuple[str, ...]:
        reasons: list[str] = []
        if not self.started:
            reasons.append("trading start latch is required")
        if not self.reconciled or not self.health_ok:
            reasons.append("entries require reconciliation and current health")
        if health is None or not health.ready or not self._health_matches(health, clock):
            reasons.append("paired current health is required")
        if self.emergency_latched or self.config.emergency_stop:
            reasons.append("emergency stop vetoes entry")
        if self.graceful_latched or self.config.graceful_stop:
            reasons.append("graceful stop vetoes new entries")
        if self.ledger.session_day is not None and market_date(clock.utc_ns) != self.ledger.session_day:
            reasons.append("session day has not been rolled")
        if not in_session(clock.utc_ns):
            reasons.append("entry clock is outside the regular session")
        if decision is None or decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE:
            reasons.append("validated research candidate is required")
            return tuple(reasons)
        if contract is None or not contract.terms_valid or not contract.dated_aapl_monthly:
            reasons.append("dated contract terms are required")
            return tuple(reasons)
        if decision.instrument_id != contract.instrument_id or contract.multiplier != self.multiplier:
            reasons.append("candidate contract identity mismatch")
        if decision.horizon_seconds is None or decision.horizon_seconds <= 0:
            reasons.append("candidate horizon is required")
        if decision.buy_limit is None or decision.quantity < 1 or decision.valid_until_ns is None:
            reasons.append("candidate is missing limit, quantity, or expiry")
        if clock.utc_ns >= contract.decision_end_ns or clock.utc_ns >= contract.session_decision_end_ns:
            reasons.append("contract or session decision end has been reached")
        if cost_assumption_version != self.fees.version:
            reasons.append("fee schedule binding mismatch")
        if intent is not None and intent.side is not Side.BUY:
            reasons.append("entry orders must be BUY")
        if book is None:
            reasons.append("validated contemporaneous book is required")
            return tuple(reasons)
        if decision.clock_domain_id != clock.clock_domain_id or book.clock_domain_id != clock.clock_domain_id:
            reasons.append("clock domain mismatch")
        if decision.instrument_id != book.instrument_id:
            reasons.append("candidate contract identity mismatch")
        if decision.buy_limit != book.ask:
            reasons.append("entry limit must equal the validated candidate ask")
        quote_reason = self._quote_reason(book, clock=clock, health=health)
        if quote_reason is not None:
            reasons.append(quote_reason)
        if book.ask < book.bid or book.bid_size <= 0 or book.ask_size <= 0:
            reasons.append("stale, crossed, or invalid book")
        if stale:
            reasons.append("stale inputs disable entries")
        valid_until = decision.valid_until_ns or 0
        if decision_expired or clock.utc_ns >= valid_until:
            reasons.append("decision expired")
        return tuple(reasons)

    def _apply_new_fills(self, order: PaperOrder, *, clock: ClockSample) -> None:
        for fill in order.fills:
            if fill.fill_id in self.applied_fill_ids:
                continue
            if order.intent.side is Side.BUY:
                horizon = self.entry_horizon.get(order.order_id, 900)
                self.positions.apply_buy(
                    fill,
                    reservation_id=order.reservation_id,
                    horizon_seconds=horizon,
                    session_decision_end_ns=order.intent.decision_end_ns,
                    open_fee=self.fees.per_contract_open * Decimal(fill.quantity),
                )
            else:
                pnl, closed_premium = self.positions.apply_sell(fill, fees=self.fees, multiplier=self.multiplier)
                proceeds = fill.consideration * Decimal(self.multiplier) - self.fees.per_contract_close * Decimal(
                    fill.quantity
                )
                self.ledger.record_sell_proceeds(
                    credit_id=fill.fill_id,
                    proceeds=proceeds,
                    trade_ns=fill.utc_ns,
                )
                self.ledger.record_close_premium(closed_premium)
                self.ledger.record_realized(pnl)
                position = self.positions.positions.get(fill.instrument_id)
                reservation_id = position.reservation_id if position is not None else self._entry_reservation_for(fill.instrument_id)
                if reservation_id:
                    keep = self.orders.close_fee_keep(self.positions.open_quantity())
                    self.ledger.trim_reservation(reservation_id, keep)
                if self.positions.open_quantity() == 0:
                    self.ledger.mark_unrealized(Decimal("0"))
                    self.mark_available = True
            self.applied_fill_ids.add(fill.fill_id)

    def _entry_reservation_for(self, instrument_id: str) -> str | None:
        position = self.positions.positions.get(instrument_id)
        if position is not None and position.reservation_id:
            return position.reservation_id
        for order in self.orders.orders.values():
            if order.intent.side is Side.BUY and order.intent.instrument_id == instrument_id and order.reservation_id:
                return order.reservation_id
        return None

    def _mark_from_book(
        self,
        book: ResearchBook | None,
        *,
        clock: ClockSample,
        health: HealthSample | None = None,
        event_seq: int | None = None,
    ) -> None:
        if self.positions.open_quantity() <= 0:
            self.ledger.mark_unrealized(Decimal("0"))
            self.mark_available = True
            return
        if book is None or book.bid is None:
            self.mark_available = False
            return
        quote_reason = self._exit_quote_reason(book, clock=clock)
        if quote_reason is not None:
            self.mark_available = False
            self.supervisor.halt("mark unavailable")
            return
        total = Decimal("0")
        marked = False
        for position in self.positions.positions.values():
            if position.quantity <= 0 or position.vwap is None:
                continue
            if position.instrument_id != book.instrument_id:
                continue
            mark = (book.bid - position.vwap) * Decimal(position.quantity) * Decimal(self.multiplier)
            total += mark - position.open_fees - self.fees.per_contract_close * Decimal(position.quantity)
            marked = True
        if not marked:
            self.mark_available = False
            return
        self.ledger.mark_unrealized(total)
        self.mark_available = True
        mark_key = (
            f"phase7-mark-{clock.utc_ns}-{book.instrument_id}"
            if event_seq is None
            else f"phase7-mark-{clock.utc_ns}-{event_seq}-{book.instrument_id}"
        )
        self.journal.append(
            event_key=mark_key,
            kind="phase7_mark",
            payload={
                "utc_ns": clock.utc_ns,
                "instrument_id": book.instrument_id,
                "unrealized_pnl": format(total, "f"),
                "event_seq": event_seq,
            },
        )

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
        self.started = False
        self.applied_fill_ids = set()
        self.mark_available = False
        self.entry_horizon = {}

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
                self.started = True
            self.supervisor.apply(event)
            return
        if kind == "phase7_reconcile_runtime":
            self.supervisor.mark_warming()
            self.supervisor.mark_ready()
            self.reconciled = True
            self.health_ok = bool(payload.get("health_ok"))
            return
        if kind == "phase7_day_open":
            self.ledger.ensure_session_day(int(payload["utc_ns"]))
            return
        if kind == "phase7_day":
            self.ledger.roll_session_day(int(payload["utc_ns"]))
            return
        if kind == "phase7_settlement":
            for item in payload.get("credits") or ():
                if isinstance(item, dict):
                    self.ledger.apply_settlement_credit(str(item["credit_id"]), Decimal(str(item["amount"])))
            return
        if kind == "phase7_entry_meta":
            self.entry_horizon[str(payload["order_id"])] = int(payload.get("horizon_seconds") or 0)
            return
        if kind == "phase7_mark":
            self.ledger.mark_unrealized(Decimal(str(payload["unrealized_pnl"])))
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
            self._apply_new_fills(
                order,
                clock=ClockSample(
                    utc_ns=int(payload["utc_ns"]),
                    mono_ns=1,
                    clock_domain_id=order.intent.clock_domain_id,
                ),
            )
            return
        if kind == "phase7_unresolved":
            self.positions.mark_unresolved(str(payload["instrument_id"]))
            return
        if kind == "phase7_timeout":
            return

    def _restore_position_meta(self) -> None:
        for order in self.orders.orders.values():
            if order.intent.side is not Side.BUY:
                continue
            position = self.positions.positions.get(order.intent.instrument_id)
            if position is None:
                continue
            position.reservation_id = order.reservation_id
            position.horizon_seconds = self.entry_horizon.get(order.order_id, position.horizon_seconds)
            position.session_decision_end_ns = order.intent.decision_end_ns

    def _apply_due_settlements(self, now_ns: int) -> None:
        due = self.ledger.due_settlements(now_ns)
        if not due:
            return
        self.journal.append(
            event_key=f"phase7-settlement-{now_ns}-{due[0].credit_id}",
            kind="phase7_settlement",
            payload={
                "utc_ns": now_ns,
                "credits": [{"credit_id": item.credit_id, "amount": format(item.amount, "f")} for item in due],
            },
        )
        self.ledger.apply_settlements(now_ns)

    def _ensure_day(self, now_ns: int) -> None:
        if self.ledger.session_day is not None:
            return
        self.ledger.ensure_session_day(now_ns)
        self.journal.append(
            event_key=f"phase7-day-open-{now_ns}",
            kind="phase7_day_open",
            payload={
                "utc_ns": now_ns,
                "session_day": self.ledger.session_day.isoformat() if self.ledger.session_day else None,
                "start_of_day_equity": format(self.ledger.start_of_day_equity, "f"),
                "start_of_day_realized": format(self.ledger.start_of_day_realized, "f"),
            },
        )

    def _record_unresolved(self, instrument_id: str, clock: ClockSample, reason: str) -> None:
        self.positions.mark_unresolved(instrument_id)
        self.journal.append(
            event_key=f"phase7-unresolved-{instrument_id}-{clock.utc_ns}",
            kind="phase7_unresolved",
            payload={"instrument_id": instrument_id, "reason": reason, "utc_ns": clock.utc_ns},
        )
        self.supervisor.halt("unresolved exit")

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

    def _health_matches(self, health: HealthSample, clock: ClockSample) -> bool:
        return (
            health.utc_ns == clock.utc_ns
            and health.mono_ns == clock.mono_ns
            and health.clock_domain_id == clock.clock_domain_id
        )

    def _health_or_legacy(
        self,
        clock: ClockSample,
        *,
        health: HealthSample | None,
        health_ok: bool | None,
    ) -> HealthSample:
        if health is not None:
            return health
        return HealthSample(
            utc_ns=clock.utc_ns,
            mono_ns=clock.mono_ns,
            clock_domain_id=clock.clock_domain_id,
            ready=bool(health_ok),
            reasons=() if health_ok else ("health not ready",),
        )

    def _same_entry_retry(
        self,
        existing: PaperOrder,
        *,
        decision: ResearchDecision | None,
        contract: ResearchContract | None,
        book: ResearchBook | None,
    ) -> bool:
        if decision is None or contract is None or book is None:
            return False
        return (
            existing.intent.side is Side.BUY
            and existing.intent.instrument_id == decision.instrument_id
            and existing.intent.limit_price == decision.buy_limit
            and existing.intent.instrument_id == contract.instrument_id
            and existing.intent.instrument_id == book.instrument_id
            and decision.buy_limit == book.ask
        )

    def _quote_reason(
        self,
        book: ResearchBook,
        *,
        clock: ClockSample,
        health: HealthSample | None,
    ) -> str | None:
        if health is None or not health.ready or not self._health_matches(health, clock):
            return "paired current health is required"
        return self._exit_quote_reason(book, clock=clock)

    def _exit_quote_reason(self, book: ResearchBook | None, *, clock: ClockSample) -> str | None:
        if book is None or book.bid is None:
            return "no contemporaneous bid; liquidation not invented"
        if book.clock_domain_id != clock.clock_domain_id:
            return "clock domain mismatch"
        causal = _causal_book(book, now_ns=clock.utc_ns, clock_domain_id=clock.clock_domain_id)
        if causal is not None:
            return causal
        if book.ask < book.bid or book.bid_size <= 0 or book.ask_size <= 0:
            return "stale, crossed, or invalid book"
        if not book.observational_fresh or not book.observational_skew_ok:
            return "stale inputs disable entries"
        return None

    def _fill_eligible(
        self,
        order: PaperOrder,
        book: ResearchBook | None,
        *,
        clock: ClockSample,
        health: HealthSample | None,
    ) -> bool:
        if book is None:
            return False
        if order.intent.side is Side.BUY:
            if self._quote_reason(book, clock=clock, health=health) is not None:
                return False
        elif self._exit_quote_reason(book, clock=clock) is not None:
            return False
        if book.instrument_id != order.intent.instrument_id:
            return False
        if not in_session(clock.utc_ns):
            return False
        if clock.utc_ns >= order.intent.decision_end_ns:
            return False
        return True

    def _run(self, reason: str, action):
        with self._lock:
            self._require_writer()
            before = self.journal.append_count
            try:
                return action()
            except SimulatedCrash:
                self.inconsistent = True
                raise
            except RuntimeInconsistent:
                raise
            except Exception:
                if self.journal.append_count > before:
                    self._poison(reason)
                raise

    def _require_writer(self) -> None:
        if self.closed:
            raise RuntimeError("paper runtime is closed")
        with _WRITERS_GUARD:
            if _OWNERS.get(self._owner_key) != id(self):
                raise RuntimeError("paper runtime is closed")
        self._require_consistent()

    def _require_consistent(self) -> None:
        if self.inconsistent:
            raise RuntimeInconsistent("runtime memory is inconsistent with durable journal")

    def _poison(self, reason: str) -> None:
        self.inconsistent = True
        self.supervisor.halt(reason)
