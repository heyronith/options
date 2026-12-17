"""Paper order manager with idempotent client IDs and persist-before-side-effect."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from decimal import Decimal

from optionsbeta.execution.journal import PaperJournal
from optionsbeta.execution.order_state_machine import OrderState, OrderStateMachine, OrderTransitionError
from optionsbeta.execution.paper_adapter import PaperAdapter
from optionsbeta.risk.capital_ledger import CapitalLedger
from optionsbeta.risk.types import FillIdentity
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.fills import LiquidityLedger
from optionsbeta.strategy.types import FillStatus, LimitIntent, ResearchBook, Side


class OrderIdentityConflict(ValueError):
    """Client order identity reused with a conflicting payload."""


@dataclass
class PaperOrder:
    order_id: str
    intent: LimitIntent
    machine: OrderStateMachine
    reservation_id: str
    reserved: Decimal
    filled_qty: int = 0
    remaining_qty: int = 0
    fills: list[FillIdentity] = field(default_factory=list)
    unknown: bool = False
    cancel_pending: bool = False

    def dump(self) -> dict[str, object]:
        return {
            "state": self.machine.state.value,
            "reservation_id": self.reservation_id,
            "reserved": format(self.reserved, "f"),
            "filled_qty": self.filled_qty,
            "remaining_qty": self.remaining_qty,
            "unknown": self.unknown,
            "cancel_pending": self.cancel_pending,
            "intent": self.intent.model_dump(mode="json"),
            "fills": [fill.model_dump(mode="json") for fill in self.fills],
        }


class OrderManager:
    def __init__(
        self,
        *,
        adapter: PaperAdapter,
        ledger: CapitalLedger,
        journal: PaperJournal,
        fees: VerifiedFeeSchedule,
        multiplier: int = 100,
    ) -> None:
        self.adapter = adapter
        self.ledger = ledger
        self.journal = journal
        self.fees = fees
        self.multiplier = multiplier
        self.orders: dict[str, PaperOrder] = {}
        self.liquidity = LiquidityLedger()
        self._seq = 0
        self.crash_after: str | None = None

    def pending_entries(self) -> int:
        return sum(
            1
            for order in self.orders.values()
            if order.intent.side is Side.BUY and order.machine.working
        )

    def pending_sells(self, instrument_id: str) -> int:
        return sum(
            order.remaining_qty
            for order in self.orders.values()
            if order.intent.side is Side.SELL
            and order.intent.instrument_id == instrument_id
            and order.machine.working
        )

    def unknown_orders(self) -> bool:
        return any(order.machine.state is OrderState.UNKNOWN or order.unknown for order in self.orders.values())

    def close_fee_keep(self, quantity: int) -> Decimal:
        return self.fees.per_contract_close * Decimal(quantity)

    def submit_entry(
        self,
        *,
        order_id: str,
        intent: LimitIntent,
        reserve: Decimal,
        clock_utc_ns: int,
    ) -> PaperOrder:
        return self._submit(
            order_id=order_id,
            intent=intent,
            reserve=reserve,
            clock_utc_ns=clock_utc_ns,
            kind="entry",
        )

    def submit_exit(
        self,
        *,
        order_id: str,
        intent: LimitIntent,
        clock_utc_ns: int,
    ) -> PaperOrder:
        return self._submit(
            order_id=order_id,
            intent=intent,
            reserve=Decimal("0"),
            clock_utc_ns=clock_utc_ns,
            kind="exit",
        )

    def _submit(
        self,
        *,
        order_id: str,
        intent: LimitIntent,
        reserve: Decimal,
        clock_utc_ns: int,
        kind: str,
    ) -> PaperOrder:
        existing = self.orders.get(order_id)
        if existing is not None:
            if existing.intent.model_dump(mode="json") != intent.model_dump(mode="json"):
                raise OrderIdentityConflict("order identity reused with a conflicting intent")
            return existing
        if not self.adapter.paper_submission_enabled:
            from optionsbeta.execution.paper_adapter import LiveRoutingForbidden

            raise LiveRoutingForbidden("paper submission is disabled")
        payload = {
            "order_id": order_id,
            "reservation_id": order_id if kind == "entry" else "",
            "amount": format(reserve, "f"),
            "utc_ns": clock_utc_ns,
            "kind": kind,
            "intent": intent.model_dump(mode="json"),
        }
        self.journal.append(event_key=f"phase7-reserve-{order_id}", kind="phase7_reserve", payload=payload)
        self._maybe_crash("after_journal_reserve")
        if kind == "entry":
            self.ledger.reserve(order_id, reserve)
        self._maybe_crash("after_memory_reserve")
        machine = OrderStateMachine()
        machine.transition(OrderState.RISK_APPROVED)
        order = PaperOrder(
            order_id=order_id,
            intent=intent,
            machine=machine,
            reservation_id=order_id if kind == "entry" else "",
            reserved=reserve,
            remaining_qty=intent.quantity,
        )
        self.orders[order_id] = order
        self.journal.append(
            event_key=f"phase7-submit-{order_id}",
            kind="phase7_submit",
            payload={"order_id": order_id, "state": OrderState.RISK_APPROVED.value, "utc_ns": clock_utc_ns, "intent": intent.model_dump(mode="json")},
        )
        self._maybe_crash("after_journal_submit")
        machine.transition(OrderState.SUBMITTING)
        ack = self.adapter.submit(order_id)
        machine.transition(ack)
        machine.transition(self.adapter.acknowledge_working())
        self.journal.append(
            event_key=f"phase7-working-{order_id}",
            kind="phase7_working",
            payload={"order_id": order_id, "state": machine.state.value, "utc_ns": clock_utc_ns},
        )
        self._maybe_crash("after_journal_working")
        return order

    def apply_book(
        self,
        order_id: str,
        book: ResearchBook | None,
        *,
        now_ns: int,
        fill_eligible: bool = True,
    ) -> PaperOrder:
        order = self.orders[order_id]
        if order.machine.terminal:
            return order
        if order.machine.state is OrderState.UNKNOWN or order.unknown:
            return order
        if not fill_eligible:
            valid_until = order.intent.valid_until_ns if order.intent.valid_until_ns is not None else order.intent.timeout_ns
            if now_ns >= order.intent.timeout_ns or now_ns >= order.intent.decision_end_ns or now_ns >= valid_until:
                self._timeout_to_cancel(order, now_ns=now_ns)
            return order
        result = self.adapter.fill(
            order.intent,
            book,
            self.liquidity,
            now_ns=now_ns,
            session_or_contract_eligible=True,
        )
        if result.status is FillStatus.TIMEOUT:
            self._timeout_to_cancel(order, now_ns=now_ns)
            return order
        if result.status in {FillStatus.FILLED, FillStatus.PARTIAL} and result.filled_qty > 0:
            if result.fill_price is None:
                raise RuntimeError("paper fill is missing a price")
            if result.filled_qty > order.remaining_qty:
                raise RuntimeError("fill quantity exceeds remaining order quantity")
            self._seq += 1
            consideration = Decimal(result.fill_price) * Decimal(result.filled_qty)
            fill = FillIdentity(
                fill_id=f"{order_id}-{self._seq}",
                order_id=order_id,
                instrument_id=order.intent.instrument_id,
                quantity=result.filled_qty,
                price=result.fill_price,
                consideration=consideration,
                utc_ns=now_ns,
                liquidity_identity=result.liquidity_identity,
            )
            cost = consideration * Decimal(self.multiplier) + self.fees.per_contract_open * Decimal(
                result.filled_qty
            )
            payload = {
                "fill_id": fill.fill_id,
                "order_id": order_id,
                "quantity": fill.quantity,
                "price": format(fill.price, "f"),
                "consideration": format(fill.consideration, "f"),
                "utc_ns": now_ns,
                "seq": self._seq,
                "remaining_qty": result.remaining_qty,
                "side": order.intent.side.value,
                "cost": format(cost, "f"),
                "premium": format(consideration * Decimal(self.multiplier), "f"),
                "liquidity_identity": None
                if result.liquidity_identity is None
                else list(result.liquidity_identity),
                "fill": fill.model_dump(mode="json"),
            }
            self.journal.append(
                event_key=f"phase7-fill-{fill.fill_id}",
                kind="phase7_fill",
                payload=payload,
            )
            self._maybe_crash("after_journal_fill")
            self._apply_fill_memory(order, payload, replay=False)
            self._maybe_crash("after_memory_fill")
        return order

    def _apply_fill_memory(
        self,
        order: PaperOrder,
        payload: dict[str, object],
        *,
        replay: bool,
    ) -> None:
        fill = FillIdentity.model_validate(payload["fill"])
        if any(existing.fill_id == fill.fill_id for existing in order.fills):
            return
        if order.intent.side is Side.BUY:
            self.ledger.record_buy(
                reservation_id=order.reservation_id,
                cost=Decimal(str(payload["cost"])),
                premium=Decimal(str(payload["premium"])),
            )
        order.fills.append(fill)
        order.filled_qty += int(payload["quantity"])
        order.remaining_qty = int(payload["remaining_qty"])
        self._seq = max(self._seq, int(payload.get("seq") or 0))
        if replay and payload.get("liquidity_identity") is not None:
            identity = tuple(payload["liquidity_identity"])  # type: ignore[arg-type]
            self.liquidity.restore_consume(
                identity=identity,
                side=order.intent.side,
                quantity=int(payload["quantity"]),
            )
        if order.cancel_pending or order.machine.state is OrderState.CANCEL_PENDING:
            if order.remaining_qty == 0:
                order.machine.transition(OrderState.FILLED)
                order.cancel_pending = False
            elif order.machine.state is not OrderState.CANCEL_PENDING:
                order.machine.transition(OrderState.CANCEL_PENDING)
            return
        target = OrderState.FILLED if order.remaining_qty == 0 else OrderState.PARTIALLY_FILLED
        if order.machine.state is not target:
            order.machine.transition(target)

    def _timeout_to_cancel(self, order: PaperOrder, *, now_ns: int) -> None:
        if order.machine.terminal:
            return
        if order.machine.state is OrderState.UNKNOWN:
            return
        self.journal.append(
            event_key=f"phase7-timeout-{order.order_id}-{now_ns}",
            kind="phase7_timeout",
            payload={"order_id": order.order_id, "utc_ns": now_ns, "remaining_qty": order.remaining_qty},
        )
        self.request_cancel(order.order_id, now_ns=now_ns)
        try:
            self.confirm_cancel(order.order_id, now_ns=now_ns)
        except OrderTransitionError:
            self.mark_unknown(order.order_id, now_ns=now_ns)

    def request_cancel(self, order_id: str, *, now_ns: int) -> PaperOrder:
        order = self.orders[order_id]
        if order.machine.terminal:
            return order
        if order.machine.state is OrderState.UNKNOWN:
            return order
        if order.machine.state is not OrderState.CANCEL_PENDING:
            self.journal.append(
                event_key=f"phase7-cancel-pending-{order_id}-{now_ns}",
                kind="phase7_cancel_pending",
                payload={"order_id": order_id, "utc_ns": now_ns},
            )
            order.machine.transition(OrderState.CANCEL_PENDING)
        order.cancel_pending = True
        return order

    def confirm_cancel(self, order_id: str, *, now_ns: int) -> PaperOrder:
        order = self.orders[order_id]
        if order.machine.state is OrderState.FILLED:
            return order
        if order.machine.state is OrderState.UNKNOWN:
            raise OrderTransitionError("UNKNOWN cannot be confirmed canceled without fill evidence")
        if order.machine.state is OrderState.CANCEL_PENDING:
            self.journal.append(
                event_key=f"phase7-canceled-{order_id}",
                kind="phase7_canceled",
                payload={"order_id": order_id, "utc_ns": now_ns, "remaining_qty": order.remaining_qty},
            )
            self._apply_cancel_memory(order)
        return order

    def _apply_cancel_memory(self, order: PaperOrder) -> None:
        if order.machine.state is not OrderState.CANCELED:
            order.machine.transition(OrderState.CANCELED)
        order.cancel_pending = False
        order.intent = order.intent.model_copy(update={"cancelled": True})
        if order.intent.side is Side.BUY and order.reservation_id:
            keep = self.close_fee_keep(order.filled_qty)
            if keep > 0:
                self.ledger.trim_reservation(order.reservation_id, keep)
            else:
                self.ledger.release_reservation(order.reservation_id)

    def mark_unknown(self, order_id: str, *, now_ns: int) -> PaperOrder:
        order = self.orders[order_id]
        self.journal.append(
            event_key=f"phase7-unknown-{order_id}",
            kind="phase7_unknown",
            payload={"order_id": order_id, "utc_ns": now_ns},
        )
        if order.machine.state is not OrderState.UNKNOWN:
            order.machine.transition(OrderState.UNKNOWN)
        order.unknown = True
        return order

    def reconcile_unknown(
        self,
        order_id: str,
        *,
        now_ns: int,
        fills: tuple[FillIdentity, ...] = (),
        remaining_qty: int,
        canceled: bool = False,
        rejected: bool = False,
    ) -> PaperOrder:
        order = self.orders[order_id]
        if order.machine.state is not OrderState.UNKNOWN:
            return order
        filled_qty = sum(fill.quantity for fill in fills)
        self._validate_reconcile_fills(order, fills=fills, remaining_qty=remaining_qty, now_ns=now_ns, canceled=canceled, rejected=rejected)
        conserved = order.filled_qty + filled_qty + remaining_qty
        if conserved != order.intent.quantity:
            raise ValueError("unknown reconciliation requires fill and remaining evidence")
        if filled_qty > 0 and any(fill.order_id != order_id for fill in fills):
            raise ValueError("unknown reconciliation fills must belong to the order")
        resolved = OrderState.WORKING
        total_filled = order.filled_qty + filled_qty
        if rejected:
            resolved = OrderState.REJECTED
        elif canceled and total_filled == 0:
            resolved = OrderState.CANCELED
        elif remaining_qty == 0 and total_filled == order.intent.quantity:
            resolved = OrderState.FILLED
        elif total_filled > 0:
            resolved = OrderState.PARTIALLY_FILLED
        self.journal.append(
            event_key=f"phase7-reconcile-{order_id}-{resolved.value}",
            kind="phase7_reconcile",
            payload={
                "order_id": order_id,
                "state": resolved.value,
                "utc_ns": now_ns,
                "remaining_qty": remaining_qty,
                "canceled": canceled,
                "rejected": rejected,
                "fills": [fill.model_dump(mode="json") for fill in fills],
            },
        )
        self._apply_reconcile_memory(order, fills=fills, remaining_qty=remaining_qty, resolved=resolved, canceled=canceled)
        return order

    def _apply_reconcile_memory(
        self,
        order: PaperOrder,
        *,
        fills: tuple[FillIdentity, ...],
        remaining_qty: int,
        resolved: OrderState,
        canceled: bool,
    ) -> None:
        known = {fill.fill_id for fill in order.fills}
        for fill in fills:
            if fill.fill_id in known:
                continue
            order.fills.append(fill)
            order.filled_qty += fill.quantity
            if order.intent.side is Side.BUY:
                cost = fill.consideration * Decimal(self.multiplier) + self.fees.per_contract_open * Decimal(
                    fill.quantity
                )
                self.ledger.record_buy(
                    reservation_id=order.reservation_id,
                    cost=cost,
                    premium=fill.consideration * Decimal(self.multiplier),
                )
            self.liquidity.restore_consume(
                identity=fill.liquidity_identity,
                side=order.intent.side,
                quantity=fill.quantity,
            )
        order.remaining_qty = remaining_qty
        if canceled:
            if order.machine.state is OrderState.UNKNOWN:
                if order.filled_qty == 0:
                    order.machine.transition(OrderState.CANCELED)
                else:
                    order.machine.transition(OrderState.PARTIALLY_FILLED)
                    order.machine.transition(OrderState.CANCEL_PENDING)
                    order.machine.transition(OrderState.CANCELED)
            elif order.machine.state is OrderState.PARTIALLY_FILLED:
                order.machine.transition(OrderState.CANCEL_PENDING)
                order.machine.transition(OrderState.CANCELED)
            elif order.machine.state is OrderState.WORKING:
                order.machine.transition(OrderState.CANCEL_PENDING)
                order.machine.transition(OrderState.CANCELED)
            elif order.machine.state is OrderState.CANCEL_PENDING:
                order.machine.transition(OrderState.CANCELED)
            order.remaining_qty = 0
            order.cancel_pending = False
            order.intent = order.intent.model_copy(update={"cancelled": True})
        elif order.machine.state is not resolved:
            order.machine.transition(resolved)
        order.unknown = False
        terminal = None
        if order.machine.state is OrderState.FILLED:
            terminal = "filled"
        elif order.machine.state is OrderState.CANCELED:
            terminal = "cancelled"
        elif order.machine.state is OrderState.REJECTED:
            terminal = "rejected"
        self.liquidity.restore_intent(order.intent.intent_id, remaining=order.remaining_qty, terminal=terminal)
        if order.machine.state in {OrderState.CANCELED, OrderState.REJECTED}:
            if order.intent.side is Side.BUY and order.reservation_id:
                keep = self.close_fee_keep(order.filled_qty)
                if keep > 0:
                    self.ledger.trim_reservation(order.reservation_id, keep)
                else:
                    self.ledger.release_reservation(order.reservation_id)

    def restore_intent_state(self) -> None:
        for order in self.orders.values():
            terminal = None
            if order.machine.state is OrderState.FILLED:
                terminal = "filled"
            elif order.machine.state is OrderState.CANCELED:
                terminal = "cancelled"
            elif order.machine.state is OrderState.REJECTED:
                terminal = "rejected"
            elif order.remaining_qty <= 0:
                terminal = "filled"
            self.liquidity.restore_intent(
                order.intent.intent_id,
                remaining=order.remaining_qty,
                terminal=terminal,
            )

    def _validate_reconcile_fills(
        self,
        order: PaperOrder,
        *,
        fills: tuple[FillIdentity, ...],
        remaining_qty: int,
        now_ns: int,
        canceled: bool,
        rejected: bool,
    ) -> None:
        if rejected and (fills or order.filled_qty > 0 or remaining_qty != order.intent.quantity):
            raise ValueError("rejected reconciliation cannot include fills or residual quantity")
        if canceled and not self._has_cancel_evidence(order.order_id):
            raise ValueError("canceled reconciliation requires authoritative cancellation evidence")
        if fills and any(not self._committed_simulator_fill(order, fill) for fill in fills):
            raise ValueError("reconciliation may apply only committed simulator fill evidence")
        seen: set[str] = set()
        last_ns = order.fills[-1].utc_ns if order.fills else order.intent.submit_ns
        global_ids = {existing.fill_id for item in self.orders.values() for existing in item.fills}
        for fill in fills:
            if fill.fill_id in seen or fill.fill_id in global_ids:
                raise ValueError("reconciliation fill identities must be unique")
            seen.add(fill.fill_id)
            if fill.order_id != order.order_id or fill.instrument_id != order.intent.instrument_id:
                raise ValueError("reconciliation fill identity does not match the order")
            if fill.quantity <= 0 or fill.consideration != fill.price * Decimal(fill.quantity):
                raise ValueError("reconciliation fill notional is inconsistent")
            deadline = order.intent.timeout_ns
            if order.intent.valid_until_ns is not None:
                deadline = min(deadline, order.intent.valid_until_ns)
            deadline = min(deadline, order.intent.decision_end_ns)
            if fill.utc_ns < order.intent.arrival_ns or fill.utc_ns > now_ns or fill.utc_ns < last_ns:
                raise ValueError("reconciliation fill chronology is invalid")
            if fill.utc_ns >= deadline:
                raise ValueError("reconciliation fill is outside deadline eligibility")
            last_ns = fill.utc_ns
            if order.intent.side is Side.BUY and fill.price > order.intent.limit_price:
                raise ValueError("reconciliation fill exceeds the buy limit")
            if order.intent.side is Side.SELL and fill.price < order.intent.limit_price:
                raise ValueError("reconciliation fill is below the sell limit")
            self._require_liquidity_proof(order, fill)
        filled_qty = sum(fill.quantity for fill in fills)
        if remaining_qty < 0 or order.filled_qty + filled_qty > order.intent.quantity:
            raise ValueError("reconciliation quantity is invalid")
        if order.filled_qty + filled_qty + remaining_qty != order.intent.quantity:
            raise ValueError("unknown reconciliation requires fill and remaining evidence")

    def _require_liquidity_proof(self, order: PaperOrder, fill: FillIdentity) -> None:
        identity = fill.liquidity_identity
        if identity is None:
            raise ValueError("reconciliation requires causal liquidity identity")
        values = tuple(identity)
        if len(values) != 6:
            raise ValueError("reconciliation liquidity identity is not simulator proof")
        instrument_id, quote_time_ns, bid, ask, bid_size, ask_size = values
        if str(instrument_id) != fill.instrument_id or int(quote_time_ns) > fill.utc_ns:
            raise ValueError("reconciliation liquidity identity is not simulator proof")
        displayed = int(ask_size if order.intent.side is Side.BUY else bid_size)
        quoted = Decimal(str(ask if order.intent.side is Side.BUY else bid))
        if displayed < fill.quantity or quoted != fill.price:
            raise ValueError("reconciliation liquidity identity does not match the fill")
        consumed = self.liquidity.consumed_size(values, side=order.intent.side)
        if displayed - consumed < fill.quantity:
            raise ValueError("reconciliation cannot reconsume displayed liquidity")

    def _committed_simulator_fill(self, order: PaperOrder, fill: FillIdentity) -> bool:
        for item in self.journal.events():
            if item["kind"] != "phase7_fill":
                continue
            payload = json.loads(str(item["payload_json"]))
            committed = payload.get("fill")
            if not isinstance(committed, dict):
                continue
            if str(committed.get("fill_id")) != fill.fill_id:
                continue
            return (
                str(payload.get("order_id")) == order.order_id
                and str(committed.get("order_id")) == fill.order_id
                and str(committed.get("instrument_id")) == fill.instrument_id
                and int(committed.get("quantity") or 0) == fill.quantity
                and Decimal(str(committed.get("price"))) == fill.price
                and Decimal(str(committed.get("consideration"))) == fill.consideration
                and int(committed.get("utc_ns") or 0) == fill.utc_ns
                and tuple(committed.get("liquidity_identity") or ()) == tuple(fill.liquidity_identity or ())
            )
        return False

    def _has_cancel_evidence(self, order_id: str) -> bool:
        for item in self.journal.events():
            if item["kind"] not in {"phase7_timeout", "phase7_cancel_pending", "phase7_canceled"}:
                continue
            payload = json.loads(str(item["payload_json"]))
            if str(payload.get("order_id")) == order_id:
                return True
        return False

    def restore_order(self, order_id: str, payload: dict[str, object]) -> None:
        intent = LimitIntent.model_validate(payload["intent"])
        machine = OrderStateMachine.restore(OrderState(str(payload["state"])))
        order = PaperOrder(
            order_id=order_id,
            intent=intent,
            machine=machine,
            reservation_id=str(payload.get("reservation_id") or ""),
            reserved=Decimal(str(payload.get("reserved") or "0")),
            filled_qty=int(payload.get("filled_qty") or 0),
            remaining_qty=int(payload.get("remaining_qty") or 0),
            unknown=bool(payload.get("unknown")),
            cancel_pending=bool(payload.get("cancel_pending")),
        )
        order.fills = [FillIdentity.model_validate(fill) for fill in payload.get("fills") or ()]
        self.orders[order_id] = order
        for fill in order.fills:
            self._seq = max(self._seq, _seq_from_fill_id(fill.fill_id))

    def _maybe_crash(self, boundary: str) -> None:
        if self.crash_after == boundary:
            raise SimulatedCrash(boundary)


def filled_qty_of(order: PaperOrder) -> int:
    return order.filled_qty


def _seq_from_fill_id(fill_id: str) -> int:
    suffix = fill_id.rsplit("-", 1)[-1]
    return int(suffix) if suffix.isdigit() else 0


class SimulatedCrash(RuntimeError):
    """Injected crash at a persist/apply boundary."""
