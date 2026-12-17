"""Paper order manager with idempotent client IDs and persist-before-side-effect."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

from optionsbeta.execution.journal import PaperJournal
from optionsbeta.execution.order_state_machine import OrderState, OrderStateMachine
from optionsbeta.execution.paper_adapter import PaperAdapter
from optionsbeta.risk.capital_ledger import CapitalLedger
from optionsbeta.risk.types import FillIdentity
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.fills import LiquidityLedger
from optionsbeta.strategy.types import FillStatus, LimitIntent, ResearchBook, Side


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

    def pending_entries(self) -> int:
        return sum(
            1
            for order in self.orders.values()
            if order.intent.side is Side.BUY and order.machine.working
        )

    def unknown_orders(self) -> bool:
        return any(order.machine.state is OrderState.UNKNOWN or order.unknown for order in self.orders.values())

    def submit_entry(
        self,
        *,
        order_id: str,
        intent: LimitIntent,
        reserve: Decimal,
        clock_utc_ns: int,
    ) -> PaperOrder:
        existing = self.orders.get(order_id)
        if existing is not None:
            return existing
        self.journal.append(
            event_key=f"phase7-reserve-{order_id}",
            kind="phase7_reserve",
            payload={
                "order_id": order_id,
                "reservation_id": order_id,
                "amount": format(reserve, "f"),
                "utc_ns": clock_utc_ns,
            },
        )
        self.ledger.reserve(order_id, reserve)
        machine = OrderStateMachine()
        machine.transition(OrderState.RISK_APPROVED)
        order = PaperOrder(
            order_id=order_id,
            intent=intent,
            machine=machine,
            reservation_id=order_id,
            reserved=reserve,
            remaining_qty=intent.quantity,
        )
        self.orders[order_id] = order
        self.journal.append(
            event_key=f"phase7-submit-{order_id}",
            kind="phase7_submit",
            payload={"order_id": order_id, "state": OrderState.RISK_APPROVED.value, "utc_ns": clock_utc_ns},
        )
        machine.transition(OrderState.SUBMITTING)
        ack = self.adapter.submit(order_id)
        machine.transition(ack)
        machine.transition(self.adapter.acknowledge_working())
        self.journal.append(
            event_key=f"phase7-working-{order_id}",
            kind="phase7_working",
            payload={"order_id": order_id, "state": machine.state.value, "utc_ns": clock_utc_ns},
        )
        return order

    def apply_book(self, order_id: str, book: ResearchBook | None, *, now_ns: int) -> PaperOrder:
        order = self.orders[order_id]
        if order.machine.terminal:
            return order
        result = self.adapter.fill(
            order.intent,
            book,
            self.liquidity,
            now_ns=now_ns,
            session_or_contract_eligible=True,
        )
        if result.status is FillStatus.TIMEOUT:
            return order
        if result.status in {FillStatus.FILLED, FillStatus.PARTIAL} and result.filled_qty > 0:
            if result.fill_price is None:
                raise RuntimeError("paper fill is missing a price")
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
            self.journal.append(
                event_key=f"phase7-fill-{fill.fill_id}",
                kind="phase7_fill",
                payload={
                    "fill_id": fill.fill_id,
                    "order_id": order_id,
                    "quantity": fill.quantity,
                    "price": format(fill.price, "f"),
                    "consideration": format(fill.consideration, "f"),
                    "utc_ns": now_ns,
                },
            )
            cost = consideration * Decimal(self.multiplier) + self.fees.per_contract_open * Decimal(
                result.filled_qty
            )
            if order.intent.side is Side.BUY:
                self.ledger.record_buy(reservation_id=order.reservation_id, cost=cost)
            order.fills.append(fill)
            order.filled_qty += result.filled_qty
            order.remaining_qty = result.remaining_qty
            target = OrderState.FILLED if result.remaining_qty == 0 else OrderState.PARTIALLY_FILLED
            if order.machine.state is OrderState.CANCEL_PENDING and target is OrderState.FILLED:
                order.machine.transition(OrderState.FILLED)
            elif order.machine.state is not target:
                order.machine.transition(target)
            if order.machine.state is OrderState.FILLED:
                self.ledger.release_reservation(order.reservation_id)
        return order

    def request_cancel(self, order_id: str, *, now_ns: int) -> PaperOrder:
        order = self.orders[order_id]
        if order.machine.terminal:
            return order
        if order.machine.state is not OrderState.CANCEL_PENDING:
            self.journal.append(
                event_key=f"phase7-cancel-pending-{order_id}-{now_ns}",
                kind="phase7_cancel_pending",
                payload={"order_id": order_id, "utc_ns": now_ns},
            )
            order.machine.transition(OrderState.CANCEL_PENDING)
        return order

    def confirm_cancel(self, order_id: str, *, now_ns: int) -> PaperOrder:
        order = self.orders[order_id]
        if order.machine.state is OrderState.FILLED:
            return order
        if order.machine.state is OrderState.CANCEL_PENDING:
            self.journal.append(
                event_key=f"phase7-canceled-{order_id}",
                kind="phase7_canceled",
                payload={"order_id": order_id, "utc_ns": now_ns, "remaining_qty": order.remaining_qty},
            )
            order.machine.transition(OrderState.CANCELED)
            self.ledger.release_reservation(order.reservation_id)
        return order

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

    def reconcile_unknown(self, order_id: str, resolved: OrderState, *, now_ns: int) -> PaperOrder:
        order = self.orders[order_id]
        if order.machine.state is not OrderState.UNKNOWN:
            return order
        self.journal.append(
            event_key=f"phase7-reconcile-{order_id}-{resolved.value}",
            kind="phase7_reconcile",
            payload={"order_id": order_id, "state": resolved.value, "utc_ns": now_ns},
        )
        order.machine.transition(resolved)
        order.unknown = False
        if resolved in {OrderState.CANCELED, OrderState.REJECTED, OrderState.FILLED}:
            self.ledger.release_reservation(order.reservation_id)
        return order
