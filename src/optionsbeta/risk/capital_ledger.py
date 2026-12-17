"""Simulated cash-account ledger. Broker balances are never used."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

from optionsbeta.risk.settlement import SettlementUnknown, settlement_open_ns
from optionsbeta.risk.session_config import STARTING_EQUITY


class LedgerError(ValueError):
    """Capital ledger invariant failed."""


@dataclass
class UnsettledCredit:
    credit_id: str
    amount: Decimal
    trade_ns: int
    settle_ns: int


@dataclass
class Reservation:
    reservation_id: str
    amount: Decimal
    remaining: Decimal


@dataclass
class CapitalLedger:
    starting_equity: Decimal = STARTING_EQUITY
    cash: Decimal = STARTING_EQUITY
    settled_cash: Decimal = STARTING_EQUITY
    reserved: Decimal = Decimal("0")
    realized_pnl: Decimal = Decimal("0")
    unrealized_pnl: Decimal = Decimal("0")
    daily_loss: Decimal = Decimal("0")
    unknown_settlement: bool = False
    reservations: dict[str, Reservation] = field(default_factory=dict)
    unsettled: dict[str, UnsettledCredit] = field(default_factory=dict)

    def snapshot(self) -> dict[str, object]:
        return {
            "starting_equity": format(self.starting_equity, "f"),
            "cash": format(self.cash, "f"),
            "settled_cash": format(self.settled_cash, "f"),
            "reserved": format(self.reserved, "f"),
            "realized_pnl": format(self.realized_pnl, "f"),
            "unrealized_pnl": format(self.unrealized_pnl, "f"),
            "daily_loss": format(self.daily_loss, "f"),
            "unknown_settlement": self.unknown_settlement,
            "reservations": {
                key: {
                    "amount": format(item.amount, "f"),
                    "remaining": format(item.remaining, "f"),
                }
                for key, item in self.reservations.items()
            },
            "unsettled": {
                key: {
                    "amount": format(item.amount, "f"),
                    "trade_ns": item.trade_ns,
                    "settle_ns": item.settle_ns,
                }
                for key, item in self.unsettled.items()
            },
        }

    @classmethod
    def from_snapshot(cls, payload: dict[str, object]) -> CapitalLedger:
        ledger = cls(
            starting_equity=Decimal(str(payload["starting_equity"])),
            cash=Decimal(str(payload["cash"])),
            settled_cash=Decimal(str(payload["settled_cash"])),
            reserved=Decimal(str(payload["reserved"])),
            realized_pnl=Decimal(str(payload["realized_pnl"])),
            unrealized_pnl=Decimal(str(payload["unrealized_pnl"])),
            daily_loss=Decimal(str(payload["daily_loss"])),
            unknown_settlement=bool(payload["unknown_settlement"]),
        )
        reservations = payload.get("reservations") or {}
        unsettled = payload.get("unsettled") or {}
        if not isinstance(reservations, dict) or not isinstance(unsettled, dict):
            raise LedgerError("ledger snapshot reservations are invalid")
        for key, item in reservations.items():
            if not isinstance(item, dict):
                raise LedgerError("reservation snapshot is invalid")
            ledger.reservations[str(key)] = Reservation(
                reservation_id=str(key),
                amount=Decimal(str(item["amount"])),
                remaining=Decimal(str(item["remaining"])),
            )
        for key, item in unsettled.items():
            if not isinstance(item, dict):
                raise LedgerError("unsettled snapshot is invalid")
            ledger.unsettled[str(key)] = UnsettledCredit(
                credit_id=str(key),
                amount=Decimal(str(item["amount"])),
                trade_ns=int(item["trade_ns"]),
                settle_ns=int(item["settle_ns"]),
            )
        return ledger

    def available_settled(self) -> Decimal:
        return self.settled_cash - self.reserved

    def reserve(self, reservation_id: str, amount: Decimal) -> None:
        if self.unknown_settlement:
            raise LedgerError("unknown settlement freezes reservations")
        if reservation_id in self.reservations:
            existing = self.reservations[reservation_id]
            if existing.amount != amount:
                raise LedgerError("reservation identity conflict")
            return
        if amount <= 0:
            raise LedgerError("reservation amount must be positive")
        if amount > self.available_settled():
            raise LedgerError("insufficient settled cash for reservation")
        self.reservations[reservation_id] = Reservation(
            reservation_id=reservation_id,
            amount=amount,
            remaining=amount,
        )
        self.reserved += amount

    def consume_reservation(self, reservation_id: str, amount: Decimal) -> None:
        item = self.reservations.get(reservation_id)
        if item is None:
            raise LedgerError("reservation is missing")
        if amount <= 0 or amount > item.remaining:
            raise LedgerError("reservation consume exceeds remaining")
        item.remaining -= amount
        self.reserved -= amount
        self.cash -= amount
        self.settled_cash -= amount

    def release_reservation(self, reservation_id: str) -> None:
        item = self.reservations.pop(reservation_id, None)
        if item is None:
            return
        self.reserved -= item.remaining
        item.remaining = Decimal("0")

    def record_buy(self, *, reservation_id: str, cost: Decimal) -> None:
        self.consume_reservation(reservation_id, cost)
        self._refresh_daily_loss()

    def record_sell_proceeds(self, *, credit_id: str, proceeds: Decimal, trade_ns: int) -> None:
        if proceeds < 0:
            raise LedgerError("sell proceeds cannot be negative")
        try:
            settle_ns = settlement_open_ns(trade_ns)
        except SettlementUnknown:
            self.unknown_settlement = True
            raise
        if credit_id in self.unsettled:
            raise LedgerError("duplicate settlement credit")
        self.cash += proceeds
        self.unsettled[credit_id] = UnsettledCredit(
            credit_id=credit_id,
            amount=proceeds,
            trade_ns=trade_ns,
            settle_ns=settle_ns,
        )

    def apply_settlements(self, now_ns: int) -> None:
        due = [item for item in self.unsettled.values() if now_ns >= item.settle_ns]
        for item in due:
            self.settled_cash += item.amount
            del self.unsettled[item.credit_id]

    def record_realized(self, pnl: Decimal) -> None:
        self.realized_pnl += pnl
        self._refresh_daily_loss()

    def mark_unrealized(self, pnl: Decimal) -> None:
        self.unrealized_pnl = pnl
        self._refresh_daily_loss()

    def _refresh_daily_loss(self) -> None:
        net = self.realized_pnl + self.unrealized_pnl
        self.daily_loss = Decimal("0") if net >= 0 else -net
