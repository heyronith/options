"""Simulated cash-account ledger. Broker balances are never used."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal

from optionsbeta.market_data.sessions import market_date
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
    open_premium: Decimal = Decimal("0")
    session_day: date | None = None
    start_of_day_equity: Decimal = STARTING_EQUITY
    start_of_day_realized: Decimal = Decimal("0")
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
            "open_premium": format(self.open_premium, "f"),
            "session_day": None if self.session_day is None else self.session_day.isoformat(),
            "start_of_day_equity": format(self.start_of_day_equity, "f"),
            "start_of_day_realized": format(self.start_of_day_realized, "f"),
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
            open_premium=Decimal(str(payload.get("open_premium") or "0")),
            start_of_day_equity=Decimal(str(payload.get("start_of_day_equity") or payload["starting_equity"])),
            start_of_day_realized=Decimal(str(payload.get("start_of_day_realized") or "0")),
        )
        session_day = payload.get("session_day")
        if session_day:
            ledger.session_day = date.fromisoformat(str(session_day))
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

    def invested_and_reserved(self) -> Decimal:
        return self.reserved + self.open_premium

    def available_settled(self) -> Decimal:
        return self.settled_cash - self.reserved

    def ensure_session_day(self, now_ns: int) -> None:
        day = market_date(now_ns)
        if self.session_day is None:
            self.session_day = day
            self.start_of_day_equity = self.cash + self.open_premium
            self.start_of_day_realized = self.realized_pnl

    def roll_session_day(self, now_ns: int) -> None:
        day = market_date(now_ns)
        if self.session_day is None:
            self.ensure_session_day(now_ns)
            return
        if day == self.session_day:
            return
        if day < self.session_day:
            raise LedgerError("session day cannot move backward")
        if self.unknown_settlement:
            raise LedgerError("unknown settlement blocks day rollover")
        self.apply_settlements(now_ns)
        self.session_day = day
        self.start_of_day_equity = self.cash + self.open_premium
        self.start_of_day_realized = self.realized_pnl
        self.daily_loss = Decimal("0")
        self._refresh_daily_loss()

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

    def trim_reservation(self, reservation_id: str, keep: Decimal) -> None:
        item = self.reservations.get(reservation_id)
        if item is None:
            return
        if keep < 0 or keep > item.remaining:
            raise LedgerError("reservation trim is invalid")
        released = item.remaining - keep
        item.remaining = keep
        self.reserved -= released
        if item.remaining == 0:
            self.reservations.pop(reservation_id, None)

    def record_buy(self, *, reservation_id: str, cost: Decimal, premium: Decimal) -> None:
        self.consume_reservation(reservation_id, cost)
        self.open_premium += premium
        self._refresh_daily_loss()

    def record_sell_proceeds(self, *, credit_id: str, proceeds: Decimal, trade_ns: int) -> None:
        try:
            settle_ns = settlement_open_ns(trade_ns)
        except SettlementUnknown:
            self.unknown_settlement = True
            raise
        if credit_id in self.unsettled:
            raise LedgerError("duplicate settlement credit")
        self.cash += proceeds
        if proceeds >= 0:
            self.unsettled[credit_id] = UnsettledCredit(
                credit_id=credit_id,
                amount=proceeds,
                trade_ns=trade_ns,
                settle_ns=settle_ns,
            )
        else:
            debit = -proceeds
            if debit > self.settled_cash:
                self.unknown_settlement = True
                raise LedgerError("negative proceeds exceed settled cash")
            self.settled_cash -= debit

    def record_close_premium(self, premium: Decimal) -> None:
        if premium < 0 or premium > self.open_premium:
            raise LedgerError("closing premium exceeds open exposure")
        self.open_premium -= premium

    def due_settlements(self, now_ns: int) -> tuple[UnsettledCredit, ...]:
        return tuple(item for item in self.unsettled.values() if now_ns >= item.settle_ns)

    def apply_settlements(self, now_ns: int) -> tuple[UnsettledCredit, ...]:
        due = self.due_settlements(now_ns)
        for item in due:
            self.settled_cash += item.amount
            del self.unsettled[item.credit_id]
        return due

    def apply_settlement_credit(self, credit_id: str, amount: Decimal) -> None:
        item = self.unsettled.get(credit_id)
        if item is None:
            return
        if item.amount != amount:
            raise LedgerError("settlement credit amount mismatch")
        self.settled_cash += item.amount
        del self.unsettled[credit_id]

    def record_realized(self, pnl: Decimal) -> None:
        self.realized_pnl += pnl
        self._refresh_daily_loss()

    def mark_unrealized(self, pnl: Decimal) -> None:
        self.unrealized_pnl = pnl
        self._refresh_daily_loss()

    def daily_realized(self) -> Decimal:
        return self.realized_pnl - self.start_of_day_realized

    def _refresh_daily_loss(self) -> None:
        net = self.daily_realized() + self.unrealized_pnl
        self.daily_loss = Decimal("0") if net >= 0 else -net
