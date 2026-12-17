"""Track simulated fills. Unresolved exits halt entries; no synthetic flatten."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

from optionsbeta.risk.types import FillIdentity
from optionsbeta.strategy.costs import VerifiedFeeSchedule


@dataclass
class OpenPosition:
    instrument_id: str
    quantity: int = 0
    consideration: Decimal = Decimal("0")
    fills: list[FillIdentity] = field(default_factory=list)
    unresolved: bool = False

    @property
    def vwap(self) -> Decimal | None:
        if self.quantity <= 0:
            return None
        return self.consideration / Decimal(self.quantity)


class PositionManager:
    def __init__(self) -> None:
        self.positions: dict[str, OpenPosition] = {}
        self.halt_new_entries = False

    def open_quantity(self) -> int:
        return sum(item.quantity for item in self.positions.values())

    def apply_buy(self, fill: FillIdentity) -> None:
        position = self.positions.setdefault(fill.instrument_id, OpenPosition(fill.instrument_id))
        position.quantity += fill.quantity
        position.consideration += fill.consideration
        position.fills.append(fill)

    def apply_sell(self, fill: FillIdentity, *, fees: VerifiedFeeSchedule, multiplier: int) -> Decimal:
        position = self.positions.get(fill.instrument_id)
        if position is None or fill.quantity > position.quantity:
            raise ValueError("closing fill cannot increase or invent exposure")
        unit = position.consideration / Decimal(position.quantity)
        closed_consideration = unit * Decimal(fill.quantity)
        proceeds = fill.consideration * Decimal(multiplier) - fees.per_contract_close * Decimal(fill.quantity)
        cost = closed_consideration * Decimal(multiplier) + fees.per_contract_open * Decimal(fill.quantity)
        position.quantity -= fill.quantity
        position.consideration -= closed_consideration
        position.fills.append(fill)
        if position.quantity == 0:
            position.consideration = Decimal("0")
        return proceeds - cost

    def mark_unresolved(self, instrument_id: str) -> None:
        position = self.positions.get(instrument_id)
        if position is None or position.quantity <= 0:
            return
        position.unresolved = True
        self.halt_new_entries = True

    def snapshot(self) -> dict[str, object]:
        return {
            "halt_new_entries": self.halt_new_entries,
            "positions": {
                key: {
                    "quantity": item.quantity,
                    "consideration": format(item.consideration, "f"),
                    "unresolved": item.unresolved,
                    "fills": [fill.model_dump(mode="json") for fill in item.fills],
                }
                for key, item in self.positions.items()
            },
        }
