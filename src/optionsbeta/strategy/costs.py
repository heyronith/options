"""Fail-closed verified fees. Unknown schedules never invent a cost."""

from __future__ import annotations

from decimal import Decimal

from pydantic import Field

from optionsbeta.core.schemas import ImmutableModel, NonNegativeDecimal, PositiveDecimal
from optionsbeta.risk.session_config import HARD_RISK_PCT


class CostRejected(ValueError):
    """Fee or reserve inputs are missing or inconsistent."""


class VerifiedFeeSchedule(ImmutableModel):
    version: str = Field(min_length=1)
    per_contract_open: NonNegativeDecimal
    per_contract_close: NonNegativeDecimal
    synthetic: bool = True

    def round_trip_total(self, quantity: int) -> Decimal:
        if quantity <= 0:
            raise CostRejected("research quantity must be positive")
        return (self.per_contract_open + self.per_contract_close) * Decimal(quantity)

    def round_trip_fee_per_share(self, *, quantity: int, multiplier: int) -> Decimal:
        """PR #18: total round-trip fee for actual quantity, then / (multiplier * quantity)."""
        if multiplier <= 0:
            raise CostRejected("multiplier must be positive")
        total = self.round_trip_total(quantity)
        return total / (Decimal(multiplier) * Decimal(quantity))


def require_cost_version(version: str | None) -> str:
    if version is None or not str(version).strip():
        raise CostRejected("verified fee schedule and cost-assumption version required")
    return str(version)


def all_in_entry_reserve(
    *,
    ask: PositiveDecimal | Decimal,
    quantity: int,
    multiplier: int,
    fees: VerifiedFeeSchedule,
) -> Decimal:
    premium = Decimal(ask) * Decimal(multiplier) * Decimal(quantity)
    return premium + fees.round_trip_total(quantity)


def require_reserve_capacity(
    *,
    reserve: Decimal,
    settled_cash: Decimal,
    equity: Decimal,
    max_trade_risk_pct: Decimal = HARD_RISK_PCT,
) -> None:
    cap = (equity * max_trade_risk_pct) / Decimal("100")
    if reserve > settled_cash:
        raise CostRejected("all-in reserve exceeds settled cash")
    if reserve > cap:
        raise CostRejected("all-in reserve exceeds 50 percent full-premium cap")
