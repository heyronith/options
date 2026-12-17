"""Hard and session exposure limits. Session values cannot weaken 5 percent caps."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.risk.capital_ledger import CapitalLedger
from optionsbeta.risk.session_config import HARD_RISK_PCT, STARTING_EQUITY, SessionTradingConfig


def hard_cap(starting_equity: Decimal = STARTING_EQUITY) -> Decimal:
    return (starting_equity * HARD_RISK_PCT) / Decimal("100")


def remaining_trade_budget(config: SessionTradingConfig, ledger: CapitalLedger) -> Decimal:
    return min(config.max_risk_per_trade, hard_cap(ledger.starting_equity), config.allocated_capital)


def remaining_daily_budget(config: SessionTradingConfig, ledger: CapitalLedger) -> Decimal:
    cap = min(config.max_daily_loss, hard_cap(ledger.starting_equity))
    remaining = cap - ledger.daily_loss
    return remaining if remaining > 0 else Decimal("0")


def remaining_allocated(config: SessionTradingConfig, ledger: CapitalLedger) -> Decimal:
    remaining = config.allocated_capital - ledger.reserved
    return remaining if remaining > 0 else Decimal("0")
