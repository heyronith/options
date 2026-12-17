"""Whole-contract sizing under settled cash and binding risk caps."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.risk.capital_ledger import CapitalLedger
from optionsbeta.risk.exposure_limits import (
    remaining_allocated,
    remaining_daily_budget,
    remaining_trade_budget,
)
from optionsbeta.risk.session_config import SessionTradingConfig
from optionsbeta.strategy.costs import CostRejected, VerifiedFeeSchedule, all_in_entry_reserve


def size_long_option(
    *,
    ask: Decimal,
    multiplier: int,
    fees: VerifiedFeeSchedule | None,
    config: SessionTradingConfig,
    ledger: CapitalLedger,
) -> tuple[int, Decimal]:
    if fees is None:
        raise CostRejected("verified fee schedule required")
    if ledger.unknown_settlement:
        raise CostRejected("unknown settlement freezes entry")
    budget = min(
        ledger.available_settled(),
        remaining_allocated(config, ledger),
        remaining_trade_budget(config, ledger),
        remaining_daily_budget(config, ledger),
    )
    unit = all_in_entry_reserve(ask=ask, quantity=1, multiplier=multiplier, fees=fees)
    if unit <= 0 or unit > budget:
        return 0, unit
    qty = int(budget // unit)
    if qty < 1:
        return 0, unit
    reserve = all_in_entry_reserve(ask=ask, quantity=qty, multiplier=multiplier, fees=fees)
    if reserve > budget:
        return 0, reserve
    return qty, reserve
