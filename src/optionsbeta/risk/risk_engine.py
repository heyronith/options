"""Deterministic paper risk veto. Unknown cash, fees, or settlement freeze entry."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from optionsbeta.risk.capital_ledger import CapitalLedger
from optionsbeta.risk.position_sizer import size_long_option
from optionsbeta.risk.session_config import SessionTradingConfig
from optionsbeta.risk.types import SupervisorState
from optionsbeta.strategy.costs import CostRejected, VerifiedFeeSchedule


@dataclass(frozen=True, slots=True)
class RiskDecision:
    approved: bool
    quantity: int
    reserve: Decimal
    reasons: tuple[str, ...]


class RiskEngine:
    def __init__(self, *, committed_runtime: bool = True) -> None:
        self.committed_runtime = committed_runtime

    def evaluate_entry(
        self,
        *,
        ask: Decimal | None,
        multiplier: int,
        fees: VerifiedFeeSchedule | None,
        config: SessionTradingConfig,
        ledger: CapitalLedger,
        supervisor: SupervisorState,
        open_positions: int,
        pending_entries: int,
        stale: bool,
        decision_expired: bool,
        now_ns: int,
    ) -> RiskDecision:
        reasons: list[str] = []
        if self.committed_runtime:
            allowed = {SupervisorState.READY}
        else:
            allowed = {SupervisorState.TRADING}
        if supervisor not in allowed:
            reasons.append("supervisor is not ready for entries")
        if config.emergency_stop:
            reasons.append("emergency stop vetoes entry")
        if config.graceful_stop:
            reasons.append("graceful stop vetoes new entries")
        if config.trading_start_ns is not None and now_ns < config.trading_start_ns:
            reasons.append("trading start has not been reached")
        if (
            config.daily_net_realized_profit_target is not None
            and ledger.daily_realized() >= config.daily_net_realized_profit_target
        ):
            reasons.append("daily realized profit target stops new entries")
        if stale:
            reasons.append("stale inputs disable entries")
        if decision_expired:
            reasons.append("decision expired")
        if fees is None:
            reasons.append("unknown fees freeze entry")
        if ledger.unknown_settlement:
            reasons.append("unknown settlement freezes entry")
        if open_positions + pending_entries >= 1:
            reasons.append("one open or pending position maximum")
        if ask is None:
            reasons.append("unknown cash or executable ask")
        if reasons:
            return RiskDecision(False, 0, Decimal("0"), tuple(reasons))
        try:
            qty, reserve = size_long_option(
                ask=ask,
                multiplier=multiplier,
                fees=fees,
                config=config,
                ledger=ledger,
            )
        except CostRejected as exc:
            return RiskDecision(False, 0, Decimal("0"), (str(exc),))
        if qty < 1:
            return RiskDecision(False, 0, reserve, ("all-in reserve cannot fund one contract",))
        return RiskDecision(True, qty, reserve, ("risk approved",))
