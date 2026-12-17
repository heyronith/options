"""Internal paper/mock adapter. Real Webull submission is unreachable."""

from __future__ import annotations

from optionsbeta.execution.order_state_machine import OrderState
from optionsbeta.strategy.fills import LiquidityLedger, simulate_limit_fill
from optionsbeta.strategy.types import FillResult, LimitIntent, ResearchBook


class LiveRoutingForbidden(RuntimeError):
    """Paper adapter cannot invoke real Webull order submission."""


class PaperAdapter:
    """Simulated LIMIT lifecycle against causal books only."""

    def __init__(self, *, paper_submission_enabled: bool = False) -> None:
        self.paper_submission_enabled = paper_submission_enabled

    def submit(self, order_id: str) -> OrderState:
        if not self.paper_submission_enabled:
            raise LiveRoutingForbidden("paper submission is disabled")
        _ = order_id
        return OrderState.ACKNOWLEDGED

    def acknowledge_working(self) -> OrderState:
        return OrderState.WORKING

    def fill(
        self,
        intent: LimitIntent,
        book: ResearchBook | None,
        ledger: LiquidityLedger,
        *,
        now_ns: int,
        session_or_contract_eligible: bool,
    ) -> FillResult:
        if not self.paper_submission_enabled:
            raise LiveRoutingForbidden("paper submission is disabled")
        return simulate_limit_fill(
            intent,
            book,
            ledger,
            now_ns=now_ns,
            session_or_contract_eligible=session_or_contract_eligible,
        )

    def submit_live(self, *_args: object, **_kwargs: object) -> None:
        raise LiveRoutingForbidden("paper adapter cannot invoke real Webull submission")
