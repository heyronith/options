"""Entry intents for research_paper_v1. Limits are contemporaneous ask."""

from __future__ import annotations

from optionsbeta.strategy.types import LimitIntent, ResearchDecision, Side


def entry_intent(
    decision: ResearchDecision,
    *,
    intent_id: str,
    submit_ns: int,
    latency_ns: int,
    timeout_ns: int,
    decision_end_ns: int,
) -> LimitIntent:
    if decision.kind.value != "RESEARCH_PAPER_CANDIDATE":
        raise ValueError("entry intent requires a research candidate")
    if decision.buy_limit is None or decision.quantity < 1 or decision.instrument_id is None:
        raise ValueError("candidate is missing limit, quantity, or identity")
    return LimitIntent(
        intent_id=intent_id,
        side=Side.BUY,
        instrument_id=decision.instrument_id,
        quantity=decision.quantity,
        limit_price=decision.buy_limit,
        submit_ns=submit_ns,
        latency_ns=latency_ns,
        timeout_ns=timeout_ns,
        decision_end_ns=decision_end_ns,
    )
