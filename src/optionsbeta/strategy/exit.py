"""Exit scheduling with latency/timeout headroom and absolute deadlines."""

from __future__ import annotations

from optionsbeta.strategy.types import ExitReason, LimitIntent, ResearchBook, Side, UnresolvedExit

NS_PER_S = 1_000_000_000


def last_eligible_exit_submit_ns(
    *,
    session_or_contract_end_ns: int,
    latency_ns: int,
    timeout_ns_span: int,
) -> int:
    """Schedule exit attempts before no eligible book can exist."""
    return session_or_contract_end_ns - latency_ns - timeout_ns_span


def independent_exit_reasons(
    *,
    now_ns: int,
    entry_ns: int,
    horizon_seconds: int,
    session_decision_end_ns: int,
    risk_breached: bool,
    emergency: bool,
    max_hold_seconds: int = 900,
) -> tuple[ExitReason, ...]:
    """Time, session, risk, and emergency exits do not depend on model inference."""
    reasons: list[ExitReason] = []
    held_s = max(0, (now_ns - entry_ns) // NS_PER_S)
    if held_s >= min(horizon_seconds, max_hold_seconds):
        reasons.append(ExitReason.TIME_LIMIT)
    if now_ns >= session_decision_end_ns:
        reasons.append(ExitReason.SESSION_CLOSE)
    if risk_breached:
        reasons.append(ExitReason.RISK_LIMIT)
    if emergency:
        reasons.append(ExitReason.EMERGENCY)
    return tuple(reasons)


def forecast_exit_reasons(
    *,
    still_clears: bool | None,
) -> tuple[ExitReason, ...]:
    if still_clears is None:
        return ()
    if not still_clears:
        return (ExitReason.FORECAST_REVERSAL,)
    return ()


def exit_intent(
    *,
    intent_id: str,
    instrument_id: str,
    quantity: int,
    book: ResearchBook | None,
    submit_ns: int,
    latency_ns: int,
    timeout_ns: int,
    decision_end_ns: int,
) -> LimitIntent | UnresolvedExit:
    if book is None or book.bid is None:
        return UnresolvedExit(
            instrument_id=instrument_id,
            reason="no contemporaneous bid; liquidation not invented",
        )
    return LimitIntent(
        intent_id=intent_id,
        side=Side.SELL,
        instrument_id=instrument_id,
        quantity=quantity,
        limit_price=book.bid,
        submit_ns=submit_ns,
        latency_ns=latency_ns,
        timeout_ns=timeout_ns,
        decision_end_ns=decision_end_ns,
    )


def unresolved_if_unfilled(
    *,
    instrument_id: str,
    filled: bool,
    now_ns: int,
    session_end_ns: int,
) -> UnresolvedExit | None:
    if filled:
        return None
    if now_ns >= session_end_ns:
        return UnresolvedExit(
            instrument_id=instrument_id,
            reason="unresolved_exit",
        )
    return None
