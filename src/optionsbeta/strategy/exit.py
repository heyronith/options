"""Exit scheduling with latency/timeout headroom and absolute deadlines."""

from __future__ import annotations

from optionsbeta.strategy.fills import CLOCK_LEAD_NS, FRESH_NS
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
    latency_ns: int = 0,
    timeout_ns_span: int = 0,
) -> tuple[ExitReason, ...]:
    """Time, session, risk, and emergency exits do not depend on model inference."""
    reasons: list[ExitReason] = []
    held_s = max(0, (now_ns - entry_ns) // NS_PER_S)
    if held_s >= min(horizon_seconds, max_hold_seconds):
        reasons.append(ExitReason.TIME_LIMIT)
    last_submit = last_eligible_exit_submit_ns(
        session_or_contract_end_ns=session_decision_end_ns,
        latency_ns=latency_ns,
        timeout_ns_span=timeout_ns_span,
    )
    if now_ns >= last_submit:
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


def _book_fresh(book: ResearchBook, *, now_ns: int) -> bool:
    if book.available_ns > now_ns:
        return False
    if book.source_ns > now_ns + CLOCK_LEAD_NS:
        return False
    if book.request_ns is not None:
        age = now_ns - book.request_ns
    else:
        age = now_ns - book.receipt_ns
    return 0 <= age <= FRESH_NS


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
    now_ns: int | None = None,
) -> LimitIntent | UnresolvedExit:
    if book is None or book.bid is None:
        return UnresolvedExit(
            instrument_id=instrument_id,
            reason="no contemporaneous bid; liquidation not invented",
        )
    if book.instrument_id != instrument_id:
        raise ValueError("exit book identity mismatch")
    fresh_at = submit_ns if now_ns is None else now_ns
    if not _book_fresh(book, now_ns=fresh_at):
        raise ValueError("exit book is stale or future")
    last_submit = last_eligible_exit_submit_ns(
        session_or_contract_end_ns=decision_end_ns,
        latency_ns=latency_ns,
        timeout_ns_span=max(0, timeout_ns - submit_ns),
    )
    if submit_ns > last_submit:
        raise ValueError("exit submit is after headroom deadline")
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
        clock_domain_id=book.clock_domain_id,
        valid_until_ns=min(timeout_ns, decision_end_ns),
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
