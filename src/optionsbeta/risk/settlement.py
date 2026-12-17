"""Explicit T+1 settlement calendar for simulated option premium."""

from __future__ import annotations

from datetime import date, timedelta

from optionsbeta.market_data.sessions import in_session, instant, market_date, regular_session


class SettlementUnknown(ValueError):
    """Settlement date or event cannot be determined."""


def next_regular_session_day(day: date) -> date:
    cursor = day + timedelta(days=1)
    for _ in range(10):
        if regular_session(cursor) is not None:
            return cursor
        cursor += timedelta(days=1)
    raise SettlementUnknown("no regular session found for T+1 settlement")


def settlement_open_ns(trade_ns: int) -> int:
    """Cash-account proceeds settle at the next regular session open."""
    trade_day = market_date(trade_ns)
    if regular_session(trade_day) is None:
        raise SettlementUnknown("trade timestamp is outside a known regular session")
    if not in_session(trade_ns):
        raise SettlementUnknown("trade timestamp is outside the regular session window")
    settle_day = next_regular_session_day(trade_day)
    session = regular_session(settle_day)
    if session is None:
        raise SettlementUnknown("settlement session is unknown")
    return session.open_ns


def settled_at(*, trade_ns: int, now_ns: int) -> bool:
    return now_ns >= settlement_open_ns(trade_ns)


# Keep calendar helper import used by tests that pin an Eastern open.
_ = instant
