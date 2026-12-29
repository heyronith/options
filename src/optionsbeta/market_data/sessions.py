"""Verified US equity regular sessions for calendars 2026 and 2027.

Sources reviewed 2026-12-29:
- NYSE Holidays & Trading Hours, 2026–2029:
  https://www.nyse.com/trade/hours-calendars
- Cboe US options hours and 2026/2027 holiday schedules:
  https://www.cboe.com/about/hours/us-options
- Cboe US equities hours and 2026/2027 holiday schedules:
  https://www.cboe.com/about/hours/

AAPL equity options use the product-specific regular session 09:30–16:00 ET,
with published 13:00 ET early closes. This is a scheduled calendar, not
evidence that trading is currently open. Dates outside 2026–2027 fail closed.
Nasdaq Trader's holiday page did not respond during the 2026-12-29 review;
NYSE and Cboe official schedules agreed on every 2027 closed and early-close date.
"""

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

EASTERN = ZoneInfo("America/New_York")
SECOND = 1_000_000_000
MINUTE = 60 * SECOND
CALENDAR_VERSION = "us_regular_session_calendar_v2_20261229"
SUPPORTED_YEARS = frozenset({2026, 2027})

# NYSE/Cboe full closures. Weekend dates are rejected separately.
CLOSED_BY_YEAR: dict[int, frozenset[tuple[int, int]]] = {
    2026: frozenset(
        {
            (1, 1),
            (1, 19),
            (2, 16),
            (4, 3),
            (5, 25),
            (6, 19),
            (7, 3),
            (9, 7),
            (11, 26),
            (12, 25),
        }
    ),
    2027: frozenset(
        {
            (1, 1),
            (1, 18),
            (2, 15),
            (3, 26),
            (5, 31),
            (6, 18),
            (7, 5),
            (9, 6),
            (11, 25),
            (12, 24),
        }
    ),
}
# Regular-session early closes at 13:00 ET. 2027 has no published Dec 31 early close.
EARLY_BY_YEAR: dict[int, frozenset[tuple[int, int]]] = {
    2026: frozenset({(11, 27), (12, 24)}),
    2027: frozenset({(11, 26)}),
}

# Backward-compatible aliases for 2026 callers and tests.
CLOSED = set(CLOSED_BY_YEAR[2026])
EARLY = set(EARLY_BY_YEAR[2026])


def instant(day: date, hour: int, minute: int = 0) -> int:
    # Whole-second resolution, including the applicable DST offset.
    return int(datetime.combine(day, time(hour, minute), EASTERN).timestamp()) * SECOND


def market_date(ns: int) -> date:
    return datetime.fromtimestamp(ns // SECOND, EASTERN).date()


@dataclass(frozen=True, slots=True)
class Session:
    day: date
    open_ns: int
    close_ns: int

    def contains(self, now_ns: int) -> bool:
        return self.open_ns <= now_ns < self.close_ns


def regular_session(day: date) -> Session | None:
    closed = CLOSED_BY_YEAR.get(day.year)
    early = EARLY_BY_YEAR.get(day.year)
    if closed is None or early is None or day.weekday() >= 5:
        return None
    key = (day.month, day.day)
    if key in closed:
        return None
    return Session(day, instant(day, 9, 30), instant(day, 13 if key in early else 16))


def in_session(ns: int) -> bool:
    session = regular_session(market_date(ns))
    return bool(session and session.contains(ns))


def same_session(now_ns: int, *stamps: int) -> bool:
    """Require ``now`` and every stamp to fall in the same current regular session."""
    session = regular_session(market_date(now_ns))
    if not session or not session.contains(now_ns):
        return False
    return all(session.contains(stamp) for stamp in stamps)


_SESSION_SEARCH_DAYS = 10


def next_regular_session(day: date) -> Session | None:
    """First verified regular session strictly after ``day``."""
    cursor = day
    for _ in range(_SESSION_SEARCH_DAYS):
        cursor += timedelta(days=1)
        session = regular_session(cursor)
        if session is not None:
            return session
    return None


def previous_regular_session(day: date) -> Session | None:
    """Last verified regular session strictly before ``day``."""
    cursor = day
    for _ in range(_SESSION_SEARCH_DAYS):
        cursor -= timedelta(days=1)
        session = regular_session(cursor)
        if session is not None:
            return session
    return None


def bar_session(start_ns: int, end_ns: int) -> Session | None:
    """Verified regular session wholly containing ``[start_ns, end_ns)``, else None."""
    session = regular_session(market_date(start_ns))
    if session is None or not session.contains(start_ns) or not start_ns < end_ns <= session.close_ns:
        return None
    return session


def m1_follows(previous_end_ns: int, start_ns: int) -> bool:
    """Session-aware M1 continuity between consecutive regular-session bars.

    Within a session the next bar starts at the previous end. Across sessions
    the only admitted gap is a previous end at its session close followed by a
    start at the open of the immediately next verified regular session.
    """
    if start_ns == previous_end_ns:
        return True
    prior = regular_session(market_date(previous_end_ns - 1))
    if prior is None or previous_end_ns != prior.close_ns:
        return False
    following = next_regular_session(prior.day)
    return following is not None and start_ns == following.open_ns


def last_rth_minute_end(now_ns: int) -> int | None:
    """End of the latest complete regular-session M1 bar at or before ``now_ns``."""
    session = regular_session(market_date(now_ns))
    if session is not None and now_ns >= session.open_ns + MINUTE:
        return min(now_ns - now_ns % MINUTE, session.close_ns)
    prior = previous_regular_session(market_date(now_ns))
    return None if prior is None else prior.close_ns
