"""Verified US equity regular sessions for calendar 2026 only.

Nasdaq US market holiday schedule and Cboe US options hours, reviewed 2026-12-14.
This is a scheduled calendar, not evidence that trading is currently open.
"""

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

EASTERN = ZoneInfo("America/New_York")
SECOND = 1_000_000_000
MINUTE = 60 * SECOND
CLOSED = {(1, 1), (1, 19), (2, 16), (4, 3), (5, 25), (6, 19), (7, 3), (9, 7), (11, 26), (12, 25)}
EARLY = {(11, 27), (12, 24)}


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
    key = (day.month, day.day)
    if day.year != 2026 or day.weekday() >= 5 or key in CLOSED:
        return None
    return Session(day, instant(day, 9, 30), instant(day, 13 if key in EARLY else 16))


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
