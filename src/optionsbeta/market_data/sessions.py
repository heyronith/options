"""Verified US equity regular sessions for calendar 2026 only.

Nasdaq US market holiday schedule and Cboe US options hours, reviewed 2026-12-14.
This is a scheduled calendar, not evidence that trading is currently open.
"""

from dataclasses import dataclass
from datetime import date, datetime, time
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
