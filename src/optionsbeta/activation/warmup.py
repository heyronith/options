"""Session-aware M1 warmup diagnostics for preflight. Counts only; no market values.

Underlying context needs ``context_bars`` trailing RTH M1 bars ending at the
latest complete RTH minute. Bars may span sessions: contiguous within a session,
with the only admitted gap a session close followed by the next regular open,
so Webull historical RTH bars can make the underlying ready before the open.

Webull OpenAPI option history is trade OHLCV only (no historical IV, bid/ask or
mid), so each frozen contract still needs ``min_option_points`` contiguous
same-session live M1 option points: READY is never earlier than
``min_option_points`` minutes after the open. If the remaining regular session
cannot supply the shortfall, the state is SESSION_INSUFFICIENT (NO-GO), not a wait.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

from optionsbeta.market_data.sessions import (
    MINUTE,
    bar_session,
    last_rth_minute_end,
    m1_follows,
    market_date,
    regular_session,
)

UNDERLYING_SOURCES = frozenset({"historical_bootstrap", "live"})


class WarmupState(StrEnum):
    STARTING = "STARTING"
    WARMING_UP = "WARMING_UP"
    READY = "READY"
    DEGRADED = "DEGRADED"
    SESSION_INSUFFICIENT = "SESSION_INSUFFICIENT"
    # Legacy names from 60757ca, kept as enum aliases.
    COLD = "STARTING"
    INGESTING = "WARMING_UP"
    CONTEXT_PARTIAL = "WARMING_UP"
    UNKNOWN = "WARMING_UP"


@dataclass(frozen=True, slots=True)
class WarmupDiagnostics:
    state: WarmupState
    underlying_bars: int
    context_bars_required: int
    option_points: tuple[tuple[str, int], ...]
    option_points_required: int
    minutes_to_close: int
    earliest_ready_utc_ns: int | None
    reasons: tuple[str, ...]
    underlying_source: str = "live"
    underlying_known: bool = True

    @property
    def ready(self) -> bool:
        return self.state is WarmupState.READY

    def dump(self) -> dict[str, object]:
        return {
            "state": self.state.value,
            "underlying_bars": self.underlying_bars,
            "underlying_source": self.underlying_source,
            "underlying_known": self.underlying_known,
            "context_bars_required": self.context_bars_required,
            "option_points": dict(self.option_points),
            "option_points_required": self.option_points_required,
            "minutes_to_close": self.minutes_to_close,
            "earliest_ready_utc_ns": self.earliest_ready_utc_ns,
            "reasons": list(self.reasons),
        }


def same_session_bar_count(candle_ends_ns: Sequence[int], *, now_ns: int) -> int:
    """Trailing contiguous M1 bars inside today's regular session up to ``now``."""
    session = regular_session(market_date(now_ns))
    if session is None:
        return 0
    count = 0
    expected: int | None = None
    for end in reversed(tuple(candle_ends_ns)):
        if end > now_ns or end - MINUTE < session.open_ns or end > session.close_ns:
            break
        if expected is not None and end != expected:
            break
        count += 1
        expected = end - MINUTE
    return count


def session_aware_bar_count(candle_ends_ns: Sequence[int], *, now_ns: int) -> int:
    """Trailing RTH M1 bars ending at the latest complete RTH minute, across sessions.

    Contiguous within a session; the only admitted gap is a session close
    followed by the next regular open. Zero if the tail is stale.
    """
    ends = tuple(end for end in candle_ends_ns if end <= now_ns)
    if not ends or ends[-1] != last_rth_minute_end(now_ns):
        return 0
    count = 0
    following_start: int | None = None
    for end in reversed(ends):
        start = end - MINUTE
        if bar_session(start, end) is None:
            break
        if following_start is not None and not m1_follows(end, following_start):
            break
        count += 1
        following_start = start
    return count


def warmup_diagnostics(
    *,
    now_ns: int,
    underlying_bars: int,
    option_points: Mapping[str, int],
    shortlist: Sequence[str],
    context_bars: int = 256,
    min_option_points: int = 32,
    underlying_source: str = "live",
    underlying_known: bool = True,
) -> WarmupDiagnostics:
    if context_bars <= 0 or min_option_points <= 0:
        raise ValueError("warmup targets must be positive")
    if underlying_source not in UNDERLYING_SOURCES:
        raise ValueError("unknown underlying source")
    session = regular_session(market_date(now_ns))
    points = tuple((item, int(option_points.get(item, 0))) for item in shortlist)
    reasons: list[str] = []

    def diagnostics(state: WarmupState, minutes: int, earliest: int | None) -> WarmupDiagnostics:
        return WarmupDiagnostics(
            state=state,
            underlying_bars=underlying_bars,
            context_bars_required=context_bars,
            option_points=points,
            option_points_required=min_option_points,
            minutes_to_close=int(minutes),
            earliest_ready_utc_ns=None if state is WarmupState.SESSION_INSUFFICIENT else int(earliest or 0),
            reasons=tuple(reasons),
            underlying_source=underlying_source,
            underlying_known=underlying_known,
        )

    pre_open = session is not None and now_ns < session.open_ns
    if session is None or not (pre_open or session.contains(now_ns)):
        reasons.append("outside the regular session; live option points cannot accrue before close")
        return diagnostics(WarmupState.SESSION_INSUFFICIENT, 0, None)
    # Transient unavailable underlying tails are UNKNOWN/WARMING — never a four-hour terminal shortfall.
    under_short = 0 if not underlying_known else max(0, context_bars - underlying_bars)
    # Independent contracts: READY needs ≥1 ready sibling; cold peers do not dictate global min.
    best_option_short = min(
        (max(0, min_option_points - count) for _, count in points),
        default=min_option_points,
    )
    warming_ids = [item for item, count in points if count < min_option_points]
    ready_ids = [item for item, count in points if count >= min_option_points]
    # Option points are same-session live only: never READY before open + min_option_points.
    option_floor = session.open_ns + min_option_points * MINUTE
    if pre_open:
        minutes_left = (session.close_ns - session.open_ns) // MINUTE
        best_option_short = min_option_points
        ready_ids = []
        warming_ids = [item for item, _ in points]
        shortfall = max(under_short, best_option_short)
        earliest_ready = max(option_floor, session.open_ns + shortfall * MINUTE)
    else:
        minutes_left = max(0, (session.close_ns - now_ns) // MINUTE)
        shortfall = max(under_short, best_option_short)
        next_end = (now_ns // MINUTE + 1) * MINUTE
        earliest_ready = (
            max(option_floor, next_end + (shortfall - 1) * MINUTE) if shortfall else max(option_floor, now_ns)
        )
    # Terminal when underlying cannot finish, or when no contract can reach READY before close.
    underlying_terminal = under_short > minutes_left or (
        under_short > 0 and earliest_ready > session.close_ns and under_short >= best_option_short
    )
    options_terminal = not ready_ids and (
        best_option_short > minutes_left or earliest_ready > session.close_ns
    )
    if underlying_known and (underlying_terminal or options_terminal):
        reasons.append(
            f"session cannot supply the shortfall before close: underlying {underlying_bars}/{context_bars},"
            f" best option points {max((c for _, c in points), default=0)}/{min_option_points},"
            f" minutes_to_close={minutes_left}"
        )
        return diagnostics(WarmupState.SESSION_INSUFFICIENT, minutes_left, None)
    if not underlying_known:
        state = WarmupState.WARMING_UP
        reasons.append("underlying context temporarily unavailable (UNKNOWN); bounded retry, not terminal")
        if warming_ids:
            reasons.append(
                f"{len(warming_ids)} contract(s) below {min_option_points} contiguous same-session live M1 option points"
            )
        return diagnostics(state, minutes_left, earliest_ready)
    if underlying_bars == 0 and all(count == 0 for _, count in points):
        state = WarmupState.STARTING
        reasons.append("no M1 underlying bars or option points ingested yet")
    elif under_short or not ready_ids:
        state = WarmupState.WARMING_UP
        if under_short:
            reasons.append(f"underlying M1 context {underlying_bars}/{context_bars}")
        if warming_ids:
            reasons.append(
                f"{len(warming_ids)} contract(s) below {min_option_points} contiguous same-session live M1 option points"
            )
        if ready_ids:
            reasons.append(f"{len(ready_ids)} contract(s) already individually ready; awaiting underlying context")
        if pre_open:
            reasons.append("pre-open: option points accrue only after the regular open")
    else:
        state = WarmupState.READY
        if warming_ids:
            reasons.append(
                f"{len(ready_ids)} ready; {len(warming_ids)} still warming (do not block entry eligibility)"
            )
    return diagnostics(state, minutes_left, earliest_ready)
