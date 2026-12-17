"""Same-session M1 warmup diagnostics for preflight. Counts only; no market values.

Underlying context needs ``context_bars`` contiguous same-session M1 bars and
each frozen contract needs ``min_option_points`` contiguous M1 option points.
Prior-session bars never count. If the remaining regular session cannot
supply the shortfall, the state is SESSION_INSUFFICIENT (NO-GO), not a wait.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

from optionsbeta.market_data.sessions import MINUTE, market_date, regular_session


class WarmupState(StrEnum):
    COLD = "COLD"
    INGESTING = "INGESTING"
    CONTEXT_PARTIAL = "CONTEXT_PARTIAL"
    READY = "READY"
    SESSION_INSUFFICIENT = "SESSION_INSUFFICIENT"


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

    @property
    def ready(self) -> bool:
        return self.state is WarmupState.READY

    def dump(self) -> dict[str, object]:
        return {
            "state": self.state.value,
            "underlying_bars": self.underlying_bars,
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


def warmup_diagnostics(
    *,
    now_ns: int,
    underlying_bars: int,
    option_points: Mapping[str, int],
    shortlist: Sequence[str],
    context_bars: int = 256,
    min_option_points: int = 32,
) -> WarmupDiagnostics:
    if context_bars <= 0 or min_option_points <= 0:
        raise ValueError("warmup targets must be positive")
    session = regular_session(market_date(now_ns))
    points = tuple((item, int(option_points.get(item, 0))) for item in shortlist)
    reasons: list[str] = []
    if session is None or not session.contains(now_ns):
        return WarmupDiagnostics(
            state=WarmupState.SESSION_INSUFFICIENT,
            underlying_bars=underlying_bars,
            context_bars_required=context_bars,
            option_points=points,
            option_points_required=min_option_points,
            minutes_to_close=0,
            earliest_ready_utc_ns=None,
            reasons=("outside the regular session; prior-session bars are not used",),
        )
    minutes_left = max(0, (session.close_ns - now_ns) // MINUTE)
    under_short = max(0, context_bars - underlying_bars)
    option_short = max((max(0, min_option_points - count) for _, count in points), default=min_option_points)
    shortfall = max(under_short, option_short)
    earliest = session.open_ns + context_bars * MINUTE
    current_minute_end = -(-now_ns // MINUTE) * MINUTE
    earliest_ready = max(earliest, current_minute_end + max(0, shortfall - 1) * MINUTE) if shortfall else now_ns
    if shortfall > minutes_left or earliest_ready > session.close_ns:
        reasons.append(
            f"session cannot supply the shortfall before close: underlying {underlying_bars}/{context_bars},"
            f" min option points {min((c for _, c in points), default=0)}/{min_option_points},"
            f" minutes_to_close={minutes_left}"
        )
        state = WarmupState.SESSION_INSUFFICIENT
    elif underlying_bars == 0 and all(count == 0 for _, count in points):
        state = WarmupState.COLD
        reasons.append("no same-session M1 bars or option points ingested yet")
    elif under_short:
        state = WarmupState.INGESTING
        reasons.append(f"underlying M1 context {underlying_bars}/{context_bars}")
    elif option_short:
        state = WarmupState.CONTEXT_PARTIAL
        short = [item for item, count in points if count < min_option_points]
        reasons.append(f"{len(short)} contract(s) below {min_option_points} contiguous M1 option points")
    else:
        state = WarmupState.READY
    return WarmupDiagnostics(
        state=state,
        underlying_bars=underlying_bars,
        context_bars_required=context_bars,
        option_points=points,
        option_points_required=min_option_points,
        minutes_to_close=int(minutes_left),
        earliest_ready_utc_ns=None if state is WarmupState.SESSION_INSUFFICIENT else int(earliest_ready),
        reasons=tuple(reasons),
    )
