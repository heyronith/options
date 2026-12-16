"""Minute-aligned forecast grids. Cutoff and last complete bar end stay distinct."""

from __future__ import annotations

from dataclasses import dataclass

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import FrozenCandle
from optionsbeta.market_data.sessions import MINUTE, SECOND, in_session, market_date, regular_session


@dataclass(frozen=True, slots=True)
class HorizonGrid:
    cutoff_ns: int
    input_bar_end_ns: int
    horizon_seconds: int
    elapsed_to_target_ns: int
    prediction_length: int
    target_timestamp_ns: int
    y_end_ns: tuple[int, ...]


def last_closed_minute_end(cutoff_ns: int, interval_ns: int = MINUTE) -> int:
    return cutoff_ns - (cutoff_ns % interval_ns)


def build_horizon_grid(
    *,
    cutoff_ns: int,
    candles: tuple[FrozenCandle, ...],
    horizon_seconds: int,
    interval_seconds: int,
    expiration_ns: int | None = None,
) -> HorizonGrid:
    if horizon_seconds <= 0 or horizon_seconds % interval_seconds:
        raise ForecastRejected("horizon must be a positive multiple of the candle interval")
    if not candles:
        raise ForecastRejected("no complete candles")
    interval_ns = interval_seconds * SECOND
    input_bar_end_ns = candles[-1].candle.end_ns
    expected_end = last_closed_minute_end(cutoff_ns, interval_ns)
    if input_bar_end_ns != expected_end:
        raise ForecastRejected("last complete bar end is misaligned or stale relative to cutoff")
    if input_bar_end_ns > cutoff_ns:
        raise ForecastRejected("input bar end cannot lead the decision cutoff")
    session = regular_session(market_date(cutoff_ns))
    if session is None or not session.contains(cutoff_ns):
        raise ForecastRejected("cutoff is outside a verified regular session")
    pred_len = horizon_seconds // interval_seconds
    y_end = tuple(input_bar_end_ns + (step * interval_ns) for step in range(1, pred_len + 1))
    target = y_end[-1]
    if target <= cutoff_ns:
        raise ForecastRejected("forecast target has already elapsed")
    for stamp in y_end:
        if stamp > session.close_ns or not in_session(min(stamp - 1, session.close_ns - 1)):
            raise ForecastRejected("forecast horizon crosses the regular session")
        if expiration_ns is not None and stamp >= expiration_ns:
            raise ForecastRejected("forecast horizon crosses contract expiration")
    return HorizonGrid(
        cutoff_ns=cutoff_ns,
        input_bar_end_ns=input_bar_end_ns,
        horizon_seconds=horizon_seconds,
        elapsed_to_target_ns=target - cutoff_ns,
        prediction_length=pred_len,
        target_timestamp_ns=target,
        y_end_ns=y_end,
    )
