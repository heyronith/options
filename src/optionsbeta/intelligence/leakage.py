"""As-of leakage fence for forecast inputs."""

from __future__ import annotations

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import ForecastRequest, SeriesPoint
from optionsbeta.market_data.sessions import MINUTE
from optionsbeta.intelligence.forecast_types import FrozenCandle

ALLOWED_FUTURE_COVARIATES = frozenset({"minute", "hour", "weekday", "day", "month", "session"})


def reject_leaky_request(request: ForecastRequest, *, min_context_bars: int) -> None:
    if request.known_future_covariates and set(request.known_future_covariates) - ALLOWED_FUTURE_COVARIATES:
        raise ForecastRejected("future covariates may include only known-in-advance calendar fields")
    if len(request.candles) < min_context_bars:
        raise ForecastRejected("insufficient complete candle context")
    _reject_candles(request.candles, request.cutoff_ns)
    _reject_series(request.iv_series, request.cutoff_ns, request.contract_id)
    _reject_series(request.premium_series, request.cutoff_ns, request.contract_id)


def _reject_candles(candles: tuple[FrozenCandle, ...], cutoff_ns: int) -> None:
    previous_end: int | None = None
    for item in candles:
        if not item.candle.is_complete:
            raise ForecastRejected("incomplete candles are excluded")
        if item.available_ns > cutoff_ns:
            raise ForecastRejected("candle availability leaks past the cutoff")
        if item.candle.end_ns > cutoff_ns:
            raise ForecastRejected("candle end leaks past the cutoff")
        if item.received_ns > cutoff_ns:
            raise ForecastRejected("candle receipt leaks past the cutoff")
        if previous_end is not None and item.candle.start_ns != previous_end:
            raise ForecastRejected("candle gap or overlap")
        if previous_end is not None and item.candle.end_ns - item.candle.start_ns != MINUTE:
            raise ForecastRejected("candles must be complete M1 bars")
        previous_end = item.candle.end_ns


def _reject_series(
    points: tuple[SeriesPoint, ...], cutoff_ns: int, contract_id: str | None
) -> None:
    previous: int | None = None
    for point in points:
        if point.available_ns > cutoff_ns or point.timestamp_ns > cutoff_ns:
            raise ForecastRejected("series point leaks past the cutoff")
        if contract_id is not None and point.contract_id not in {None, contract_id}:
            raise ForecastRejected("series contract identity mismatch")
        if previous is not None and point.timestamp_ns <= previous:
            raise ForecastRejected("series timestamps must be strictly increasing")
        previous = point.timestamp_ns
