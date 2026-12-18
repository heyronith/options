"""As-of leakage fence for forecast inputs.

Underlying candles are session-aware: every bar lies in a verified regular
session, bars are contiguous M1 within a session, and the only admitted gap is
a prior session close followed by the next regular session open. Webull
OpenAPI option history is trade OHLCV only (no historical IV, bid/ask or mid),
so option series stay same-session live observations aligned to the trailing
candle ends and still need ``min_context_bars`` contiguous points.
"""

from __future__ import annotations

from optionsbeta.core.schemas import DataQuality
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import (
    REAL_SERIES_PROVENANCES,
    ForecastRequest,
    FrozenCandle,
    SeriesPoint,
    SeriesProvenance,
)
from optionsbeta.market_data.sessions import (
    MINUTE,
    Session,
    bar_session,
    in_session,
    m1_follows,
    market_date,
    regular_session,
)

ALLOWED_FUTURE_COVARIATES = frozenset({"minute", "hour", "weekday", "day", "month", "session"})


def reject_leaky_request(request: ForecastRequest, *, min_context_bars: int) -> None:
    if request.known_future_covariates and set(request.known_future_covariates) - ALLOWED_FUTURE_COVARIATES:
        raise ForecastRejected("future covariates may include only known-in-advance calendar fields")
    if len(request.candles) < min_context_bars:
        raise ForecastRejected("insufficient complete candle context")
    session = regular_session(market_date(request.cutoff_ns))
    if session is None or not session.contains(request.cutoff_ns):
        raise ForecastRejected("cutoff is outside a verified regular session")
    if request.synthetic:
        _reject_candles(request, session, quality=DataQuality.SYNTHETIC)
        expected_provenance = SeriesProvenance.TRUSTED_SYNTHETIC_FIXTURE
        provenances = None
    else:
        _reject_candles(request, session, quality=DataQuality.COMPLETE_FIELDS)
        expected_provenance = None
        provenances = REAL_SERIES_PROVENANCES
    expected_end = request.candles[-1].candle.end_ns
    _reject_series(
        request.iv_series,
        request,
        session,
        expected_end=expected_end,
        min_context_bars=min_context_bars,
        expected_provenance=expected_provenance,
        provenances=provenances,
    )
    _reject_series(
        request.premium_series,
        request,
        session,
        expected_end=expected_end,
        min_context_bars=min_context_bars,
        expected_provenance=expected_provenance,
        provenances=provenances,
    )


def _reject_candles(request: ForecastRequest, cutoff_session: Session, *, quality: DataQuality) -> None:
    previous_end: int | None = None
    previous_available: int | None = None
    generation = request.candles[0].generation
    for item in request.candles:
        if item.candle.instrument_id != request.symbol:
            raise ForecastRejected("candle symbol mismatch")
        if item.candle.data_quality is not quality:
            if quality is DataQuality.SYNTHETIC:
                raise ForecastRejected("non-synthetic candle quality denied")
            raise ForecastRejected("incomplete or non-observed candle quality denied")
        if not item.candle.is_complete:
            raise ForecastRejected("incomplete candles are excluded")
        if item.candle.end_ns - item.candle.start_ns != MINUTE:
            raise ForecastRejected("candles must be complete M1 bars")
        if item.generation != generation or item.generation != request.generation:
            raise ForecastRejected("candle generation mismatch")
        if item.available_ns > request.cutoff_ns:
            raise ForecastRejected("candle availability leaks past the cutoff")
        if item.candle.end_ns > request.cutoff_ns:
            raise ForecastRejected("candle end leaks past the cutoff")
        if item.received_ns > request.cutoff_ns:
            raise ForecastRejected("candle receipt leaks past the cutoff")
        if item.available_ns < item.candle.end_ns:
            raise ForecastRejected("candle availability precedes bar completion")
        if previous_available is not None and item.available_ns < previous_available:
            raise ForecastRejected("candle availability must be chronological")
        if bar_session(item.candle.start_ns, item.candle.end_ns) is None:
            raise ForecastRejected("candle is outside a verified regular session")
        if previous_end is not None and not m1_follows(previous_end, item.candle.start_ns):
            raise ForecastRejected("candle gap or overlap")
        previous_end = item.candle.end_ns
        previous_available = item.available_ns
    if not cutoff_session.contains(request.candles[-1].candle.end_ns - 1):
        raise ForecastRejected("latest candle is outside the cutoff session")


def _reject_series(
    points: tuple[SeriesPoint, ...],
    request: ForecastRequest,
    cutoff_session: Session,
    *,
    expected_end: int,
    min_context_bars: int,
    expected_provenance: SeriesProvenance | None = SeriesProvenance.TRUSTED_SYNTHETIC_FIXTURE,
    provenances: frozenset[SeriesProvenance] | None = None,
) -> None:
    if not points:
        return
    if request.contract_id is None:
        raise ForecastRejected("option series require contract identity")
    if len(points) < min_context_bars:
        raise ForecastRejected("insufficient option context")
    previous: int | None = None
    previous_available: int | None = None
    for point in points:
        if point.available_ns > request.cutoff_ns or point.timestamp_ns > request.cutoff_ns:
            raise ForecastRejected("series point leaks past the cutoff")
        if point.available_ns < point.timestamp_ns:
            raise ForecastRejected("series availability precedes the observation timestamp")
        if provenances is not None:
            if point.provenance not in provenances:
                raise ForecastRejected("series provenance is not an admitted real observation")
        elif point.provenance is not expected_provenance:
            raise ForecastRejected("series provenance is not a trusted synthetic fixture")
        if point.run_id != request.run_id:
            raise ForecastRejected("series run identity mismatch")
        if point.contract_id != request.contract_id:
            raise ForecastRejected("series contract identity mismatch")
        if point.instrument_id != request.contract_id:
            raise ForecastRejected("series instrument identity mismatch")
        if previous is not None and point.timestamp_ns != previous + MINUTE:
            raise ForecastRejected("series gap or non-M1 spacing")
        if not cutoff_session.contains(point.timestamp_ns - 1):
            raise ForecastRejected("option series point is outside the cutoff session")
        if previous_available is not None and point.available_ns < previous_available:
            raise ForecastRejected("series availability must be chronological")
        previous = point.timestamp_ns
        previous_available = point.available_ns
    candle_ends = tuple(item.candle.end_ns for item in request.candles)
    series_stamps = tuple(point.timestamp_ns for point in points)
    if series_stamps != candle_ends[-len(points) :]:
        raise ForecastRejected("option series is not aligned to the M1 candle grid")
    if points[-1].timestamp_ns != expected_end:
        raise ForecastRejected("option series last point is stale or misaligned")
    if not in_session(points[-1].timestamp_ns - 1):
        raise ForecastRejected("option series endpoint is outside the session")
