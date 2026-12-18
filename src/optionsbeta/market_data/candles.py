"""Unadjusted regular-session M1 bars only. See Webull market-data FAQ 6–10.

Underlying context is session-aware: complete RTH bars from prior verified
regular sessions are retained, contiguous within each session, and the only
admitted gap is a session close followed by the next regular session open.
Missing minutes are never filled. Webull OpenAPI option history is trade OHLCV
only (no historical IV, bid/ask or mid), so option context is never
bootstrapped from history and keeps the 32-minute same-session live warmup.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

from optionsbeta.core.schemas import Candle, DataQuality

from .rate_limit import Budgets, Endpoint
from .sdk import Failure, ProviderError
from .sessions import (
    MINUTE,
    SECOND,
    bar_session,
    last_rth_minute_end,
    m1_follows,
    market_date,
    regular_session,
)
from .state import MarketState, Update

# Matches the stock_bars request count. A last-N RTH query returns 390 bars, so
# before the open it spans at least one full prior session (390 >= 256) and an
# early-close prior session (210) spills into the session before it.
MAX_BAR_ROWS = 390
LIVE = "live"
HISTORICAL_BOOTSTRAP = "historical_bootstrap"


class StockBars(Protocol):
    async def stock_bars(self, symbol: str, category: str) -> object: ...


class BarGap(ValueError):
    """Missing minute or non-boundary gap between regular-session bars."""


@dataclass(frozen=True, slots=True)
class BarCoverage:
    expected: int
    received: int
    missing: int
    failure: Failure | None
    source: str = LIVE
    context: int = 0
    prior_session: int = 0


def _rows(body: object, symbol: str, pid: str) -> list:
    groups = body.get("result") if isinstance(body, dict) else body
    if not isinstance(groups, list) or len(groups) != 1 or not isinstance(groups[0], dict):
        raise ValueError("invalid bar groups")
    group = groups[0]
    rows = group.get("result")
    if (
        group.get("symbol") != symbol
        or group.get("instrument_id") != pid
        or not isinstance(rows, list)
        or len(rows) > MAX_BAR_ROWS
    ):
        raise ValueError("invalid stock bar identity or count")
    return rows


def _start(row: object, cutoff_ns: int) -> int:
    if not isinstance(row, dict) or not isinstance(row.get("time"), str):
        raise ValueError("missing bar time")
    dt = datetime.fromisoformat(row["time"])
    if dt.utcoffset() != timedelta(0) or dt.second or dt.microsecond:
        raise ValueError("expected UTC minute boundary")
    start = int(dt.timestamp()) * SECOND
    if start > cutoff_ns:
        raise ValueError("future bar")
    return start


def _bar(row: dict, symbol: str, start: int, *, synthetic: bool) -> Candle:
    bar = Candle(
        instrument_id=symbol,
        start_ns=start,
        end_ns=start + MINUTE,
        open=row["open"],
        high=row["high"],
        low=row["low"],
        close=row["close"],
        volume=row["volume"],
        is_complete=True,
        data_quality=DataQuality.SYNTHETIC if synthetic else DataQuality.COMPLETE_FIELDS,
    )
    if bar.low <= 0 or bar.volume != bar.volume.to_integral_value():
        raise ValueError("invalid trades")
    return bar


def _keep(by_start: dict[int, Candle], bar: Candle) -> None:
    if bar.start_ns in by_start and bar != by_start[bar.start_ns]:
        raise ValueError("conflicting provider bars")
    by_start[bar.start_ns] = bar


def completed_bars(
    body: object, symbol: str, pid: str, cutoff_ns: int, *, synthetic: bool
) -> tuple[Candle, ...]:
    """Today's session only. Use request start as the finality watermark, even if a minute turns in flight."""
    rows = _rows(body, symbol, pid)
    day = market_date(cutoff_ns)
    session = regular_session(day)
    if not session:
        raise ValueError("no verified regular session")
    by_start: dict[int, Candle] = {}
    for row in rows:
        start = _start(row, cutoff_ns)
        if start < session.open_ns and market_date(start) < day:
            continue  # a last-N query may cross sessions
        if not session.contains(start):
            raise ValueError("non-regular bar")
        if start + MINUTE > cutoff_ns:
            continue
        _keep(by_start, _bar(row, symbol, start, synthetic=synthetic))
    return tuple(by_start[k] for k in sorted(by_start))


def _historical_bars(
    body: object, symbol: str, pid: str, cutoff_ns: int, *, synthetic: bool
) -> tuple[Candle, ...]:
    """Complete RTH bars from any verified regular session up to ``cutoff_ns``; no continuity check."""
    by_start: dict[int, Candle] = {}
    for row in _rows(body, symbol, pid):
        start = _start(row, cutoff_ns)
        if bar_session(start, start + MINUTE) is None:
            raise ValueError("non-regular bar")
        if start + MINUTE > cutoff_ns:
            continue
        _keep(by_start, _bar(row, symbol, start, synthetic=synthetic))
    return tuple(by_start[k] for k in sorted(by_start))


def require_session_contiguous(bars: tuple[Candle, ...]) -> None:
    for previous, bar in zip(bars, bars[1:]):
        if not m1_follows(previous.end_ns, bar.start_ns):
            raise BarGap("missing minute or non-boundary gap between regular-session bars")


def completed_historical_bars(
    body: object, symbol: str, pid: str, cutoff_ns: int, *, synthetic: bool
) -> tuple[Candle, ...]:
    """Multi-session complete RTH bars, contiguous within sessions with overnight boundary gaps only."""
    bars = _historical_bars(body, symbol, pid, cutoff_ns, synthetic=synthetic)
    require_session_contiguous(bars)
    return bars


class CandleIngestor:
    def __init__(self, http: StockBars, budgets: Budgets, state: MarketState):
        self.http, self.budgets, self.state = http, budgets, state

    async def _fetch(self, symbol: str, category: str, generation: int) -> tuple[object, int, int]:
        clock = self.budgets.clock
        requested = clock.utc_now_ns()

        async def read():
            nonlocal requested
            if generation != self.state.stock_generation:
                raise ProviderError(Failure.OBSOLETE)
            requested = clock.utc_now_ns()
            return await self.http.stock_bars(symbol, category)

        body = await self.budgets.call(Endpoint.STOCK_BARS, read)
        receipt = clock.utc_now_ns()
        if generation != self.state.stock_generation:
            raise ProviderError(Failure.OBSOLETE)
        if receipt < requested:
            raise ProviderError(Failure.UNSUPPORTED)
        return body, requested, receipt

    def _store(self, symbol: str, pid: str, bars: tuple[Candle, ...], receipt: int) -> None:
        """Append-only onto a verified tail; rebuild when the stored tail predates the response."""
        previous = self.state.bar_history(symbol, receipt)
        by_start = {bar.start_ns: bar for bar in bars}
        if previous:
            if not bars or previous[-1].candle.end_ns > bars[-1].end_ns:
                raise ProviderError(Failure.MALFORMED)
            for item in previous:
                current = by_start.get(item.candle.start_ns)
                if current is not None and (current != item.candle or item.provider_id != pid):
                    raise ProviderError(Failure.MALFORMED)
            if previous[-1].candle.start_ns not in by_start:
                # Stored tail is older than the response window; its continuity is unverifiable.
                self.state.clear_candles(symbol)
                previous = ()
        tail = previous[-1].candle.end_ns if previous else None
        available = self.budgets.clock.utc_now_ns()
        for bar in bars[-self.state.candle_capacity :]:
            if tail is not None and bar.start_ns < tail:
                continue
            if (
                self.state.put_candle(
                    bar,
                    received_ns=receipt,
                    available_ns=available,
                    session_date=market_date(bar.start_ns),
                    provider_id=pid,
                )
                != Update.ACCEPTED
            ):
                raise ProviderError(Failure.MALFORMED)

    def _failed(self, symbol: str, generation: int, exc: Exception, coverage: BarCoverage) -> BarCoverage:
        if generation != self.state.stock_generation:
            return BarCoverage(coverage.expected, coverage.received, 0, Failure.OBSOLETE, coverage.source)
        self.state.clear_candles(symbol)
        if isinstance(exc, ProviderError):
            kind = exc.kind
        else:
            kind = Failure.INCOMPLETE if isinstance(exc, BarGap) else Failure.MALFORMED
        missing = max(0, coverage.expected - coverage.received)
        return BarCoverage(coverage.expected, coverage.received, missing, kind, coverage.source)

    async def refresh(self, symbol: str, category: str, pid: str) -> BarCoverage:
        """Live in-session refresh. Today's bars must be complete; prior-session RTH bars are kept."""
        generation = self.state.stock_generation
        expected = received = 0
        try:
            body, requested, receipt = await self._fetch(symbol, category, generation)
            session = regular_session(market_date(requested))
            if not session or requested < session.open_ns:
                raise ProviderError(Failure.UNSUPPORTED)
            expected = (min(requested, session.close_ns) - session.open_ns) // MINUTE
            bars = _historical_bars(body, symbol, pid, requested, synthetic=self.state.synthetic)
            received = sum(1 for bar in bars if session.contains(bar.start_ns))
            if received != expected:
                # Missing bars could mean a halt, a delayed feed or no trades. Never fill them.
                raise ProviderError(Failure.INCOMPLETE)
            require_session_contiguous(bars)
            if bars and bars[-1].end_ns != last_rth_minute_end(requested):
                raise ProviderError(Failure.INCOMPLETE)
            self._store(symbol, pid, bars, receipt)
            context = min(len(bars), self.state.candle_capacity)
            return BarCoverage(expected, received, 0, None, LIVE, context, max(0, context - received))
        except (ProviderError, KeyError, TypeError, ValueError, OverflowError, OSError) as exc:
            return self._failed(symbol, generation, exc, BarCoverage(expected, received, 0, None))

    async def bootstrap_context(
        self, symbol: str, category: str, pid: str, *, context_bars: int = 256
    ) -> BarCoverage:
        """Trailing ``context_bars`` complete RTH bars available at receipt, spanning sessions.

        Valid before the open: the tail must be the latest complete RTH minute
        (the prior session close pre-open). In session, today's bars must also
        be complete. Fewer than ``context_bars`` bars is INCOMPLETE; nothing is filled.
        """
        if not 1 <= context_bars <= self.state.candle_capacity:
            raise ValueError("context_bars must fit the candle capacity")
        generation = self.state.stock_generation
        received = 0
        try:
            body, requested, receipt = await self._fetch(symbol, category, generation)
            bars = completed_historical_bars(body, symbol, pid, requested, synthetic=self.state.synthetic)
            window = bars[-context_bars:]
            received = len(window)
            session = regular_session(market_date(requested))
            if session is not None and requested >= session.open_ns:
                today = (min(requested, session.close_ns) - session.open_ns) // MINUTE
                if sum(1 for bar in bars if session.contains(bar.start_ns)) != today:
                    raise ProviderError(Failure.INCOMPLETE)
            if received < context_bars or window[-1].end_ns != last_rth_minute_end(requested):
                raise ProviderError(Failure.INCOMPLETE)
            self._store(symbol, pid, window, receipt)
            prior = sum(1 for bar in window if session is None or not session.contains(bar.start_ns))
            return BarCoverage(context_bars, received, 0, None, HISTORICAL_BOOTSTRAP, received, prior)
        except (ProviderError, KeyError, TypeError, ValueError, OverflowError, OSError) as exc:
            return self._failed(
                symbol, generation, exc, BarCoverage(context_bars, received, 0, None, HISTORICAL_BOOTSTRAP)
            )
