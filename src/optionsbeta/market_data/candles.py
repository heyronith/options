"""Unadjusted regular-session M1 bars only. See Webull market-data FAQ 6–10."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

from optionsbeta.core.schemas import Candle, DataQuality

from .rate_limit import Budgets, Endpoint
from .sdk import Failure, ProviderError
from .sessions import MINUTE, SECOND, market_date, regular_session
from .state import MarketState, Update


class StockBars(Protocol):
    async def stock_bars(self, symbol: str, category: str) -> object: ...


@dataclass(frozen=True, slots=True)
class BarCoverage:
    expected: int
    received: int
    missing: int
    failure: Failure | None


def completed_bars(
    body: object, symbol: str, pid: str, cutoff_ns: int, *, synthetic: bool
) -> tuple[Candle, ...]:
    """Use request start as the finality watermark, even if a minute turns in flight."""
    groups = body.get("result") if isinstance(body, dict) else body
    if not isinstance(groups, list) or len(groups) != 1 or not isinstance(groups[0], dict):
        raise ValueError("invalid bar groups")
    group = groups[0]
    rows = group.get("result")
    if (
        group.get("symbol") != symbol
        or group.get("instrument_id") != pid
        or not isinstance(rows, list)
        or len(rows) > 390
    ):
        raise ValueError("invalid stock bar identity or count")
    day = market_date(cutoff_ns)
    session = regular_session(day)
    if not session:
        raise ValueError("no verified regular session")
    by_start: dict[int, Candle] = {}
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("time"), str):
            raise ValueError("missing bar time")
        dt = datetime.fromisoformat(row["time"])
        if dt.utcoffset() != timedelta(0) or dt.second or dt.microsecond:
            raise ValueError("expected UTC minute boundary")
        start = int(dt.timestamp()) * SECOND
        if start > cutoff_ns:
            raise ValueError("future bar")
        if start < session.open_ns and market_date(start) < day:
            continue  # a last-N query may cross sessions
        if not session.contains(start):
            raise ValueError("non-regular bar")
        if start + MINUTE > cutoff_ns:
            continue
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
        if start in by_start and bar != by_start[start]:
            raise ValueError("conflicting provider bars")
        by_start[start] = bar
    return tuple(by_start[k] for k in sorted(by_start))


class CandleIngestor:
    def __init__(self, http: StockBars, budgets: Budgets, state: MarketState):
        self.http, self.budgets, self.state = http, budgets, state

    async def refresh(self, symbol: str, category: str, pid: str) -> BarCoverage:
        clock = self.budgets.clock
        generation = self.state.stock_generation
        requested = clock.utc_now_ns()
        expected = received = 0

        async def read():
            nonlocal requested
            if generation != self.state.stock_generation:
                raise ProviderError(Failure.OBSOLETE)
            requested = clock.utc_now_ns()
            return await self.http.stock_bars(symbol, category)

        try:
            body = await self.budgets.call(Endpoint.STOCK_BARS, read)
            receipt = clock.utc_now_ns()
            if generation != self.state.stock_generation:
                raise ProviderError(Failure.OBSOLETE)
            session = regular_session(market_date(requested))
            if not session or requested < session.open_ns or receipt < requested:
                raise ProviderError(Failure.UNSUPPORTED)
            expected = (min(requested, session.close_ns) - session.open_ns) // MINUTE
            bars = completed_bars(body, symbol, pid, requested, synthetic=self.state.synthetic)
            received = len(bars)
            if received != expected:
                # Missing bars could mean a halt, a delayed feed or no trades. Never fill them.
                raise ProviderError(Failure.INCOMPLETE)
            previous = self.state.bar_history(symbol, receipt)
            if previous and previous[-1].session_date != session.day:
                self.state.clear_candles(symbol)
                previous = ()
            old = {x.candle.start_ns: x for x in previous}
            if previous and (not bars or previous[-1].candle.end_ns > bars[-1].end_ns):
                raise ProviderError(Failure.MALFORMED)
            available = clock.utc_now_ns()
            for bar in bars:
                prior = old.get(bar.start_ns)
                if prior and (prior.candle != bar or prior.provider_id != pid):
                    raise ProviderError(Failure.MALFORMED)
                if not previous or bar.start_ns >= previous[-1].candle.end_ns:
                    if (
                        self.state.put_candle(
                            bar,
                            received_ns=receipt,
                            available_ns=available,
                            session_date=session.day,
                            provider_id=pid,
                        )
                        != Update.ACCEPTED
                    ):
                        raise ProviderError(Failure.MALFORMED)
            return BarCoverage(expected, received, 0, None)
        except (ProviderError, KeyError, TypeError, ValueError, OverflowError, OSError) as exc:
            if generation != self.state.stock_generation:
                return BarCoverage(expected, received, 0, Failure.OBSOLETE)
            self.state.clear_candles(symbol)
            kind = exc.kind if isinstance(exc, ProviderError) else Failure.MALFORMED
            return BarCoverage(expected, received, max(0, expected - received), kind)
