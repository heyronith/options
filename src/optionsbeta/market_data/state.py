"""Bounded timestamped state with explicit ordering and freshness checks."""

from collections import deque
from dataclasses import dataclass
from enum import StrEnum

from optionsbeta.core.schemas import Candle, OptionQuote, UnderlyingQuote


class Update(StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    OUT_OF_ORDER = "out_of_order"
    CONFLICT = "conflict"
    FUTURE = "future"


Quote = OptionQuote | UnderlyingQuote


@dataclass(frozen=True, slots=True)
class Observation:
    quote: Quote
    received_ns: int
    source: str


class MarketState:
    def __init__(self, *, max_instruments: int, candles_per_instrument: int):
        if max_instruments < 1 or candles_per_instrument < 1:
            raise ValueError("capacities must be positive")
        self._max_instruments = max_instruments
        self._candle_capacity = candles_per_instrument
        self._quotes: dict[str, Observation] = {}
        self._candles: dict[str, deque[Candle]] = {}

    def put_quote(self, key: str, observation: Observation) -> Update:
        if not key or not observation.source or observation.received_ns <= 0:
            raise ValueError("identity, provenance and receive time required")
        quote = observation.quote
        expected = quote.instrument_id if isinstance(quote, OptionQuote) else quote.symbol
        if key != expected:
            raise ValueError("quote identity mismatch")
        if quote.timestamp_ns > observation.received_ns:
            return Update.FUTURE
        old = self._quotes.get(key)
        if old is not None:
            if quote.timestamp_ns < old.quote.timestamp_ns:
                return Update.OUT_OF_ORDER
            if quote.timestamp_ns == old.quote.timestamp_ns:
                return Update.DUPLICATE if quote == old.quote else Update.CONFLICT
        elif len(self._quotes) >= self._max_instruments:
            raise OverflowError("quote capacity exceeded")
        self._quotes[key] = observation
        return Update.ACCEPTED

    def synchronized(self, underlying: str, option: str, *, now_ns: int, max_age_ns: int, max_skew_ns: int) -> tuple[Observation, Observation] | None:
        if max_age_ns < 0 or max_skew_ns < 0:
            raise ValueError("limits must be non-negative")
        a, b = self._quotes.get(underlying), self._quotes.get(option)
        if a is None or b is None:
            return None
        if not isinstance(a.quote, UnderlyingQuote) or not isinstance(b.quote, OptionQuote):
            return None
        if a.received_ns > now_ns or b.received_ns > now_ns:
            return None
        if any(not 0 <= now_ns - item.quote.timestamp_ns <= max_age_ns for item in (a, b)):
            return None
        if abs(a.quote.timestamp_ns - b.quote.timestamp_ns) > max_skew_ns:
            return None
        if any(item.quote.bid is None or item.quote.ask is None for item in (a, b)):
            return None
        return a, b

    def put_candle(self, candle: Candle) -> Update:
        existing = self._candles.get(candle.instrument_id)
        if existing is None:
            if len(self._candles) >= self._max_instruments:
                raise OverflowError("candle capacity exceeded")
            existing = self._candles[candle.instrument_id] = deque(maxlen=self._candle_capacity)
        if existing:
            last = existing[-1]
            if candle.start_ns < last.start_ns:
                return Update.OUT_OF_ORDER
            if candle.start_ns == last.start_ns:
                return Update.DUPLICATE if candle == last else Update.CONFLICT
            if candle.start_ns < last.end_ns:
                return Update.CONFLICT
        existing.append(candle)
        return Update.ACCEPTED

    def candles(self, instrument_id: str) -> tuple[Candle, ...]:
        return tuple(self._candles.get(instrument_id, ()))
