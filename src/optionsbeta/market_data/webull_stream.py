"""Helpers for Webull SDK 3.1.3 stream timestamps."""

import re
from decimal import Decimal

from webull.data.quotes.subscribe.quote_result import QuoteResult

from optionsbeta.core.schemas import DataQuality, UnderlyingQuote

from .state import Observation, identity
from .temporal import DEFAULT_TEMPORAL, not_future_beyond_uncertainty


def timestamp_ns(raw: str | int) -> int:
    """Convert the SDK Basic.timestamp epoch milliseconds without floats."""
    if isinstance(raw, bool) or not isinstance(raw, (str, int)):
        raise ValueError("invalid timestamp")
    text = str(raw)
    if not text.isascii() or not text.isdigit():
        raise ValueError("invalid timestamp")
    value = int(text)
    if value <= 0:
        raise ValueError("invalid timestamp")
    return value * 1_000_000


def decode_quote(
    payload: QuoteResult,
    received_ns: int,
    *,
    received_mono_ns: int | None = None,
    max_clock_uncertainty_ns: int = DEFAULT_TEMPORAL.max_clock_uncertainty_ns,
) -> Observation:
    """Use the best displayed levels, irrespective of payload order."""
    basic = payload.basic
    if (
        not identity(basic.symbol)
        or not identity(basic.instrument_id)
        or not payload.bids
        or not payload.asks
    ):
        raise ValueError("incomplete quote")
    for side in (payload.bids, payload.asks):
        for level in side:
            if (
                not isinstance(level.price, Decimal)
                or not level.price.is_finite()
                or level.price <= 0
                or not level.size.isascii()
                or not level.size.isdigit()
                or int(level.size) <= 0
            ):
                raise ValueError("invalid level")
    bid = max(payload.bids, key=lambda level: level.price)
    ask = min(payload.asks, key=lambda level: level.price)
    quote = UnderlyingQuote(
        symbol=basic.symbol,
        timestamp_ns=timestamp_ns(basic.timestamp),
        bid=bid.price,
        ask=ask.price,
        bid_size=int(bid.size),
        ask_size=int(ask.size),
        data_quality=DataQuality.COMPLETE_FIELDS,
    )
    if not not_future_beyond_uncertainty(
        quote.timestamp_ns, received_ns, max_clock_uncertainty_ns=max_clock_uncertainty_ns
    ):
        raise ValueError("future quote")
    return Observation(
        quote,
        received_ns,
        "webull.mqtt",
        basic.instrument_id,
        basic.trading_session,
        received_mono_ns=received_mono_ns,
    )


def snapshot_ids(symbols: tuple[str, ...], body: object) -> dict[str, str]:
    """HTTP snapshots establish coverage/identity only. Last trade is not a BBO."""
    if not isinstance(body, list) or len(body) != len(symbols):
        raise ValueError("incomplete stock snapshots")
    ids = {}
    for record in body:
        if not isinstance(record, dict):
            raise ValueError("invalid snapshot")
        symbol, pid = record.get("symbol"), record.get("instrument_id")
        price = record.get("price")
        if (
            symbol not in symbols
            or symbol in ids
            or not identity(pid)
            or pid in ids.values()
            or not isinstance(price, str)
            or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", price)
            or Decimal(price) <= 0
        ):
            raise ValueError("invalid stock snapshot")
        ids[symbol] = pid
    return ids


def depth_observation(
    symbol: str,
    pid: str,
    body: object,
    received_ns: int,
    *,
    max_clock_uncertainty_ns: int = DEFAULT_TEMPORAL.max_clock_uncertainty_ns,
) -> Observation:
    """GET stock depth=1 has its own documented UTC epoch-ms quote_time."""
    if (
        not isinstance(body, dict)
        or body.get("symbol") != symbol
        or body.get("instrument_id") != pid
    ):
        raise ValueError("stock depth identity mismatch")
    levels = []
    for side in ("bids", "asks"):
        values = body.get(side)
        if not isinstance(values, list) or len(values) != 1 or not isinstance(values[0], dict):
            raise ValueError("invalid depth")
        price, size = values[0].get("price"), values[0].get("size")
        if (
            not isinstance(size, str)
            or not size.isascii()
            or not size.isdigit()
            or not isinstance(price, str)
            or int(size) <= 0
        ):
            raise ValueError("invalid depth fields")
        levels.append((price, int(size)))
    q = UnderlyingQuote(
        symbol=symbol,
        timestamp_ns=timestamp_ns(body.get("quote_time")),
        bid=levels[0][0],
        bid_size=levels[0][1],
        ask=levels[1][0],
        ask_size=levels[1][1],
        data_quality=DataQuality.COMPLETE_FIELDS,
    )
    if (
        not q.bid
        or not q.ask
        or not not_future_beyond_uncertainty(
            q.timestamp_ns, received_ns, max_clock_uncertainty_ns=max_clock_uncertainty_ns
        )
    ):
        raise ValueError("invalid depth time or market")
    return Observation(q, received_ns, "webull.depth", pid)
