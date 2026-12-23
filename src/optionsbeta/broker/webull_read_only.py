"""Read-only Webull snapshot normalization over an injected HTTP GET transport.

This is not the Webull SDK integration. No authentication, credentials,
network transport, or trading methods are supplied by this module.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Any, Protocol

from pydantic import ValidationError

from optionsbeta.core.schemas import DataQuality, OptionQuote

OPTIONS_SNAPSHOT_PATH = "/market-data/options/snapshots/list"
MAX_OPTION_SYMBOLS_PER_REQUEST = 20


class ReadOnlyGetTransport(Protocol):
    async def get_json(self, path: str, params: Mapping[str, str]) -> object: ...


class BrokerDataError(ValueError):
    """The provider returned data outside the reviewed normalized contract."""


class IncompleteSnapshotBatchError(BrokerDataError):
    """A requested snapshot batch omitted one or more symbols."""

    def __init__(
        self,
        requested_symbols: Sequence[str],
        quotes: Sequence[OptionQuote],
    ) -> None:
        self.requested_symbols = tuple(requested_symbols)
        self.quotes = tuple(quotes)
        received = {quote.symbol for quote in self.quotes}
        self.missing_symbols = tuple(
            symbol for symbol in self.requested_symbols if symbol not in received
        )
        super().__init__(f"option snapshot batch is incomplete ({len(self.missing_symbols)} missing)")


def _optional_decimal(record: Mapping[str, Any], field: str) -> Decimal | None:
    raw = record.get(field)
    if raw is None or raw == "":
        return None
    if isinstance(raw, bool) or isinstance(raw, float):
        raise BrokerDataError(f"invalid numeric field: {field}")
    try:
        value = raw if isinstance(raw, Decimal) else Decimal(str(raw))
    except (InvalidOperation, ValueError):
        raise BrokerDataError(f"invalid numeric field: {field}") from None
    if not value.is_finite():
        raise BrokerDataError(f"invalid numeric field: {field}")
    return value


def _optional_integer(record: Mapping[str, Any], field: str) -> int | None:
    value = _optional_decimal(record, field)
    if value is None:
        return None
    if value < 0 or value > 2**63-1 or value != value.to_integral_value():
        raise BrokerDataError(f"invalid integer field: {field}")
    return int(value)


def _required_string(record: Mapping[str, Any], field: str) -> str:
    value = record.get(field)
    if not isinstance(value, str) or not value.strip():
        raise BrokerDataError(f"missing or invalid string field: {field}")
    return value


def _timestamp_ms_to_ns(record: Mapping[str, Any], field: str, *, required: bool) -> int | None:
    raw = record.get(field)
    if raw is None or raw == "":
        if required:
            raise BrokerDataError(f"missing timestamp field: {field}")
        return None
    if isinstance(raw, bool) or isinstance(raw, float):
        raise BrokerDataError(f"invalid timestamp field: {field}")
    try:
        timestamp_ms = Decimal(str(raw))
    except (InvalidOperation, TypeError, ValueError):
        raise BrokerDataError(f"invalid timestamp field: {field}") from None
    # Optional last-trade time may be the provider zero sentinel. Do not invent a
    # timestamp. Required quote_time and every non-zero invalid value still fail.
    if (
        not required
        and field == "last_trade_time"
        and timestamp_ms.is_finite()
        and timestamp_ms == 0
        and timestamp_ms == timestamp_ms.to_integral_value()
    ):
        return None
    if not timestamp_ms.is_finite() or not 0 < timestamp_ms <= 9223372036854:
        raise BrokerDataError(f"invalid timestamp field: {field}")
    if timestamp_ms != timestamp_ms.to_integral_value():
        raise BrokerDataError(f"fractional timestamp field: {field}")
    return int(timestamp_ms) * 1_000_000


def _normalize_snapshot(record: Mapping[str, Any]) -> OptionQuote:
    quote_timestamp_ns = _timestamp_ms_to_ns(record, "quote_time", required=True)
    last_trade_timestamp_ns = _timestamp_ms_to_ns(record, "last_trade_time", required=False)
    bid = _optional_decimal(record, "bid")
    ask = _optional_decimal(record, "ask")

    try:
        return OptionQuote(
            instrument_id=_required_string(record, "instrument_id"),
            symbol=_required_string(record, "symbol"),
            timestamp_ns=quote_timestamp_ns,
            bid=bid,
            ask=ask,
            last=_optional_decimal(record, "price"),
            bid_size=_optional_integer(record, "bid_size"),
            ask_size=_optional_integer(record, "ask_size"),
            volume=_optional_integer(record, "volume"),
            open_interest=_optional_integer(record, "open_interest"),
            implied_volatility=_optional_decimal(record, "imp_vol"),
            delta=_optional_decimal(record, "delta"),
            gamma=_optional_decimal(record, "gamma"),
            theta=_optional_decimal(record, "theta"),
            vega=_optional_decimal(record, "vega"),
            rho=_optional_decimal(record, "rho"),
            last_trade_timestamp_ns=last_trade_timestamp_ns,
            data_quality=(
                DataQuality.COMPLETE_FIELDS if bid is not None and ask is not None else DataQuality.PARTIAL
            ),
        )
    except ValidationError:
        raise BrokerDataError("option snapshot failed schema validation") from None


class WebullReadOnlyAdapter:
    """Normalize documented snapshots and reject incomplete requested batches.

    This adapter does not cache quotes. A missing symbol never reuses an older
    quote or refreshes its age. It tracks symbol/instrument identity only and
    fails closed if that identity changes during the adapter's lifetime.
    """

    def __init__(self, transport: ReadOnlyGetTransport, *, max_identities: int = 25000) -> None:
        from optionsbeta.market_data.field_presence import FieldPresenceAggregate

        self._capacity = max_identities
        self._transport = transport
        self._instrument_ids_by_symbol: dict[str, str] = {}
        self._symbols_by_instrument_id: dict[str, str] = {}
        self.field_presence = FieldPresenceAggregate()

    async def get_option_snapshots(self, symbols: Sequence[str]) -> tuple[OptionQuote, ...]:
        if len(symbols) > MAX_OPTION_SYMBOLS_PER_REQUEST:
            raise ValueError("Webull option snapshot requests support at most 20 symbols")
        if any(not isinstance(symbol, str) for symbol in symbols):
            raise ValueError("each option symbol must be a string")
        if len(set(symbols)) != len(symbols):
            raise ValueError("option symbols must be unique")
        if any(not symbol or symbol != symbol.strip() or "," in symbol for symbol in symbols):
            raise ValueError("each option symbol must be a non-empty single symbol")
        if not symbols:
            return ()

        response = await self._transport.get_json(
            OPTIONS_SNAPSHOT_PATH,
            {"symbols": ",".join(symbols), "category": "US_OPTION"},
        )
        if not isinstance(response, list):
            raise BrokerDataError("option snapshot response must be an array")

        requested = set(symbols)
        quotes: list[OptionQuote] = []
        returned: set[str] = set()
        returned_instruments: set[str] = set()
        for record in response:
            if not isinstance(record, Mapping):
                raise BrokerDataError("option snapshot records must be objects")
            self.field_presence.note_provider_raw(record)
            quote = _normalize_snapshot(record)
            self.field_presence.note_normalized(quote)
            if quote.symbol not in requested:
                raise BrokerDataError("provider returned a symbol that was not requested")
            if quote.symbol in returned:
                raise BrokerDataError("provider returned a duplicate option symbol")
            if quote.instrument_id in returned_instruments:
                raise BrokerDataError("provider returned a duplicate instrument identifier")
            known_instrument = self._instrument_ids_by_symbol.get(quote.symbol)
            if known_instrument is not None and known_instrument != quote.instrument_id:
                raise BrokerDataError("option symbol changed instrument identity")
            known_symbol = self._symbols_by_instrument_id.get(quote.instrument_id)
            if known_symbol is not None and known_symbol != quote.symbol:
                raise BrokerDataError("instrument identifier changed symbol identity")
            returned.add(quote.symbol)
            returned_instruments.add(quote.instrument_id)
            quotes.append(quote)

        missing = tuple(symbol for symbol in symbols if symbol not in returned)
        if missing:
            raise IncompleteSnapshotBatchError(symbols, quotes)

        if len(self._instrument_ids_by_symbol.keys() | returned) > self._capacity:
            raise BrokerDataError("identity cache exhausted")
        for quote in quotes:
            self._instrument_ids_by_symbol[quote.symbol] = quote.instrument_id
            self._symbols_by_instrument_id[quote.instrument_id] = quote.symbol
        return tuple(quotes)
