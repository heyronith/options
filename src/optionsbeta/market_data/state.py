"""Single event-loop owner. Times are integer UTC ns, including receipt cutoffs."""

from collections import deque
from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal, InvalidOperation
from enum import StrEnum

from optionsbeta.core.schemas import (
    Candle,
    DataQuality,
    ExerciseStyle,
    OptionContract,
    OptionQuote,
    SettlementType,
    UnderlyingQuote,
)

from .temporal import (
    event_time_baseline,
    not_future_beyond_uncertainty,
    observation_fresh,
    observation_skew_ns,
    quote_change_skew_ns,
    retrieval_ns as utc_retrieval_ns,
)


class Update(StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    REOBSERVED = "reobserved"
    OUT_OF_ORDER = "out_of_order"
    CONFLICT = "conflict"
    FUTURE = "future"
    STALE = "stale"
    INCOMPLETE = "incomplete"


def identity(value: str) -> bool:
    return (
        isinstance(value, str)
        and 0 < len(value) <= 128
        and value.isascii()
        and value.isprintable()
        and value == value.strip()
        and "," not in value
    )


def standard(contract: OptionContract) -> bool:
    """Internal normalized deliverable convention, never inferred from a ticker."""
    return (
        all(map(identity, (contract.instrument_id, contract.option_symbol, contract.underlying)))
        and contract.exercise_style is ExerciseStyle.AMERICAN
        and contract.settlement_type is SettlementType.PHYSICAL
        and contract.contract_multiplier == 100
        and contract.deliverable == f"100 shares {contract.underlying}"
        and (contract.tick_size is not None or contract.equity_terms is not None)
        and contract.tradable is True
    )


IV_PRESENT = "present"
IV_MISSING = "missing"
IV_INVALID = "invalid"


@dataclass(frozen=True, slots=True)
class OptionAuxiliary:
    """Payload auxiliaries with independent or unknown clocks; never the BBO clock.

    ``implied_volatility`` is retained only when ``iv_status`` is ``present``.
    """

    last: Decimal | None
    volume: int | None
    open_interest: int | None
    implied_volatility: Decimal | None
    delta: Decimal | None
    gamma: Decimal | None
    theta: Decimal | None
    vega: Decimal | None
    rho: Decimal | None
    last_trade_timestamp_ns: int | None
    iv_status: str

    def __post_init__(self) -> None:
        if self.iv_status not in (IV_PRESENT, IV_MISSING, IV_INVALID):
            raise ValueError("invalid iv status")
        if (self.iv_status == IV_PRESENT) != (self.implied_volatility is not None):
            raise ValueError("iv status does not match implied volatility")


def classify_iv(value: object) -> tuple[Decimal | None, str]:
    if value is None:
        return None, IV_MISSING
    try:
        parsed = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None, IV_INVALID
    if not parsed.is_finite() or parsed <= 0:
        return None, IV_INVALID
    return parsed, IV_PRESENT


def _extract_auxiliary(q: OptionQuote) -> OptionAuxiliary:
    iv, status = classify_iv(q.implied_volatility)
    return OptionAuxiliary(
        last=q.last,
        volume=q.volume,
        open_interest=q.open_interest,
        implied_volatility=iv,
        delta=q.delta,
        gamma=q.gamma,
        theta=q.theta,
        vega=q.vega,
        rho=q.rho,
        last_trade_timestamp_ns=q.last_trade_timestamp_ns,
        iv_status=status,
    )


def _bbo_only(q: OptionQuote) -> OptionQuote:
    return OptionQuote(
        instrument_id=q.instrument_id,
        symbol=q.symbol,
        timestamp_ns=q.timestamp_ns,
        bid=q.bid,
        ask=q.ask,
        bid_size=q.bid_size,
        ask_size=q.ask_size,
        data_quality=q.data_quality,
    )


@dataclass(frozen=True, slots=True)
class Observation:
    quote: OptionQuote | UnderlyingQuote
    received_ns: int
    source: str
    provider_id: str | None = None
    session: str | None = None
    available_ns: int | None = None
    requested_ns: int | None = None
    provider_valid_as_of_ns: int | None = None
    requested_mono_ns: int | None = None
    received_mono_ns: int | None = None
    auxiliary: OptionAuxiliary | None = None

    def __post_init__(self) -> None:
        if type(self.received_ns) is not int or self.received_ns <= 0 or not identity(self.source):
            raise ValueError("invalid provenance")
        if self.available_ns is None:
            object.__setattr__(self, "available_ns", self.received_ns)
        elif type(self.available_ns) is not int or self.available_ns < self.received_ns:
            raise ValueError("invalid processing time")
        if self.requested_ns is not None and (
            type(self.requested_ns) is not int
            or self.requested_ns <= 0
            or self.requested_ns > self.received_ns
        ):
            raise ValueError("invalid request timestamp")
        if self.provider_valid_as_of_ns is not None and (
            type(self.provider_valid_as_of_ns) is not int or self.provider_valid_as_of_ns <= 0
        ):
            raise ValueError("invalid provider validity timestamp")
        if self.requested_mono_ns is not None and (
            type(self.requested_mono_ns) is not int or self.requested_mono_ns < 0
        ):
            raise ValueError("invalid request monotonic timestamp")
        if self.received_mono_ns is not None and (
            type(self.received_mono_ns) is not int or self.received_mono_ns < 0
        ):
            raise ValueError("invalid receipt monotonic timestamp")
        if (
            self.requested_mono_ns is not None
            and self.received_mono_ns is not None
            and self.requested_mono_ns > self.received_mono_ns
        ):
            raise ValueError("request monotonic after receipt")
        if self.source == "webull.mqtt" and self.requested_ns is not None:
            raise ValueError("mqtt observations cannot carry request timestamps")
        if self.provider_id is not None and not identity(self.provider_id):
            raise ValueError("invalid provider id")
        if self.auxiliary is not None and not isinstance(self.quote, OptionQuote):
            raise ValueError("auxiliary observations are option-only")

    @property
    def retrieval_ns(self) -> int:
        return utc_retrieval_ns(requested_ns=self.requested_ns, received_ns=self.received_ns)


@dataclass(frozen=True, slots=True)
class CandleObservation:
    candle: Candle
    received_ns: int
    available_ns: int
    source: str
    provider_id: str
    session_date: date
    generation: int


class MarketState:
    def __init__(
        self,
        *,
        max_instruments: int,
        candles_per_instrument: int,
        quotes_per_instrument: int = 8,
        synthetic: bool = False,
    ):
        if min(max_instruments, candles_per_instrument, quotes_per_instrument) < 1:
            raise ValueError("capacities must be positive")
        self.capacity = max_instruments
        self.synthetic = synthetic
        self._depth = quotes_per_instrument
        self._candle_capacity = candles_per_instrument
        self._quotes: dict[str, deque[Observation]] = {}
        self._candles: dict[str, deque[CandleObservation]] = {}
        self._stocks: set[str] = set()
        self._contracts: dict[str, OptionContract] = {}
        self._ids: dict[str, str] = {}
        self._blocked: dict[str, int] = {}
        self.generation = 0
        self.stock_generation = 0

    def replace(
        self,
        symbols: tuple[str, ...],
        contracts: tuple[OptionContract, ...],
        *,
        bump_generation: bool = True,
    ) -> None:
        stocks = set(symbols)
        options = {c.instrument_id: c for c in contracts}
        if len(symbols) + len(contracts) > self.capacity:
            raise OverflowError("instrument capacity exceeded")
        if (
            len(stocks) != len(symbols)
            or not all(map(identity, stocks))
            or len(options) != len(contracts)
            or stocks.intersection(options)
            or len({c.option_symbol for c in contracts}) != len(contracts)
        ):
            raise ValueError("ambiguous universe")
        prior = {c.option_symbol: c.instrument_id for c in self._contracts.values()}
        for key, c in options.items():
            if (
                not standard(c)
                or c.underlying not in stocks
                or self._contracts.get(key, c) != c
                or prior.get(c.option_symbol, key) != key
            ):
                raise ValueError("unsupported or conflicting contract")
        if stocks == self._stocks and options == self._contracts:
            return
        for key in (self._stocks - stocks) | (self._contracts.keys() - options.keys()):
            self._quotes.pop(key, None)
            self._candles.pop(key, None)
            self._ids.pop(key, None)
            self._blocked.pop(key, None)
        if self._stocks != stocks:
            self.stock_generation += 1
        self._stocks, self._contracts = stocks, options
        if bump_generation:
            self.generation += 1

    def invalidate(self) -> None:
        self.stock_generation += 1
        self.generation += 1
        self._quotes.clear()
        self._candles.clear()
        self._blocked.clear()

    def put_quote(
        self,
        key: str,
        observation: Observation,
        *,
        max_provider_event_lag_ns: int,
        max_clock_uncertainty_ns: int = 0,
    ) -> Update:
        q, received = observation.quote, observation.received_ns
        if max_provider_event_lag_ns < 0:
            raise ValueError("negative provider event lag budget")
        if max_clock_uncertainty_ns < 0:
            raise ValueError("negative clock uncertainty")
        if not self.synthetic:
            if isinstance(q, OptionQuote):
                if observation.source != "webull.http":
                    raise ValueError("unverified option source")
                if observation.requested_ns is None:
                    raise ValueError("http option observation requires request timestamp")
                if observation.requested_mono_ns is None or observation.received_mono_ns is None:
                    raise ValueError("http option observation requires monotonic provenance")
            elif observation.source != "webull.mqtt" or not observation.provider_id:
                raise ValueError("unverified stock source")
            elif observation.received_mono_ns is None:
                raise ValueError("mqtt observation requires monotonic provenance")
        if isinstance(q, OptionQuote):
            c = self._contracts.get(key)
            if not c or q.instrument_id != key or q.symbol != c.option_symbol:
                raise ValueError("option identity mismatch")
            if (q.last_trade_timestamp_ns or 0) and not not_future_beyond_uncertainty(
                q.last_trade_timestamp_ns,
                received,
                max_clock_uncertainty_ns=max_clock_uncertainty_ns,
            ):
                return Update.FUTURE
            # Webull quote_time timestamps only the BBO. Auxiliary values have
            # independent or unknown clocks: they ride with the observation but
            # never participate in BBO equality, duplicate, or reobservation logic.
            bbo = _bbo_only(q)
            if observation.auxiliary is None:
                auxiliary = _extract_auxiliary(q)
            elif q == bbo:
                auxiliary = observation.auxiliary
            else:
                raise ValueError("ambiguous option auxiliary provenance")
            q = bbo
            observation = replace(observation, quote=q, auxiliary=auxiliary)
            if received >= c.decision_end_ns:
                return Update.STALE
            # Option snapshots have no provider-confirmed as-of.
            if observation.provider_valid_as_of_ns is not None:
                raise ValueError("fabricated option provider validity")
        elif not isinstance(q, UnderlyingQuote) or key != q.symbol or key not in self._stocks:
            raise ValueError("unexpected underlying")
        elif observation.provider_id:
            pid = observation.provider_id
            if self._ids.get(key, pid) != pid or (
                key not in self._ids and pid in self._ids.values()
            ):
                raise ValueError("conflicting stock id")
            self._ids[key] = pid
        if not not_future_beyond_uncertainty(
            q.timestamp_ns, received, max_clock_uncertainty_ns=max_clock_uncertainty_ns
        ):
            return Update.FUTURE
        available = observation.available_ns or received
        # Stream provider-event lag only. HTTP quote_time age is not ingest STALE.
        if observation.source == "webull.mqtt" and available - q.timestamp_ns > max_provider_event_lag_ns:
            return Update.STALE
        history = self._quotes.setdefault(key, deque(maxlen=self._depth))
        if history:
            old = history[-1]
            old_available = old.available_ns or old.received_ns
            if (
                q.timestamp_ns < old.quote.timestamp_ns
                or received < old.received_ns
                or available < old_available
            ):
                return Update.OUT_OF_ORDER
            if q.timestamp_ns == old.quote.timestamp_ns:
                if q != old.quote or observation.session != old.session:
                    self._blocked[key] = max(q.timestamp_ns, self._blocked.get(key, 0))
                    return Update.CONFLICT
                # HTTP options (or synthetic fixtures exercising the same path).
                http_like = observation.source == "webull.http" or (
                    self.synthetic
                    and isinstance(observation.quote, OptionQuote)
                    and observation.requested_ns is not None
                )
                if (
                    http_like
                    and observation.requested_ns is not None
                    and (
                        old.requested_ns is None
                        or observation.requested_ns > old.requested_ns
                    )
                    and received > old.received_ns
                ):
                    expected = (
                        DataQuality.SYNTHETIC if self.synthetic else DataQuality.COMPLETE_FIELDS
                    )
                    if (
                        q.data_quality != expected
                        or not q.ask
                        or not q.bid
                        or not q.bid_size
                        or not q.ask_size
                    ):
                        self._blocked[key] = max(q.timestamp_ns, self._blocked.get(key, 0))
                        return Update.INCOMPLETE
                    if self._blocked.get(key, 0) >= q.timestamp_ns:
                        return Update.CONFLICT
                    history.append(observation)
                    return Update.REOBSERVED
                return Update.DUPLICATE
        expected = DataQuality.SYNTHETIC if self.synthetic else DataQuality.COMPLETE_FIELDS
        if q.data_quality != expected or not q.ask or not q.bid or not q.bid_size or not q.ask_size:
            self._blocked[key] = max(q.timestamp_ns, self._blocked.get(key, 0))
            return Update.INCOMPLETE
        if self._blocked.get(key, 0) >= q.timestamp_ns:
            return Update.CONFLICT
        history.append(observation)
        return Update.ACCEPTED

    def suppress(self, key: str, *, through_ns: int = 0) -> None:
        """An omitted or invalid book needs a strictly newer valid observation."""
        if through_ns and key in self._stocks:
            self._blocked[key] = max(through_ns, self._blocked.get(key, 0))
        if history := self._quotes.get(key):
            self._blocked[key] = max(history[-1].quote.timestamp_ns, self._blocked.get(key, 0))

    def latest(
        self,
        key: str,
        now_ns: int,
        max_observation_age_ns: int,
        *,
        now_mono_ns: int | None = None,
    ) -> Observation | None:
        if max_observation_age_ns < 0:
            raise ValueError("negative freshness budget")
        if key in self._contracts and self._contracts[key].decision_end_ns <= now_ns:
            return None
        for item in reversed(self._quotes.get(key, ())):
            available = item.available_ns or item.received_ns
            if available <= now_ns:
                if item.quote.timestamp_ns <= self._blocked.get(key, 0):
                    break
                if observation_fresh(
                    now_ns,
                    requested_ns=item.requested_ns,
                    received_ns=item.received_ns,
                    available_ns=available,
                    max_observation_age_ns=max_observation_age_ns,
                    now_mono_ns=now_mono_ns,
                    requested_mono_ns=item.requested_mono_ns,
                    received_mono_ns=item.received_mono_ns,
                ):
                    return item
                break
        return None

    def synchronized(
        self,
        underlying: str,
        option: str,
        *,
        now_ns: int,
        max_observation_age_ns: int,
        max_observation_skew_ns: int,
        require_event_time_baseline: bool = False,
        max_quote_change_age_ns: int | None = None,
        max_quote_change_skew_ns: int | None = None,
        now_mono_ns: int | None = None,
    ) -> tuple[Observation, Observation] | None:
        if min(max_observation_age_ns, max_observation_skew_ns) < 0:
            raise ValueError("limits must be non-negative")
        c = self._contracts.get(option)
        if not c or c.underlying != underlying:
            return None
        a = self.latest(underlying, now_ns, max_observation_age_ns, now_mono_ns=now_mono_ns)
        b = self.latest(option, now_ns, max_observation_age_ns, now_mono_ns=now_mono_ns)
        if not a or not b:
            return None
        if (
            observation_skew_ns(
                a.requested_ns, a.received_ns, b.requested_ns, b.received_ns
            )
            > max_observation_skew_ns
        ):
            return None
        if require_event_time_baseline:
            if max_quote_change_age_ns is None or max_quote_change_skew_ns is None:
                raise ValueError("event-time baseline limits required")
            if min(max_quote_change_age_ns, max_quote_change_skew_ns) < 0:
                raise ValueError("limits must be non-negative")
            if not (
                event_time_baseline(
                    now_ns,
                    quote_change_ns=a.quote.timestamp_ns,
                    max_quote_change_age_ns=max_quote_change_age_ns,
                )
                and event_time_baseline(
                    now_ns,
                    quote_change_ns=b.quote.timestamp_ns,
                    max_quote_change_age_ns=max_quote_change_age_ns,
                )
                and quote_change_skew_ns(a.quote.timestamp_ns, b.quote.timestamp_ns)
                <= max_quote_change_skew_ns
            ):
                return None
        return a, b

    @property
    def candle_capacity(self) -> int:
        return self._candle_capacity

    def clear_candles(self, key: str) -> None:
        self._candles.pop(key, None)

    def bar_history(self, key: str, now_ns: int) -> tuple[CandleObservation, ...]:
        return tuple(item for item in self._candles.get(key, ()) if item.available_ns <= now_ns)

    def put_candle(
        self,
        candle: Candle,
        *,
        received_ns: int,
        available_ns: int | None = None,
        provider_id: str | None = None,
        session_date: date | None = None,
    ) -> Update:
        key = candle.instrument_id
        if key not in self._stocks and key not in self._contracts:
            raise ValueError("unadmitted candle")
        if candle.end_ns > received_ns:
            return Update.FUTURE
        expected = DataQuality.SYNTHETIC if self.synthetic else DataQuality.COMPLETE_FIELDS
        if not candle.is_complete or candle.data_quality != expected:
            return Update.INCOMPLETE
        history = self._candles.setdefault(key, deque(maxlen=self._candle_capacity))
        if history:
            received, last = history[-1].received_ns, history[-1].candle
            if candle.start_ns < last.start_ns or received_ns < received:
                return Update.OUT_OF_ORDER
            if candle == last:
                return Update.DUPLICATE
            if candle.start_ns < last.end_ns:
                return Update.CONFLICT
        if not self.synthetic and (not provider_id or not session_date or not available_ns):
            raise ValueError("missing candle provenance")
        if available_ns is not None and available_ns < received_ns:
            raise ValueError("candle cannot be available before receipt")
        history.append(
            CandleObservation(
                candle,
                received_ns,
                available_ns or received_ns,
                "synthetic" if self.synthetic else "webull.m1.rth",
                provider_id or key,
                session_date or date.min,
                self.stock_generation,
            )
        )
        return Update.ACCEPTED

    def candles(self, instrument_id: str, *, now_ns: int) -> tuple[Candle, ...]:
        return tuple(item.candle for item in self.bar_history(instrument_id, now_ns))
