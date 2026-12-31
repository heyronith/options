"""Read-only real-source adapter. Authenticated access stays gated.

Offline tests inject a fake transport at the WebullReadOnlyAdapter interface.
Authenticated login is implemented and remains blocked until independent review,
verified processing permission, and explicit per-session authorization.

Underlying M1 context may be bootstrapped from Webull historical RTH bars at
connect. Webull OpenAPI option history is trade OHLCV only (no historical IV,
bid/ask or mid), so IV/premium series keep the 32-minute same-session live warmup.
"""

from __future__ import annotations

import asyncio
import threading
from bisect import bisect_right
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Protocol

from optionsbeta.activation.authorization import (
    AuthorizationRejected,
    SessionAuthorization,
    authorization_path_from_env,
    require_session_authorization,
)
from optionsbeta.activation.retention import evaluate_permissions, genuine_execution_permitted
from optionsbeta.activation.review import ReviewRejected, current_git_head, parse_activation_review, review_path_from_env
from optionsbeta.broker.webull_read_only import ReadOnlyGetTransport, WebullReadOnlyAdapter
from optionsbeta.core.schemas import (
    Candle,
    DataQuality,
    EquityTerms,
    ExerciseStyle,
    OptionContract,
    OptionQuote,
    OptionRight,
    SettlementType,
    UnderlyingQuote,
)
from optionsbeta.activation.warmup import (
    WarmupDiagnostics,
    same_session_bar_count,
    session_aware_bar_count,
    warmup_diagnostics,
)
from optionsbeta.execution.fixture_pipeline import FRESH_NS, recompute_books
from optionsbeta.execution.real_pipeline import (
    REAL_UNDERLYING,
    BookUpdate,
    RealFrame,
    SampleCycle,
    book_updates_from_frame,
)
from optionsbeta.intelligence.forecast_types import (
    ForecastRequest,
    FrozenCandle,
    SeriesProvenance,
    trusted_real_observation_series,
)
from optionsbeta.market_data.candles import HISTORICAL_BOOTSTRAP, LIVE, BarCoverage
from optionsbeta.market_data.runtime import MarketRuntime, SampleView, capture_sample_view
from optionsbeta.market_data.sdk import ProviderError
from optionsbeta.market_data.sessions import MINUTE, instant
from optionsbeta.market_data.field_presence import FieldPresenceAggregate
from optionsbeta.market_data.state import IV_PRESENT, classify_iv
from optionsbeta.market_data.webull_contracts import EXPIRY, RULE_REVISION, rule_revision_for_expiry
from optionsbeta.strategy.types import ResearchBook

GATED_SESSION = date(2026, 12, 14)
GATED_OPEN_NS = instant(GATED_SESSION, 9, 30)
GATED_DECISION_END_NS = instant(EXPIRY, 16, 0)
GATED_EXPIRY_NS = instant(EXPIRY, 23, 59)
GATED_CLOCK_DOMAIN = "gated-real-domain"
GATED_RUN_ID = "gated-real-run"
GATED_CONTRACT_ID = "AAPL261218C00100000"
GATED_SOURCE = "gated_test_double"
REAL_SOURCE = "real_webull_observation"
SERIES_MAX = 256
GATED_CUTOFF_OFFSET_NS = 15_000_000_000
SAMPLE_VIEW_TIMEOUT_S = 2.0
CAPTURE_EPOCH_FIELDS = 6


def canonical_capture_epoch(
    view: object,
    *,
    fallback_membership: tuple[str, ...] = (),
) -> tuple[object, ...]:
    """Six-field continuity epoch shared by capture, owner, preflight, and handoff."""
    membership = tuple(getattr(view, "membership_ids", ()) or ())
    if not membership and not getattr(view, "dynamic_membership", False):
        membership = tuple(fallback_membership or ())
    admission = getattr(view, "member_admission", ()) or ()
    if isinstance(admission, dict):
        admission = tuple(sorted(admission.items()))
    else:
        admission = tuple(admission)
    return (
        int(getattr(view, "stream_generation", 0) or 0),
        int(getattr(view, "stock_generation", 0) or 0),
        int(getattr(view, "clock_generation", 0) or 0),
        membership,
        int(getattr(view, "membership_generation", 0) or 0),
        admission,
    )


class SourceRejected(RuntimeError):
    """Real-source adapter refused collection or authentication."""

    def __init__(self, message: str, *, category: str | None = None) -> None:
        self.category = category
        super().__init__(message)


class ObservationSource(Protocol):
    def sample(self, *, now_ns: int, now_mono_ns: int) -> RealFrame | None: ...

    def disconnect(self) -> None: ...

    def connected(self) -> bool: ...


def gated_aapl_contract() -> OptionContract:
    terms = EquityTerms(
        source_revision=rule_revision_for_expiry(EXPIRY),
        underlying_id="AAPL",
        clearing_method="PHYSICAL",
        effective_ns=instant(date(2026, 12, 14), 0),
        last_regular_ns=GATED_DECISION_END_NS,
        last_curb_ns=GATED_DECISION_END_NS + 15 * 60 * 1_000_000_000,
        expiration_ns=GATED_EXPIRY_NS,
        low_tick="0.01",
        high_tick="0.05",
        threshold="3",
    )
    return OptionContract(
        instrument_id=GATED_CONTRACT_ID,
        option_symbol=GATED_CONTRACT_ID,
        underlying="AAPL",
        strike="100",
        expiration_timestamp_ns=GATED_EXPIRY_NS,
        right=OptionRight.CALL,
        exercise_style=ExerciseStyle.AMERICAN,
        settlement_type=SettlementType.PHYSICAL,
        contract_multiplier=100,
        deliverable="100 shares AAPL",
        equity_terms=terms,
        tradable=True,
    )


def gated_book(
    *,
    instrument_id: str,
    available_ns: int,
    bid: str,
    ask: str,
    bid_size: int = 5,
    ask_size: int = 5,
    request_ns: int | None = None,
    receipt_ns: int | None = None,
    source_ns: int | None = None,
    quote_time_ns: int | None = None,
) -> ResearchBook:
    stamp = available_ns
    request = stamp if request_ns is None else request_ns
    receipt = stamp if receipt_ns is None else receipt_ns
    source = stamp if source_ns is None else source_ns
    quote_time = stamp if quote_time_ns is None else quote_time_ns
    return ResearchBook(
        instrument_id=instrument_id,
        bid=bid,
        ask=ask,
        bid_size=bid_size,
        ask_size=ask_size,
        source_ns=source,
        quote_time_ns=quote_time,
        request_ns=request,
        receipt_ns=receipt,
        available_ns=stamp,
        clock_domain_id=GATED_CLOCK_DOMAIN,
        observation_kind="http_request",
        observational_fresh=True,
        observational_skew_ok=True,
    )


def gated_candles(*, count: int = 32, generation: int = 1) -> tuple[FrozenCandle, ...]:
    rows: list[FrozenCandle] = []
    for index in range(count):
        start = GATED_OPEN_NS + index * MINUTE
        close = Decimal("100")
        candle = Candle(
            instrument_id="AAPL",
            start_ns=start,
            end_ns=start + MINUTE,
            open=close - Decimal("0.05"),
            high=close + Decimal("0.20"),
            low=close - Decimal("0.20"),
            close=close,
            volume=Decimal("50") + Decimal(index),
            amount=Decimal("5000") + Decimal(index),
            is_complete=True,
            data_quality=DataQuality.COMPLETE_FIELDS,
        )
        rows.append(
            FrozenCandle(
                candle=candle,
                received_ns=candle.end_ns,
                available_ns=candle.end_ns,
                generation=generation,
            )
        )
    return tuple(rows)


def gated_real_request(
    *,
    cutoff_ns: int | None = None,
    mono_ns: int = 0,
    generation: int = 1,
    request_id: str = "gated-aapl-forecast-1",
    count: int = 32,
) -> ForecastRequest:
    candles = gated_candles(count=count, generation=generation)
    last_end = candles[-1].candle.end_ns
    cutoff = cutoff_ns if cutoff_ns is not None else last_end + 15_000_000_000
    timestamps = []
    values_iv = []
    values_premium = []
    for index in range(len(candles)):
        stamp = GATED_OPEN_NS + (index + 1) * MINUTE
        timestamps.append(stamp)
        values_iv.append(Decimal("0.05") + Decimal(index) * Decimal("0.0001"))
        values_premium.append(Decimal("0.25") + Decimal(index) * Decimal("0.0002"))
    iv = trusted_real_observation_series(
        run_id=GATED_RUN_ID,
        contract_id=GATED_CONTRACT_ID,
        timestamps_ns=timestamps,
        available_ns=timestamps,
        values=values_iv,
        provenance=SeriesProvenance.GATED_TEST_DOUBLE,
    )
    premium = trusted_real_observation_series(
        run_id=GATED_RUN_ID,
        contract_id=GATED_CONTRACT_ID,
        timestamps_ns=timestamps,
        available_ns=timestamps,
        values=values_premium,
        provenance=SeriesProvenance.GATED_TEST_DOUBLE,
    )
    return ForecastRequest(
        request_id=request_id,
        cutoff_ns=cutoff,
        mono_ns=mono_ns,
        generation=generation,
        stream_generation=1,
        revision=1,
        run_id=GATED_RUN_ID,
        clock_domain=GATED_CLOCK_DOMAIN,
        health_epoch=1,
        symbol="AAPL",
        candles=candles,
        iv_series=iv,
        premium_series=premium,
        contract_id=GATED_CONTRACT_ID,
        option_expiration_ns=GATED_DECISION_END_NS,
        iv_unit="annualized_decimal",
        synthetic=False,
    )


def gated_real_frame(
    *,
    ask: str = "0.04",
    bid: str = "0.01",
    observed_iv: str | None = "0.05",
    option_overrides: dict[str, object] | None = None,
    underlying_overrides: dict[str, object] | None = None,
    request_id: str = "gated-aapl-forecast-1",
    cutoff_ns: int | None = None,
    mono_ns: int = 0,
) -> RealFrame:
    request = gated_real_request(request_id=request_id, cutoff_ns=cutoff_ns, mono_ns=mono_ns)
    option = gated_book(
        instrument_id=GATED_CONTRACT_ID,
        available_ns=request.cutoff_ns,
        bid=bid,
        ask=ask,
    )
    underlying = gated_book(
        instrument_id="AAPL",
        available_ns=request.cutoff_ns,
        bid="100.00",
        ask="100.05",
    )
    if option_overrides:
        option = ResearchBook.model_validate({**option.model_dump(), **option_overrides})
    if underlying_overrides:
        underlying = ResearchBook.model_validate({**underlying.model_dump(), **underlying_overrides})
    option, underlying = recompute_books(option, underlying, now_ns=request.cutoff_ns)
    return RealFrame(
        request=request,
        contract=gated_aapl_contract(),
        option_book=option,
        underlying_book=underlying,
        observed_iv=None if observed_iv is None else Decimal(observed_iv),
        source_kind=GATED_SOURCE,
        synthetic=False,
    )


def _shift_frozen_candle(item: FrozenCandle, *, shift_ns: int, generation: int) -> FrozenCandle:
    candle = item.candle.model_copy(
        update={
            "start_ns": item.candle.start_ns + shift_ns,
            "end_ns": item.candle.end_ns + shift_ns,
        }
    )
    return item.model_copy(
        update={
            "candle": candle,
            "received_ns": item.received_ns + shift_ns,
            "available_ns": item.available_ns + shift_ns,
            "generation": generation,
        }
    )


def restamp_gated_frame(
    frame: RealFrame,
    *,
    now_ns: int,
    now_mono_ns: int,
    generation: int,
    request_id: str | None = None,
) -> RealFrame:
    """Restamp a labeled gated frame onto the current sample clock. Not a genuine observation."""
    candles = frame.request.candles
    if not candles:
        raise SourceRejected("gated test frame requires complete candles")
    last_end = candles[-1].candle.end_ns
    target_last_end = now_ns - GATED_CUTOFF_OFFSET_NS
    shift = target_last_end - last_end
    shifted = tuple(_shift_frozen_candle(item, shift_ns=shift, generation=generation) for item in candles)

    def _shift_series(points: tuple) -> tuple:
        return tuple(
            point.model_copy(
                update={
                    "timestamp_ns": point.timestamp_ns + shift,
                    "available_ns": point.available_ns + shift,
                }
            )
            for point in points
        )

    request = frame.request.model_copy(
        update={
            "request_id": request_id or f"{frame.request.request_id}:{now_ns}:{generation}",
            "cutoff_ns": now_ns,
            "mono_ns": now_mono_ns,
            "generation": generation,
            "revision": generation,
            "health_epoch": generation,
            "candles": shifted,
            "iv_series": _shift_series(frame.request.iv_series),
            "premium_series": _shift_series(frame.request.premium_series),
        }
    )
    option = gated_book(
        instrument_id=frame.option_book.instrument_id,
        available_ns=now_ns,
        bid=format(frame.option_book.bid, "f"),
        ask=format(frame.option_book.ask, "f"),
        bid_size=frame.option_book.bid_size,
        ask_size=frame.option_book.ask_size,
    )
    underlying = gated_book(
        instrument_id=frame.underlying_book.instrument_id,
        available_ns=now_ns,
        bid=format(frame.underlying_book.bid, "f"),
        ask=format(frame.underlying_book.ask, "f"),
        bid_size=frame.underlying_book.bid_size,
        ask_size=frame.underlying_book.ask_size,
    )
    option, underlying = recompute_books(option, underlying, now_ns=now_ns)
    return RealFrame(
        request=request,
        contract=frame.contract,
        option_book=option,
        underlying_book=underlying,
        observed_iv=frame.observed_iv,
        source_kind=frame.source_kind,
        synthetic=False,
    )


@dataclass
class GatedTestMarketSource:
    """Labeled adapter-contract source. Not a genuine Webull observation."""

    frames: tuple[RealFrame, ...]
    index: int = 0
    generation: int = 0
    is_connected: bool = True

    def sample(self, *, now_ns: int, now_mono_ns: int) -> RealFrame | None:
        _ = FRESH_NS
        if not self.is_connected:
            raise SourceRejected("market source is disconnected")
        if not self.frames:
            return None
        template = self.frames[min(self.index, len(self.frames) - 1)]
        if self.index < len(self.frames) - 1:
            self.index += 1
        self.generation += 1
        return restamp_gated_frame(
            template,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            generation=self.generation,
        )

    def connect(self) -> None:
        self.is_connected = True

    def disconnect(self) -> None:
        self.is_connected = False

    def connected(self) -> bool:
        return self.is_connected


OBSERVATION_KIND_BY_SOURCE = {"webull.http": "http_request", "webull.mqtt": "source_change"}


def _observation_kind(observation_kind: str | None, source: str | None) -> str:
    mapped = None
    if source is not None:
        mapped = OBSERVATION_KIND_BY_SOURCE.get(source)
        if mapped is None:
            raise SourceRejected("unverified observation source")
    if observation_kind is not None:
        if observation_kind not in OBSERVATION_KIND_BY_SOURCE.values():
            raise SourceRejected("unknown observation kind")
        if mapped is not None and mapped != observation_kind:
            raise SourceRejected("observation kind contradicts its source")
        return observation_kind
    return mapped or "http_request"


def _quote_book(
    *,
    instrument_id: str,
    quote: OptionQuote | UnderlyingQuote,
    available_ns: int,
    request_ns: int | None,
    receipt_ns: int,
    clock_domain_id: str,
    observation_kind: str | None = None,
    source: str | None = None,
) -> ResearchBook:
    if quote.bid is None or quote.ask is None or quote.bid_size is None or quote.ask_size is None:
        raise SourceRejected("current book is incomplete")
    kind = _observation_kind(observation_kind, source)
    return ResearchBook(
        instrument_id=instrument_id,
        bid=format(quote.bid, "f"),
        ask=format(quote.ask, "f"),
        bid_size=int(quote.bid_size),
        ask_size=int(quote.ask_size),
        source_ns=quote.timestamp_ns,
        quote_time_ns=quote.timestamp_ns,
        request_ns=request_ns,
        receipt_ns=receipt_ns,
        available_ns=available_ns,
        clock_domain_id=clock_domain_id,
        observation_kind=kind,
        observational_fresh=True,
        observational_skew_ok=True,
    )


RAW_MAX = 4096
# (available_ns, receipt_ns, quote_time_ns, value). quote_time is the BBO-change
# stamp and is provenance only; M1 bucketing uses processing availability.
RawPoint = tuple[int, int, int, Decimal]


def _bucket_end(available_ns: int) -> int:
    return -(-available_ns // MINUTE) * MINUTE


def _ingest_raw(
    rows: list[RawPoint],
    *,
    available_ns: int,
    receipt_ns: int,
    quote_time_ns: int,
    value: Decimal,
) -> list[RawPoint]:
    """Append one causal observation. Identical reobservations refresh within a bucket."""
    if not value.is_finite():
        raise SourceRejected("non-finite option series observation")
    if rows:
        last_available, last_receipt, last_quote_time, last_value = rows[-1]
        if available_ns < last_available or receipt_ns < last_receipt:
            raise SourceRejected("out-of-order option observation availability")
        if quote_time_ns < last_quote_time:
            raise SourceRejected("out-of-order quote-change history")
        if available_ns == last_available:
            if (quote_time_ns, value) != (last_quote_time, last_value) or receipt_ns != last_receipt:
                raise SourceRejected("conflicting option observation at one availability")
            return rows
        if (quote_time_ns, value) == (last_quote_time, last_value) and _bucket_end(
            available_ns
        ) == _bucket_end(last_available):
            rows[-1] = (available_ns, receipt_ns, quote_time_ns, value)
            return rows
    rows.append((available_ns, receipt_ns, quote_time_ns, value))
    return rows[-RAW_MAX:]


def _m1_series_from_raw(
    raw: Sequence[RawPoint],
    candles: Sequence[Candle],
    *,
    min_bars: int,
) -> tuple[tuple[int, int, Decimal], ...]:
    """Trailing contiguous M1 points ``(candle.end_ns, candle.end_ns, value)``.

    Each bucket takes the latest raw observation with ``start < available <= end``.
    Empty buckets end the tail: no carry-forward and no interpolation.
    """
    if min_bars < 1:
        raise ValueError("min_bars must be positive")
    if not candles:
        return ()
    stamps = [row[0] for row in raw]
    if stamps != sorted(stamps):
        raise SourceRejected("raw option observations are not chronological")
    points: list[tuple[int, int, Decimal]] = []
    expected_end: int | None = None
    for candle in reversed(candles):
        if candle.end_ns - candle.start_ns != MINUTE:
            break
        if expected_end is not None and candle.end_ns != expected_end:
            break
        index = bisect_right(stamps, candle.end_ns) - 1
        if index < 0 or raw[index][0] <= candle.start_ns:
            break
        points.append((candle.end_ns, candle.end_ns, raw[index][3]))
        expected_end = candle.start_ns
    if len(points) < min_bars:
        return ()
    return tuple(reversed(points))


@dataclass
class AdapterTransportSource:
    """Ingestion through WebullReadOnlyAdapter over an injected GET transport."""

    transport: ReadOnlyGetTransport
    contract: OptionContract
    stock_quote: Callable[[], UnderlyingQuote]
    candles: Callable[[], tuple[FrozenCandle, ...]]
    source_kind: str = GATED_SOURCE
    clock_domain_id: str = GATED_CLOCK_DOMAIN
    run_id: str = GATED_RUN_ID
    adapter: WebullReadOnlyAdapter = field(init=False)
    is_connected: bool = False
    generation: int = 0
    _iv: list[tuple[int, int, Decimal]] = field(default_factory=list)
    _premium: list[tuple[int, int, Decimal]] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.adapter = WebullReadOnlyAdapter(self.transport)

    def connect(self) -> None:
        self.is_connected = True

    def disconnect(self) -> None:
        self.is_connected = False

    def connected(self) -> bool:
        return self.is_connected

    def sample(self, *, now_ns: int, now_mono_ns: int) -> RealFrame | None:
        if not self.is_connected:
            raise SourceRejected("market source is disconnected")
        quotes = asyncio.run(self.adapter.get_option_snapshots((self.contract.option_symbol,)))
        if len(quotes) != 1:
            raise SourceRejected("option snapshot batch is incomplete")
        quote = quotes[0]
        stock = self.stock_quote()
        candles = self.candles()
        if len(candles) < 32:
            return None
        self.generation += 1
        last_end = candles[-1].candle.end_ns
        shift = (now_ns - GATED_CUTOFF_OFFSET_NS) - last_end
        candles = tuple(
            _shift_frozen_candle(item, shift_ns=shift, generation=self.generation) for item in candles
        )
        available = now_ns
        option = _quote_book(
            instrument_id=self.contract.instrument_id,
            quote=quote,
            available_ns=available,
            request_ns=now_ns,
            receipt_ns=now_ns,
            clock_domain_id=self.clock_domain_id,
        )
        underlying = _quote_book(
            instrument_id=self.contract.underlying,
            quote=stock,
            available_ns=available,
            request_ns=now_ns,
            receipt_ns=now_ns,
            clock_domain_id=self.clock_domain_id,
        )
        option, underlying = recompute_books(option, underlying, now_ns=now_ns)
        observed_iv = quote.implied_volatility
        premium = None if quote.bid is None or quote.ask is None else (quote.bid + quote.ask) / Decimal("2")
        if observed_iv is not None:
            self._iv.append((quote.timestamp_ns, available, observed_iv))
            self._iv = self._iv[-SERIES_MAX:]
        if premium is not None:
            self._premium.append((quote.timestamp_ns, available, premium))
            self._premium = self._premium[-SERIES_MAX:]
        provenance = (
            SeriesProvenance.GATED_TEST_DOUBLE
            if self.source_kind == GATED_SOURCE
            else SeriesProvenance.REAL_WEBULL_OBSERVATION
        )
        iv_series: tuple = ()
        premium_series: tuple = ()
        if len(self._iv) >= 2:
            stamps = [item[0] for item in self._iv]
            available_stamps = [item[1] for item in self._iv]
            iv_series = trusted_real_observation_series(
                run_id=self.run_id,
                contract_id=self.contract.instrument_id,
                timestamps_ns=stamps,
                available_ns=available_stamps,
                values=[item[2] for item in self._iv],
                provenance=provenance,
            )
        if len(self._premium) >= 2:
            premium_series = trusted_real_observation_series(
                run_id=self.run_id,
                contract_id=self.contract.instrument_id,
                timestamps_ns=[item[0] for item in self._premium],
                available_ns=[item[1] for item in self._premium],
                values=[item[2] for item in self._premium],
                provenance=provenance,
            )
        request = ForecastRequest(
            request_id=f"{self.run_id}:{self.contract.instrument_id}:{now_ns}:{self.generation}",
            cutoff_ns=now_ns,
            mono_ns=now_mono_ns,
            generation=self.generation,
            stream_generation=1,
            revision=self.generation,
            run_id=self.run_id,
            clock_domain=self.clock_domain_id,
            health_epoch=self.generation,
            symbol=self.contract.underlying,
            candles=candles[-256:],
            iv_series=iv_series,
            premium_series=premium_series,
            contract_id=self.contract.instrument_id,
            option_expiration_ns=self.contract.equity_terms.last_regular_ns if self.contract.equity_terms else None,
            iv_unit="annualized_decimal" if iv_series else None,
            synthetic=False,
        )
        return RealFrame(
            request=request,
            contract=self.contract,
            option_book=option,
            underlying_book=underlying,
            observed_iv=observed_iv,
            source_kind=self.source_kind,
            synthetic=False,
        )


REAL_CLOCK_DOMAIN = "real-operator"
REAL_RUN_ID = "webull-aapl"
REBIND_MODES = frozenset({"read_only_preflight", "paper_session"})
REBIND_TRANSITIONS = frozenset(
    {
        ("read_only_preflight", "read_only_preflight"),
        ("read_only_preflight", "paper_session"),
        ("paper_session", "paper_session"),
    }
)


class WebullReadOnlySource:
    """Implemented Webull read-only path. Login stays gated; fake transport is offline."""

    def __init__(
        self,
        *,
        authorization_path: str | None = None,
        transport: ReadOnlyGetTransport | None = None,
        runtime: MarketRuntime | None = None,
        adapter_source: AdapterTransportSource | None = None,
        gated: bool = False,
        environment: str = "production",
        shortlist: tuple[str, ...] = (),
        clock_domain_id: str = REAL_CLOCK_DOMAIN,
        context_bars: int = 256,
        held_instrument_id: str | None = None,
        http_client: object | None = None,
        screening_fees: object | None = None,
        screening_cash: object | None = None,
        token_store: object | None = None,
    ) -> None:
        self.screening_fees = screening_fees
        self.screening_cash = screening_cash
        self.authorization_path = authorization_path if authorization_path is not None else authorization_path_from_env()
        self._transport = transport
        self._runtime = runtime
        self._adapter_source = adapter_source
        self.gated = gated or transport is not None or adapter_source is not None
        self.environment = environment
        self.shortlist = shortlist
        self.clock_domain_id = clock_domain_id
        self.context_bars = context_bars
        self.held_instrument_id = held_instrument_id
        self._http_client = http_client
        self._connected = False
        self.authenticated = False
        self.connect_mode: str | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._runtime_error: str | None = None
        self.source_kind = GATED_SOURCE if self.gated else REAL_SOURCE
        self._iv: dict[str, list[RawPoint]] = {}
        self._premium: dict[str, list[RawPoint]] = {}
        self._series_lock = threading.Lock()
        self._authorized_mode: str | None = None
        self._authorized_session_id: str | None = None
        self.last_view: SampleView | None = None
        self._last_series_generation: int = 0
        self._last_stream_generation: int = 0
        self._last_stock_generation: int = 0
        self._last_membership_generation: int = 0
        self._series_admission: dict[str, int] = {}
        self._last_capture_ok: bool = False
        self.bootstrap_coverage: BarCoverage | None = None
        self.field_presence = FieldPresenceAggregate()
        self._token_store = token_store
        self.last_postcompute_capture = None

    def connect(self, *, mode: str = "read_only_preflight") -> None:
        if self._adapter_source is not None:
            self._adapter_source.connect()
            self._connected = True
            self.authenticated = False
            self.connect_mode = mode
            return
        if self._transport is not None:
            if self._adapter_source is None:
                raise SourceRejected("injected adapter transport requires an AdapterTransportSource")
        if self._runtime is not None and mode != "entitlement_metadata":
            self._bind_authorized_deadline(self._runtime)
            self._start_runtime(self._runtime)
            self._connected = True
            self.authenticated = False
            self.connect_mode = mode
            return
        try:
            require_session_authorization(self.authorization_path or None, mode=mode)
        except AuthorizationRejected as exc:
            raise SourceRejected(str(exc)) from exc
        try:
            parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
        except ReviewRejected as exc:
            raise SourceRejected(str(exc)) from exc
        if mode == "entitlement_metadata":
            # Optional connectivity diagnostic only. Cannot prove licensing rights.
            self._connect_metadata_only()
            self._connected = True
            self.authenticated = True
            self.connect_mode = mode
            return
        if mode not in {"read_only_discovery", "read_only_preflight", "paper_session"}:
            raise SourceRejected("unknown Webull source connect mode")
        permissions = evaluate_permissions()
        if not genuine_execution_permitted(permissions):
            raise SourceRejected(permissions.limitation)
        # Discovery may run without a preexisting frozen shortlist. Preflight/paper require it.
        require_frozen = mode in {"read_only_preflight", "paper_session"}
        # Record the originally validated mode before the challenge so the
        # post-challenge recheck uses discovery mode rather than preflight.
        self.connect_mode = mode
        try:
            self._connect_authenticated(require_frozen_shortlist=require_frozen, mode=mode)
        except Exception:
            self.disconnect()
            raise
        self._connected = True
        self.authenticated = True
        self.connect_mode = mode
        self._authorized_mode = mode
        try:
            from optionsbeta.activation.authorization import parse_session_authorization

            self._authorized_session_id = parse_session_authorization(self.authorization_path or None).session_id
        except AuthorizationRejected as exc:
            raise SourceRejected(str(exc)) from exc

    def _connect_metadata_only(self) -> None:
        import os

        from optionsbeta.core.clock import SystemClock
        from optionsbeta.market_data.probe import HOSTS, _clients
        from optionsbeta.market_data.rate_limit import Budgets

        if self.environment not in HOSTS:
            raise SourceRejected("unknown Webull environment")
        budgets = Budgets(SystemClock(), environment=self.environment)
        http, _stream = _clients(self.environment, "AAPL", "US_STOCK", budgets, os.getenv)
        self._http_client = http
        # Metadata-only: no MarketRuntime, no quote sampling, no OMS.

    def _verify_webull_session(self, http, budgets) -> None:
        """Reuse a confirmed NORMAL token or complete one in-app challenge."""
        import asyncio
        import os

        from optionsbeta.market_data.sdk import Failure, ProviderError
        from optionsbeta.market_data.token_session import authorize_http_session
        from optionsbeta.market_data.token_store import TokenStoreError, default_token_store

        from optionsbeta.activation.authorization import parse_session_authorization
        from optionsbeta.core.clock import SystemClock

        auth = parse_session_authorization(self.authorization_path or None)
        deadline_utc_ns = int(auth.expires_utc.timestamp() * 1_000_000_000)
        remaining_s = (deadline_utc_ns - SystemClock().utc_now_ns()) / 1_000_000_000
        if remaining_s <= 0:
            raise SourceRejected("session authorization deadline has passed", category="timeout")
        auth_wait_s = min(295.0, remaining_s)

        def _stop() -> str | None:
            from optionsbeta.dashboard.session_host import STARTUP_STOP

            kind = STARTUP_STOP.get("kind")
            return None if not kind else str(kind)

        async def _run() -> str:
            from optionsbeta.core.clock import SystemClock
            from optionsbeta.market_data.token_session import _bounded_await, _guard

            clock = SystemClock()
            envelope = {
                "stop_requested": _stop,
                "deadline_utc_ns": deadline_utc_ns,
                "clock_utc_ns": clock.utc_now_ns,
            }
            _guard(**envelope)
            await _bounded_await(budgets.warmup, **envelope)
            store = self._token_store if self._token_store is not None else default_token_store()
            return await authorize_http_session(
                http,
                budgets,
                environment=self.environment,
                getenv=os.getenv,
                store=store,
                stop_requested=_stop,
                clock_utc_ns=clock.utc_now_ns,
                timeout_s=auth_wait_s,
                deadline_utc_ns=deadline_utc_ns,
            )

        try:
            status = asyncio.run(_run())
        except TokenStoreError as exc:
            raise SourceRejected(str(exc)) from exc
        except ProviderError as exc:
            if exc.kind == Failure.CANCELLED:
                raise SourceRejected("startup stop requested during authentication challenge") from exc
            if exc.kind == Failure.TIMEOUT:
                raise SourceRejected("webull in-app session verification timed out") from exc
            category = f":{exc.category}" if exc.category else ""
            http_status = "" if exc.http_status is None else f":http_{exc.http_status}"
            raise SourceRejected(f"webull authentication failed{http_status}{category}") from exc
        if status not in {"session_verified", "session_verified_no_app_check", "session_verified_reused"}:
            raise SourceRejected(f"webull authentication did not complete: {status}")

    def _connect_authenticated(self, *, require_frozen_shortlist: bool, mode: str) -> None:
        import os

        from optionsbeta.activation.scope import (
            MAX_DTE,
            MAX_MONITORED_CONTRACTS,
            MIN_DTE,
            MIN_READY_FOR_ENTRY,
            load_frozen_shortlist,
            require_rule_scope,
        )
        from optionsbeta.broker.webull_read_only import WebullReadOnlyAdapter
        from optionsbeta.config import UniverseConfig
        from optionsbeta.core.clock import SystemClock
        from optionsbeta.market_data.probe import HOSTS, _clients
        from optionsbeta.market_data.rate_limit import Budgets

        if self.environment not in HOSTS:
            raise SourceRejected("unknown Webull environment")
        shortlist = self.shortlist or load_frozen_shortlist(os.environ.get("OPTIONSBETA_SHORTLIST_PATH"))
        now_ns = SystemClock().utc_now_ns()
        if require_frozen_shortlist:
            require_rule_scope(now_ns=now_ns, shortlist=shortlist)
            if len(shortlist) < MIN_READY_FOR_ENTRY or len(shortlist) > MAX_MONITORED_CONTRACTS:
                raise SourceRejected(
                    f"preflight/paper require a frozen membership of "
                    f"{MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS} contracts"
                )
        else:
            # Discovery-only: rule scope must still be valid; membership may be empty until freeze.
            require_rule_scope(now_ns=now_ns, shortlist=())
        self.shortlist = shortlist
        budgets = Budgets(SystemClock(), environment=self.environment)
        http, stream = _clients(self.environment, "AAPL", "US_STOCK", budgets, os.getenv)
        self._http_client = http
        # Probe-style in-app verify before MarketRuntime; official connect previously skipped this
        # and discovery/bind failed closed when the session token still required a challenge.
        self._verify_webull_session(http, budgets)
        # Auth/deadline and rule scope must still be valid after challenge before runtime starts.
        if not self.authorization_path:
            raise SourceRejected("session authorization path is required after verify")
        try:
            from optionsbeta.activation.authorization import require_session_authorization

            auth = require_session_authorization(self.authorization_path, mode=mode)
            from datetime import datetime, timezone

            from optionsbeta.market_data.sessions import market_date

            if (
                market_date(SystemClock().utc_now_ns()) <= datetime(2026, 12, 21, tzinfo=timezone.utc).date()
                and SystemClock().utc_now_ns()
                >= int(datetime(2026, 12, 21, 20, 50, tzinfo=timezone.utc).timestamp() * 1_000_000_000)
            ):
                raise SourceRejected("effective session deadline 2026-12-21T20:50:00Z has passed")
            if auth.mode != mode:
                raise SourceRejected("session authorization mode no longer matches the requested connect mode")
            self._authorized_mode = auth.mode
            self._authorized_session_id = auth.session_id
            require_rule_scope(
                now_ns=SystemClock().utc_now_ns(),
                shortlist=shortlist if require_frozen_shortlist else (),
            )
        except SourceRejected:
            raise
        except Exception as exc:  # noqa: BLE001 - surface as source rejection
            raise SourceRejected(f"session authorization invalid after verify: {exc}") from exc
        runtime = MarketRuntime(
            UniverseConfig(
                tickers=("AAPL",),
                directions=("CALL", "PUT"),
                min_dte=MIN_DTE,
                max_dte=MAX_DTE,
            ),
            {"AAPL": "US_STOCK"},
            budgets,
            http,
            stream,
            WebullReadOnlyAdapter(http),
            synthetic=False,
            shortlist=MAX_MONITORED_CONTRACTS,
        )
        self._runtime = runtime
        runtime.screening_fees = self.screening_fees
        runtime.screening_cash = self.screening_cash
        runtime.authorized_deadline_ns = int(auth.expires_utc.timestamp() * 1_000_000_000)
        self._start_runtime(runtime)
        if MIN_READY_FOR_ENTRY <= len(shortlist) <= MAX_MONITORED_CONTRACTS:
            try:
                self._bind_frozen_shortlist(runtime, shortlist)
            except SourceRejected:
                self.disconnect()
                raise
        # Initial membership may be replaced by owner-loop screening of bounded chain probes.
        self._enable_dynamic_membership(runtime)
        self._bootstrap_underlying(runtime)

    def _enable_dynamic_membership(self, runtime: MarketRuntime) -> None:
        import concurrent.futures

        loop = self._loop
        if loop is None:
            raise SourceRejected("Webull runtime loop is unavailable for screened membership")
        runtime.screening_fees = self.screening_fees
        runtime.screening_cash = self.screening_cash

        async def _enable() -> None:
            runtime.enable_dynamic_membership()

        future = asyncio.run_coroutine_threadsafe(_enable(), loop)
        try:
            future.result(timeout=10)
        except Exception as exc:  # noqa: BLE001
            future.cancel()
            raise SourceRejected(str(exc) or "screened membership could not start") from exc

    def sync_membership_from_runtime(self, captured: tuple[str, ...] | None = None) -> tuple[str, ...]:
        runtime = self._runtime
        if runtime is None or not getattr(runtime, "dynamic_membership", False):
            return tuple(self.shortlist or ())
        if captured is None:
            # Callers outside a capture may publish the runtime membership.
            current = tuple(getattr(runtime, "membership_ids", ()) or ())
        else:
            current = tuple(captured)
        if current != tuple(self.shortlist or ()):
            removed = set(self.shortlist or ()) - set(current)
            if removed:
                with self._series_lock:
                    for instrument_id in removed:
                        self._iv.pop(instrument_id, None)
                        self._premium.pop(instrument_id, None)
                        self._series_admission.pop(instrument_id, None)
            self.shortlist = current
        return tuple(self.shortlist or ())

    def _bootstrap_underlying(self, runtime: MarketRuntime, *, timeout_s: float = 60.0) -> None:
        """Seed underlying RTH M1 context on the runtime loop before sampling. Non-fatal.

        A failed bootstrap leaves warmup to the live refresh; the coverage is
        kept as counts only in ``bootstrap_coverage``.
        """
        import concurrent.futures

        loop, thread = self._loop, self._thread
        if loop is None or thread is None or not thread.is_alive():
            raise SourceRejected(self._runtime_error or "Webull runtime is unavailable for context bootstrap")
        future = asyncio.run_coroutine_threadsafe(
            runtime.bootstrap_underlying_context(REAL_UNDERLYING, context_bars=self.context_bars), loop
        )
        try:
            import time as _time

            from optionsbeta.dashboard.session_host import STARTUP_STOP

            waited = 0.0
            while True:
                if STARTUP_STOP.get("kind"):
                    future.cancel()
                    raise SourceRejected(f"startup stop requested during bootstrap: {STARTUP_STOP['kind']}")
                try:
                    self.bootstrap_coverage = future.result(timeout=0.25)
                    break
                except concurrent.futures.TimeoutError:
                    waited += 0.25
                    if waited >= timeout_s:
                        raise
        except concurrent.futures.TimeoutError:
            future.cancel()
            self.bootstrap_coverage = None
        except (ProviderError, ValueError, OverflowError) as exc:
            raise SourceRejected(str(exc) or "underlying context bootstrap failed") from exc

    def _bind_frozen_shortlist(
        self,
        runtime: MarketRuntime,
        shortlist: tuple[str, ...],
        *,
        timeout_s: float = 60.0,
        poll_s: float = 0.25,
    ) -> None:
        """Resolve frozen IDs from discovered contracts and pin runtime membership on its loop."""
        import concurrent.futures
        import time

        async def _resolve_and_bind() -> bool:
            if runtime.universe is None:
                return False
            missing = [item for item in shortlist if item not in runtime._known]
            if missing:
                raise ValueError("frozen shortlist contracts are absent from the discovered universe")
            runtime.bind_frozen_shortlist(tuple(runtime._known[item] for item in shortlist))
            return True

        deadline = time.monotonic() + timeout_s
        while True:
            if self._runtime_error:
                raise SourceRejected(self._runtime_error)
            loop = self._loop
            if loop is None or self._thread is None or not self._thread.is_alive():
                raise SourceRejected("Webull runtime is unavailable for shortlist binding")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SourceRejected("frozen shortlist could not be resolved before the binding deadline")
            future = asyncio.run_coroutine_threadsafe(_resolve_and_bind(), loop)
            try:
                bound = future.result(timeout=remaining)
            except concurrent.futures.TimeoutError:
                future.cancel()
                raise SourceRejected("frozen shortlist binding timed out") from None
            except (ValueError, OverflowError) as exc:
                raise SourceRejected(str(exc)) from exc
            if bound:
                return
            time.sleep(min(poll_s, max(0.0, deadline - time.monotonic())))

    def _bind_authorized_deadline(self, runtime: MarketRuntime) -> None:
        path = self.authorization_path
        if not path:
            return
        try:
            from optionsbeta.activation.authorization import parse_session_authorization

            auth = parse_session_authorization(path)
        except Exception:
            return
        runtime.authorized_deadline_ns = int(auth.expires_utc.timestamp() * 1_000_000_000)

    def _start_runtime(self, runtime: MarketRuntime) -> None:
        if self._thread is not None:
            return
        loop = asyncio.new_event_loop()
        self._loop = loop
        self._runtime_error = None

        def _run() -> None:
            asyncio.set_event_loop(loop)
            try:
                loop.run_until_complete(runtime.run())
            except Exception as exc:  # noqa: BLE001 - propagate via connected()/sample
                self._runtime_error = str(exc) or "webull runtime thread failed"
                self._connected = False

        self._thread = threading.Thread(target=_run, name="webull-runtime", daemon=True)
        self._thread.start()

    def _series_for(
        self,
        store: dict[str, list[RawPoint]],
        contract_id: str,
        candles: Sequence[Candle],
        *,
        cutoff_ns: int,
        min_bars: int = 2,
    ) -> tuple:
        rows = [row for row in store.get(contract_id, ()) if row[0] <= cutoff_ns]
        bars = tuple(item for item in candles if item.end_ns <= cutoff_ns)[-self.context_bars :]
        points = _m1_series_from_raw(rows, bars, min_bars=min_bars)
        if not points:
            return ()
        provenance = (
            SeriesProvenance.GATED_TEST_DOUBLE
            if self.source_kind == GATED_SOURCE
            else SeriesProvenance.REAL_WEBULL_OBSERVATION
        )
        return trusted_real_observation_series(
            run_id=REAL_RUN_ID,
            contract_id=contract_id,
            timestamps_ns=[item[0] for item in points],
            available_ns=[item[1] for item in points],
            values=[item[2] for item in points],
            provenance=provenance,
        )

    @staticmethod
    def _observed_iv(observation) -> Decimal | None:
        """Admitted auxiliary IV only. Quote-borne IV is a gated-double fallback."""
        auxiliary = getattr(observation, "auxiliary", None)
        if auxiliary is not None:
            return auxiliary.implied_volatility if auxiliary.iv_status == IV_PRESENT else None
        value, status = classify_iv(getattr(observation.quote, "implied_volatility", None))
        return value if status == IV_PRESENT else None

    def _capture_view(
        self,
        *,
        timeout_s: float | None = None,
        pump: Callable[[], None] | None = None,
        stop_requested: Callable[[], bool] | None = None,
    ) -> SampleView:
        """monitor→measure→candles as one step on the runtime loop; never from this thread."""
        import concurrent.futures
        import time

        runtime = self._runtime
        held = self.held_instrument_id
        loop, thread = self._loop, self._thread
        limit = SAMPLE_VIEW_TIMEOUT_S if timeout_s is None else min(SAMPLE_VIEW_TIMEOUT_S, float(timeout_s))
        if loop is not None and thread is not None:
            if not thread.is_alive():
                raise SourceRejected(
                    self._runtime_error or "Webull runtime thread is not running",
                    category="source",
                )
            atomic = getattr(runtime, "atomic_sample_view", None)
            if atomic is None:
                raise SourceRejected("runtime does not expose an atomic loop sample", category="source")
            if limit <= 0:
                raise SourceRejected("atomic runtime sample timed out", category="timeout")
            future = asyncio.run_coroutine_threadsafe(atomic(held), loop)
            deadline = time.monotonic() + limit
            view = None
            while view is None:
                if pump is not None:
                    pump()
                if stop_requested is not None and stop_requested():
                    future.cancel()
                    raise SourceRejected("atomic runtime sample stopped", category="timeout")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    future.cancel()
                    raise SourceRejected("atomic runtime sample timed out", category="timeout")
                slice_s = min(0.01, remaining) if pump is not None or stop_requested is not None else remaining
                try:
                    view = future.result(timeout=slice_s)
                except concurrent.futures.TimeoutError:
                    if pump is None and stop_requested is None:
                        future.cancel()
                        raise SourceRejected("atomic runtime sample timed out", category="timeout") from None
                    continue
                except SourceRejected:
                    raise
                except Exception as exc:  # noqa: BLE001 - surfaced as an explicit source fault
                    text = str(exc) or "atomic runtime sample failed"
                    category = "clock" if "clock" in text.lower() else "source"
                    raise SourceRejected(text, category=category) from exc
            if view is None:
                raise SourceRejected("atomic runtime sample timed out", category="timeout")
        else:
            # No runtime loop thread (offline injected runtime): this caller is the sole accessor.
            tickers = tuple(getattr(getattr(runtime, "config", None), "tickers", ()) or ())
            view = capture_sample_view(runtime, held, symbols=tickers)
        if view.monitor_error:
            self._last_capture_ok = False
            text = str(view.monitor_error)
            category = "clock" if "clock" in text.lower() else "source"
            raise SourceRejected(text, category=category)
        self._maybe_clear_series_on_generation(view)
        self.last_view = view
        self._last_capture_ok = True
        return view

    def _clear_option_series(self) -> None:
        """Drop IV/mid histories so a reconnect cannot inherit prior-session points."""
        with self._series_lock:
            self._iv.clear()
            self._premium.clear()
            self._series_admission.clear()

    def _drop_series(self, instrument_id: str) -> None:
        with self._series_lock:
            self._iv.pop(instrument_id, None)
            self._premium.pop(instrument_id, None)
            self._series_admission.pop(instrument_id, None)

    def _maybe_clear_series_on_generation(self, view: SampleView) -> None:
        """Reset series on continuity breaks and on member leave/re-admit.

        Probe-only rotation must not rewarm retained members. A demoted member
        must not keep warmup, even if it stays as a probe or re-enters between
        captures with the same membership tuple.
        """
        state_gen = int(view.state_generation)
        stream_gen = int(view.stream_generation)
        stock_gen = int(view.stock_generation)
        reconnect = (
            (self._last_stream_generation and stream_gen != self._last_stream_generation)
            or (self._last_stock_generation and stock_gen != self._last_stock_generation)
        )
        clock_gen = int(getattr(view, "clock_generation", 0))
        clock_changed = bool(
            getattr(self, "_last_clock_generation", 0) and clock_gen != self._last_clock_generation
        )
        self._last_clock_generation = clock_gen
        membership_gen = int(getattr(view, "membership_generation", 0) or 0)
        admission = dict(getattr(view, "member_admission", ()) or ())
        members = set(getattr(view, "membership_ids", ()) or ())
        pinned = set(getattr(view, "pinned_ids", ()) or ())
        dynamic = bool(getattr(view, "dynamic_membership", False))
        if reconnect or clock_changed:
            self._clear_option_series()
        elif dynamic or members or pinned:
            with self._series_lock:
                known = set(self._iv) | set(self._premium) | set(self._series_admission)
            for instrument_id in known:
                if instrument_id in pinned:
                    continue
                current_admission = admission.get(instrument_id)
                stored = self._series_admission.get(instrument_id)
                if instrument_id not in members:
                    self._drop_series(instrument_id)
                elif (
                    stored is not None
                    and current_admission is not None
                    and stored != current_admission
                ):
                    self._drop_series(instrument_id)
        elif self._last_series_generation and state_gen != self._last_series_generation:
            self._clear_option_series()
        self._last_series_generation = state_gen
        self._last_stream_generation = stream_gen
        self._last_stock_generation = stock_gen
        self._last_membership_generation = membership_gen

    def _ingest_snapshot(self, snapshot) -> Decimal | None:
        """Append causal raw IV/premium points for one contract. Returns admitted IV."""
        contract_id = snapshot.contract.instrument_id
        observation = snapshot.option
        quote = observation.quote
        self.field_presence.note_admitted_aux(getattr(observation, "auxiliary", None))
        iv = self._observed_iv(observation)
        bid = getattr(quote, "bid", None)
        ask = getattr(quote, "ask", None)
        bid_size = getattr(quote, "bid_size", None)
        ask_size = getattr(quote, "ask_size", None)
        usable_quote = (
            bid is not None
            and ask is not None
            and bid_size is not None
            and ask_size is not None
            and Decimal(str(bid)) > 0
            and Decimal(str(ask)) > 0
            and int(bid_size) > 0
            and int(ask_size) > 0
            and Decimal(str(bid)) < Decimal(str(ask))
        )
        # Warmup collection continues for retained members with a usable quote/IV
        # even when the current entry screen fails on spread or affordability.
        if not usable_quote:
            iv = None
        premium = (
            None
            if not usable_quote or bid is None or ask is None
            else (Decimal(str(bid)) + Decimal(str(ask))) / Decimal("2")
        )
        quote_time = int(quote.timestamp_ns)
        available = int(observation.available_ns or snapshot.cutoff_ns)
        receipt_ns = int(observation.received_ns)
        cutoff = int(getattr(snapshot, "cutoff_ns", available) or available)
        age_ns = cutoff - available
        # Observational freshness is required for causal warmup collection.
        if age_ns < 0 or age_ns > 2_000_000_000:
            iv = None
            premium = None
        with self._series_lock:
            if iv is not None:
                self._iv[contract_id] = _ingest_raw(
                    self._iv.setdefault(contract_id, []),
                    available_ns=available,
                    receipt_ns=receipt_ns,
                    quote_time_ns=quote_time,
                    value=iv,
                )
            if premium is not None:
                self._premium[contract_id] = _ingest_raw(
                    self._premium.setdefault(contract_id, []),
                    available_ns=available,
                    receipt_ns=receipt_ns,
                    quote_time_ns=quote_time,
                    value=premium,
                )
            admission = dict(getattr(getattr(self, "last_view", None), "member_admission", ()) or ())
            if contract_id in admission:
                self._series_admission[contract_id] = int(admission[contract_id])
        if iv is not None:
            self.field_presence.note_consumed(implied_volatility=True)
        if premium is not None:
            self.field_presence.note_consumed(premium=True)
        return iv

    def _book_update(self, snapshot, *, now_ns: int) -> BookUpdate | None:
        """Executable book pair for one contract, independent of forecast/IV readiness."""
        observation = snapshot.option
        quote = observation.quote
        if any(getattr(quote, name, None) is None for name in ("bid", "ask", "bid_size", "ask_size")):
            return None
        option = _quote_book(
            instrument_id=snapshot.contract.instrument_id,
            quote=quote,  # type: ignore[arg-type]
            available_ns=int(observation.available_ns or snapshot.cutoff_ns),
            request_ns=observation.requested_ns,
            receipt_ns=int(observation.received_ns),
            clock_domain_id=self.clock_domain_id,
            source=getattr(observation, "source", None),
        )
        stock_quote = snapshot.stock.quote
        if any(getattr(stock_quote, name, None) is None for name in ("bid", "ask", "bid_size", "ask_size")):
            return None
        underlying = _quote_book(
            instrument_id=snapshot.contract.underlying,
            quote=stock_quote,  # type: ignore[arg-type]
            available_ns=snapshot.stock.available_ns or snapshot.cutoff_ns,
            request_ns=snapshot.stock.requested_ns,
            receipt_ns=snapshot.stock.received_ns,
            clock_domain_id=self.clock_domain_id,
            source=getattr(snapshot.stock, "source", None),
        )
        option, underlying = recompute_books(option, underlying, now_ns=now_ns)
        return BookUpdate(
            contract=snapshot.contract,
            option_book=option,
            underlying_book=underlying,
            source_kind=self.source_kind,
            observed_iv=self._observed_iv(observation),
            observed_iv_known=True,
        )

    def _frame_from_snapshot(
        self,
        snapshot,
        *,
        view: SampleView,
        books: BookUpdate | None,
        iv: Decimal | None,
    ) -> RealFrame | None:
        from optionsbeta.intelligence.freeze import freeze_real_runtime_request

        contract_id = snapshot.contract.instrument_id
        if books is None or (self.shortlist and contract_id not in self.shortlist):
            return None
        coverage = view.coverage
        candles = tuple(item.candle for item in view.candles(snapshot.contract.underlying))
        try:
            request = freeze_real_runtime_request(
                view,
                coverage,
                run_id=REAL_RUN_ID,
                clock_domain=self.clock_domain_id,
                symbol=snapshot.contract.underlying,
                context_bars=self.context_bars,
                health_epoch=int(view.state_generation),
                contract_id=contract_id,
                iv_series=self._series_for(self._iv, contract_id, candles, cutoff_ns=coverage.cutoff_ns),
                premium_series=self._series_for(self._premium, contract_id, candles, cutoff_ns=coverage.cutoff_ns),
            )
        except Exception:
            return None
        if request.clock_domain != self.clock_domain_id or request.contract_id != contract_id:
            return None
        # coverage.mono_ns from the freeze stays authoritative; the sample clock is not restamped.
        return RealFrame(
            request=request,
            contract=snapshot.contract,
            option_book=books.option_book,
            underlying_book=books.underlying_book,
            observed_iv=iv,
            source_kind=self.source_kind,
            synthetic=False,
        )

    def sample_cycle(self, *, now_ns: int, now_mono_ns: int) -> SampleCycle:
        """Decision frame (when freezable) plus every observed book, from one atomic view."""
        if self._runtime_error:
            self._connected = False
            raise SourceRejected(self._runtime_error)
        if not self._connected:
            raise SourceRejected("Webull source is not connected")
        if self.connect_mode == "entitlement_metadata":
            raise SourceRejected("metadata-only entitlement probe cannot sample market observations")
        if self._adapter_source is not None:
            frame = self._adapter_source.sample(now_ns=now_ns, now_mono_ns=now_mono_ns)
            return SampleCycle(frame=frame, books=book_updates_from_frame(frame))
        if self._runtime is None:
            raise SourceRejected("Webull runtime is unavailable")
        view = self._capture_view()
        coverage = view.coverage
        if getattr(view, "dynamic_membership", False):
            self.sync_membership_from_runtime(tuple(view.membership_ids))
        if not coverage.observational:
            return SampleCycle(frame=None)
        by_id = {item.contract.instrument_id: item for item in coverage.observational}
        # Membership and probes come from the same atomic capture.
        captured_membership = tuple(getattr(view, "membership_ids", ()) or ())
        probes = set(getattr(view, "probe_ids", ()) or ())
        dynamic = bool(getattr(view, "dynamic_membership", False))
        membership = captured_membership if dynamic else (captured_membership or tuple(self.shortlist or ()))
        pinned = tuple(
            dict.fromkeys(
                item
                for item in (
                    *tuple(getattr(view, "pinned_ids", ()) or ()),
                    self.held_instrument_id,
                    getattr(self, "pending_instrument_id", None),
                )
                if item
            )
        )
        if membership or probes or dynamic:
            allowed = set(membership) | probes | set(pinned)
            extras = set(by_id) - allowed
            if extras and membership:
                raise SourceRejected(
                    f"observed contracts are outside the frozen {len(membership)}-contract shortlist"
                )
            ordered_ids = list(dict.fromkeys((*pinned, *membership)))
            ordered = [
                by_id[item]
                for item in ordered_ids
                if item in by_id and (item not in probes or item in pinned)
            ]
        else:
            ordered = [item for item in coverage.observational if item.contract.instrument_id not in probes]
        if not ordered:
            return SampleCycle(frame=None)
        held = self.held_instrument_id
        if held and held in by_id:
            ordered = [by_id[held], *(item for item in ordered if item.contract.instrument_id != held)]
        # Ingest every contract and build every book before any freeze can fail.
        ivs = {snap.contract.instrument_id: self._ingest_snapshot(snap) for snap in ordered}
        books = {
            snap.contract.instrument_id: book
            for snap in ordered
            if (book := self._book_update(snap, now_ns=now_ns)) is not None
        }
        deliverable = tuple(books[snap.contract.instrument_id] for snap in ordered if snap.contract.instrument_id in books)
        frames = [
            frame
            for snap in ordered
            if (
                frame := self._frame_from_snapshot(
                    snap,
                    view=view,
                    books=books.get(snap.contract.instrument_id),
                    iv=ivs[snap.contract.instrument_id],
                )
            )
            is not None
        ]
        if not frames:
            return SampleCycle(frame=None, books=deliverable)
        primary, candidates = frames[0], frames[1:]
        # Keep contract-specific request/IV/premium histories; do not reuse primary series.
        frame = RealFrame(
            request=primary.request,
            contract=primary.contract,
            option_book=primary.option_book,
            underlying_book=primary.underlying_book,
            observed_iv=primary.observed_iv,
            source_kind=primary.source_kind,
            synthetic=False,
            cycle_candidates=tuple(candidates),
        )
        epochs = getattr(self, "_frame_epochs", None)
        if epochs is None:
            epochs = {}
            self._frame_epochs = epochs
        epoch = canonical_capture_epoch(view, fallback_membership=tuple(membership))
        # Retain the frame objects so a reused object id cannot inherit another epoch.
        epochs[id(frame)] = (frame, epoch)
        for candidate in candidates:
            epochs[id(candidate)] = (candidate, epoch)
        if len(epochs) > 64:
            for key in list(epochs)[:-32]:
                epochs.pop(key, None)
        self.capture_epoch = epoch
        return SampleCycle(frame=frame, books=deliverable)

    def sample(self, *, now_ns: int, now_mono_ns: int) -> RealFrame | None:
        return self.sample_cycle(now_ns=now_ns, now_mono_ns=now_mono_ns).frame

    def capture_postcompute_books(
        self,
        *,
        now_ns: int,
        now_mono_ns: int,
        ready: tuple[str, ...],
        min_option_points: int = 32,
        timeout_s: float | None = None,
        pump: Callable[[], None] | None = None,
        stop_requested: Callable[[], bool] | None = None,
    ) -> dict[str, object]:
        """Atomic option/underlying books, IV, screen, and epoch. Independent of forecast freeze."""
        del now_mono_ns
        if self._runtime_error:
            self._connected = False
            raise SourceRejected(self._runtime_error, category="source")
        if not self._connected:
            raise SourceRejected("Webull source is not connected", category="source")
        if self.connect_mode == "entitlement_metadata":
            raise SourceRejected("metadata-only entitlement probe cannot sample market observations", category="source")
        if self._adapter_source is not None:
            cycle = self.sample_cycle(now_ns=now_ns, now_mono_ns=0)
            books = {item.contract.instrument_id: item for item in cycle.books}
            return {
                "books": {contract_id: books[contract_id] for contract_id in ready if contract_id in books},
                "ready_ids": ready,
                "capture_epoch": getattr(self, "capture_epoch", None),
            }
        if self._runtime is None:
            raise SourceRejected("Webull runtime is unavailable", category="source")
        view = self._capture_view(timeout_s=timeout_s, pump=pump, stop_requested=stop_requested)
        coverage = view.coverage
        if getattr(view, "dynamic_membership", False):
            self.sync_membership_from_runtime(tuple(view.membership_ids))
        by_id = {item.contract.instrument_id: item for item in coverage.observational}
        captured_membership = tuple(getattr(view, "membership_ids", ()) or ())
        dynamic = bool(getattr(view, "dynamic_membership", False))
        membership = captured_membership if dynamic else (captured_membership or tuple(self.shortlist or ()))
        books: dict[str, BookUpdate] = {}
        for contract_id in ready:
            snap = by_id.get(contract_id)
            if snap is None:
                continue
            self._ingest_snapshot(snap)
            book = self._book_update(snap, now_ns=now_ns)
            if book is not None:
                books[contract_id] = book
        health = self.membership_health(
            now_ns=now_ns,
            min_option_points=min_option_points,
            view=view,
        )
        epoch = canonical_capture_epoch(view, fallback_membership=tuple(membership))
        self.capture_epoch = epoch
        return {
            "books": books,
            "ready_ids": tuple(health.ready_ids),
            "capture_epoch": epoch,
        }

    def warmup_status(
        self,
        *,
        now_ns: int,
        min_option_points: int = 32,
        view: SampleView | None = None,
    ) -> WarmupDiagnostics:
        """Counts from an immutable atomic owner-loop SampleView only.

        Never reads ``runtime.state.candles`` off-thread. Transient empty/unavailable
        tails report ``underlying_known=False`` (WARMING/UNKNOWN), never a floored
        peak or false READY. Option points stay same-session live IV∩mid and are
        never invented. Capture failure must not claim READY from a stale last_view.
        A caller-supplied ``view`` (the capture behind a sampled frame) is graded
        as-is without a second capture.
        """
        runtime = self._runtime
        capture_failed = False
        if view is None:
            if runtime is None or (self._loop is None and getattr(runtime, "state", None) is None):
                # Offline fixtures assign last_view directly; there is no loop to capture from.
                view = self.last_view
            else:
                try:
                    view = self._capture_view()
                except SourceRejected:
                    # Do not fall back to a stale READY claim — treat as unknown/warming.
                    capture_failed = True
                    self._last_capture_ok = False
                    view = None
        if capture_failed or view is None:
            cutoff = now_ns
            bars = ()
            generation = 0
            underlying_known = False
        else:
            cutoff = view.coverage.cutoff_ns
            generation = int(view.state_generation)
            bars = tuple(
                item.candle
                for item in view.candles(REAL_UNDERLYING)
                if item.candle.end_ns <= cutoff and item.candle.end_ns - item.candle.start_ns == MINUTE
            )
            # Empty or stale atomic tails are UNKNOWN — never a proven 256-bar terminal shortfall.
            underlying_known = bool(bars)
        ends = [item.end_ns for item in bars]
        underlying = session_aware_bar_count(ends, now_ns=cutoff) if underlying_known else 0
        live = same_session_bar_count(ends, now_ns=cutoff) if underlying_known else 0
        if underlying_known and underlying == 0:
            underlying_known = False
        session_bars = bars[-live:] if live else ()
        iv_snap, mid_snap = self._series_snapshot()
        if not capture_failed and view is not None:
            self._last_series_generation = generation
        points: dict[str, int] = {}
        monitored = tuple(self.shortlist or ())
        if view is not None and getattr(view, "dynamic_membership", False):
            monitored = tuple(getattr(view, "membership_ids", ()) or ())
        for contract_id in monitored:
            iv_rows = [row for row in iv_snap.get(contract_id, ()) if row[0] <= cutoff]
            mid_rows = [row for row in mid_snap.get(contract_id, ()) if row[0] <= cutoff]
            iv_n = len(_m1_series_from_raw(iv_rows, session_bars, min_bars=1)) if session_bars else 0
            mid_n = len(_m1_series_from_raw(mid_rows, session_bars, min_bars=1)) if session_bars else 0
            points[contract_id] = min(iv_n, mid_n)
        return warmup_diagnostics(
            now_ns=now_ns,
            underlying_bars=underlying,
            option_points=points,
            shortlist=monitored,
            context_bars=self.context_bars,
            min_option_points=min_option_points,
            underlying_source=HISTORICAL_BOOTSTRAP if underlying > live else LIVE,
            underlying_known=underlying_known,
        )

    def _series_snapshot(self) -> tuple[dict[str, tuple], dict[str, tuple]]:
        """Immutable IV/mid copies under lock — never walk mutable deques off the writer."""
        with self._series_lock:
            iv_snap = {key: tuple(rows) for key, rows in self._iv.items()}
            mid_snap = {key: tuple(rows) for key, rows in self._premium.items()}
        return iv_snap, mid_snap

    def membership_health(
        self,
        *,
        now_ns: int,
        min_option_points: int = 32,
        view: SampleView | None = None,
    ):
        """Per-contract lifecycle from one atomic capture + locked series snapshot.

        Pass ``view`` (e.g. ``last_view`` right after ``sample``) to grade the exact
        capture behind a sampled frame; otherwise a fresh capture is taken.
        """
        from optionsbeta.activation.contract_lifecycle import evaluate_membership

        status = self.warmup_status(now_ns=now_ns, min_option_points=min_option_points, view=view)
        if view is None:
            # Never grade eligibility from a stale view after a failed atomic capture.
            # Offline fixtures may assign last_view without a runtime capture.
            view = self.last_view if (self._last_capture_ok or self._runtime is None) else None
        generation = self._last_series_generation if view is None else int(view.state_generation)
        cutoff = now_ns if view is None else view.coverage.cutoff_ns
        bars = ()
        if view is not None:
            bars = tuple(
                item.candle
                for item in view.candles(REAL_UNDERLYING)
                if item.candle.end_ns <= cutoff and item.candle.end_ns - item.candle.start_ns == MINUTE
            )
        live = same_session_bar_count([item.end_ns for item in bars], now_ns=cutoff)
        session_bars = bars[-live:] if live else ()
        iv_snap, mid_snap = self._series_snapshot()
        iv_points: dict[str, int] = {}
        mid_points: dict[str, int] = {}
        ineligible: set[str] = set()
        degraded: set[str] = set()
        observational = ()
        if view is not None:
            observational = tuple(getattr(view.coverage, "observational", ()) or ())
        by_obs = {snap.contract.instrument_id: snap for snap in observational}
        health_membership = tuple(self.shortlist or ())
        if view is not None and getattr(view, "dynamic_membership", False):
            health_membership = tuple(view.membership_ids)
        verdicts = {
            instrument_id: (eligible, reasons)
            for instrument_id, eligible, reasons in tuple(getattr(view, "entry_verdicts", ()) or ())
        } if view is not None else {}
        genuine = not bool(getattr(view, "synthetic", True)) if view is not None else False
        for contract_id in health_membership:
            iv_rows = [row for row in iv_snap.get(contract_id, ()) if row[0] <= cutoff]
            mid_rows = [row for row in mid_snap.get(contract_id, ()) if row[0] <= cutoff]
            iv_points[contract_id] = (
                len(_m1_series_from_raw(iv_rows, session_bars, min_bars=1)) if session_bars else 0
            )
            mid_points[contract_id] = (
                len(_m1_series_from_raw(mid_rows, session_bars, min_bars=1)) if session_bars else 0
            )
            snap = by_obs.get(contract_id)
            if snap is None:
                # No current observation: historical points cannot make this contract READY.
                degraded.add(contract_id)
                continue
            quote = snap.option.quote
            bid = getattr(quote, "bid", None)
            ask = getattr(quote, "ask", None)
            bid_size = getattr(quote, "bid_size", None)
            ask_size = getattr(quote, "ask_size", None)
            iv = self._observed_iv(snap.option)
            hard_bbo = (
                bid is None
                or ask is None
                or bid_size is None
                or ask_size is None
                or Decimal(str(bid)) <= 0
                or Decimal(str(ask)) <= 0
                or int(bid_size) <= 0
                or int(ask_size) <= 0
                or Decimal(str(bid)) >= Decimal(str(ask))
            )
            if hard_bbo:
                degraded.add(contract_id)
            elif iv is None or Decimal(str(iv)) <= 0:
                # Missing IV blocks READY via point counts; treat as degraded for eligibility.
                degraded.add(contract_id)
            terms = snap.contract.equity_terms
            if terms is None:
                ineligible.add(contract_id)
            verdict = verdicts.get(contract_id)
            if genuine or verdicts:
                # Retained monitoring is not entry permission. READY requires the
                # current full screen, including 35% spread, affordability, IV,
                # freshness/skew, terms, and headroom.
                if verdict is None or not verdict[0]:
                    ineligible.add(contract_id)
        global_fault = bool(self._runtime_error) or not self._connected
        if view is not None and not getattr(view.coverage, "clock_ok", True):
            global_fault = True
        return evaluate_membership(
            shortlist=health_membership,
            iv_points=iv_points,
            mid_points=mid_points,
            underlying_bars=status.underlying_bars,
            context_bars_required=status.context_bars_required,
            underlying_known=status.underlying_known,
            ineligible=ineligible,
            degraded=degraded,
            generation=generation,
            min_option_points=min_option_points,
            global_fault=global_fault,
        )

    def field_presence_report(self) -> dict[str, object]:
        report = self.field_presence.dump()
        adapter = None
        if self._runtime is not None:
            poller = getattr(self._runtime, "poller", None)
            adapter = getattr(poller, "broker", None) if poller is not None else None
        if adapter is None and self._adapter_source is not None:
            adapter = getattr(self._adapter_source, "adapter", None)
        presence = getattr(adapter, "field_presence", None)
        if presence is not None:
            adapter_dump = presence.dump()
            report = {
                **report,
                "provider_raw": adapter_dump.get("provider_raw", {}),
                "normalized": adapter_dump.get("normalized", {}),
                "adapter_samples": adapter_dump.get("samples", 0),
            }
        return report

    def require_authorized_session(self) -> None:
        """Re-parse the session file (including expiry) and bind it to the connected identity."""
        from optionsbeta.activation.authorization import AuthorizationRejected, require_session_authorization

        if self._authorized_mode is None or self._authorized_session_id is None:
            if self.authenticated and not self.gated and self.connect_mode != "entitlement_metadata":
                raise SourceRejected("authenticated source has no bound session authorization")
            return
        try:
            auth = require_session_authorization(self.authorization_path or None, mode=self._authorized_mode)
        except AuthorizationRejected as exc:
            if "mode does not match" in str(exc):
                raise SourceRejected("session authorization mode no longer matches the connected source") from exc
            raise SourceRejected(str(exc)) from exc
        if auth.session_id != self._authorized_session_id:
            raise SourceRejected("session authorization identity no longer matches the connected source")

    def rebind_authorization(self, *, mode: str, authorization_path: str | None = None) -> SessionAuthorization:
        """Bind a new session authorization to the live connection without reconnecting.

        The runtime thread, bootstrap context, and causal IV/premium series stay
        intact. Only ``read_only_preflight -> paper_session`` or a same-mode,
        same-session refresh are admitted; anything else fails closed.
        """
        if not self.connected():
            raise SourceRejected("rebind requires a connected source")
        current = self._authorized_mode or self.connect_mode
        if mode not in REBIND_MODES or current not in REBIND_MODES:
            raise SourceRejected("session rebind admits read_only_preflight and paper_session only")
        if (current, mode) not in REBIND_TRANSITIONS:
            raise SourceRejected("session rebind cannot downgrade from paper_session")
        path = authorization_path if authorization_path is not None else self.authorization_path
        try:
            auth = require_session_authorization(path or None, mode=mode)
        except AuthorizationRejected as exc:
            raise SourceRejected(str(exc)) from exc
        if mode == current and self._authorized_session_id is not None and auth.session_id != self._authorized_session_id:
            raise SourceRejected("same-mode rebind must keep the bound session identity")
        if (
            current == "read_only_preflight"
            and mode == "paper_session"
            and self._authorized_session_id is not None
            and auth.session_id != self._authorized_session_id
        ):
            raise SourceRejected("paper rebind must keep the same session_id as the read-only preflight")
        if path is not None and self.authorization_path and Path(path).resolve() == Path(self.authorization_path).resolve():
            if mode != current:
                raise SourceRejected("paper authorization path must be distinct from the read-only preflight path")
        if self.authenticated and not self.gated:
            from optionsbeta.activation.scope import ScopeRejected, require_rule_scope
            from optionsbeta.core.clock import SystemClock

            try:
                require_rule_scope(now_ns=SystemClock().utc_now_ns(), shortlist=self.shortlist or ())
                parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
            except (ScopeRejected, ReviewRejected) as exc:
                raise SourceRejected(str(exc)) from exc
            permissions = evaluate_permissions()
            if not genuine_execution_permitted(permissions):
                raise SourceRejected(permissions.limitation)
        self.authorization_path = str(path)
        self._authorized_mode = mode
        self._authorized_session_id = auth.session_id
        self.connect_mode = mode
        return auth

    def health_status(self) -> dict[str, object]:
        """Connection aggregates only. No credentials, tokens, or session identifiers."""
        return {
            "connected": self.connected(),
            "connect_mode": self.connect_mode,
            "authorized_mode": self._authorized_mode,
            "authenticated": self.authenticated,
            "session_authorization_bound": self._authorized_session_id is not None,
            "source_kind": self.source_kind,
            "runtime_error": self._runtime_error,
        }

    def disconnect(self) -> None:
        if self._adapter_source is not None:
            self._adapter_source.disconnect()
        if self._runtime is not None:
            self._runtime.stop()
        if self._loop is not None and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=2)
            self._thread = None
        self._loop = None
        self._connected = False
        self.authenticated = False
        self.connect_mode = None
        self._authorized_mode = None
        self._authorized_session_id = None

    def connected(self) -> bool:
        if self._runtime_error:
            self._connected = False
        if self._thread is not None and not self._thread.is_alive() and self.connect_mode not in {None, "entitlement_metadata"}:
            self._connected = False
            if self._runtime_error is None:
                self._runtime_error = "webull runtime thread exited"
        return self._connected


_ = Mapping
