"""Read-only real-source adapter. Authenticated access stays gated.

Offline tests inject a fake transport at the WebullReadOnlyAdapter interface.
Authenticated login is implemented and remains blocked until independent review,
verified processing permission, and explicit per-session authorization.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Protocol

from optionsbeta.activation.authorization import (
    AuthorizationRejected,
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
from optionsbeta.execution.fixture_pipeline import FRESH_NS, recompute_books
from optionsbeta.execution.real_pipeline import RealFrame
from optionsbeta.intelligence.forecast_types import (
    ForecastRequest,
    FrozenCandle,
    SeriesProvenance,
    trusted_real_observation_series,
)
from optionsbeta.market_data.runtime import MarketRuntime
from optionsbeta.market_data.sessions import MINUTE, instant
from optionsbeta.market_data.webull_contracts import EXPIRY, RULE_REVISION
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


class SourceRejected(RuntimeError):
    """Real-source adapter refused collection or authentication."""


class ObservationSource(Protocol):
    def sample(self, *, now_ns: int, now_mono_ns: int) -> RealFrame | None: ...

    def disconnect(self) -> None: ...

    def connected(self) -> bool: ...


def gated_aapl_contract() -> OptionContract:
    terms = EquityTerms(
        source_revision=RULE_REVISION,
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
) -> RealFrame:
    request = gated_real_request(request_id=request_id, cutoff_ns=cutoff_ns)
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


def _quote_book(
    *,
    instrument_id: str,
    quote: OptionQuote | UnderlyingQuote,
    available_ns: int,
    request_ns: int | None,
    receipt_ns: int,
    clock_domain_id: str,
) -> ResearchBook:
    if quote.bid is None or quote.ask is None or quote.bid_size is None or quote.ask_size is None:
        raise SourceRejected("current book is incomplete")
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
        observation_kind="http_request",
        observational_fresh=True,
        observational_skew_ok=True,
    )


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
    ) -> None:
        self.authorization_path = authorization_path if authorization_path is not None else authorization_path_from_env()
        self._transport = transport
        self._runtime = runtime
        self._adapter_source = adapter_source
        self.gated = gated or transport is not None or adapter_source is not None
        self.environment = environment
        self._connected = False
        self.authenticated = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self.source_kind = GATED_SOURCE if self.gated else REAL_SOURCE
        self._iv: list[tuple[int, int, Decimal]] = []
        self._premium: list[tuple[int, int, Decimal]] = []

    def connect(self, *, mode: str = "read_only_preflight") -> None:
        if self._adapter_source is not None:
            self._adapter_source.connect()
            self._connected = True
            self.authenticated = False
            return
        if self._transport is not None:
            if self._adapter_source is None:
                raise SourceRejected("injected adapter transport requires an AdapterTransportSource")
        if self._runtime is not None:
            self._start_runtime(self._runtime)
            self._connected = True
            self.authenticated = False
            return
        try:
            require_session_authorization(self.authorization_path or None, mode=mode)
        except AuthorizationRejected as exc:
            raise SourceRejected(str(exc)) from exc
        try:
            parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
        except ReviewRejected as exc:
            raise SourceRejected(str(exc)) from exc
        permissions = evaluate_permissions()
        if not genuine_execution_permitted(permissions):
            raise SourceRejected(permissions.limitation)
        self._connect_authenticated()
        self._connected = True
        self.authenticated = True

    def _connect_authenticated(self) -> None:
        import os

        from optionsbeta.broker.webull_read_only import WebullReadOnlyAdapter
        from optionsbeta.config import UniverseConfig
        from optionsbeta.core.clock import SystemClock
        from optionsbeta.market_data.probe import HOSTS, _clients
        from optionsbeta.market_data.rate_limit import Budgets

        if self.environment not in HOSTS:
            raise SourceRejected("unknown Webull environment")
        budgets = Budgets(SystemClock(), environment=self.environment)
        http, stream = _clients(self.environment, "AAPL", "US_STOCK", budgets, os.getenv)
        runtime = MarketRuntime(
            UniverseConfig(tickers=("AAPL",), directions=("CALL", "PUT"), min_dte=0, max_dte=1),
            {"AAPL": "US_STOCK"},
            budgets,
            http,
            stream,
            WebullReadOnlyAdapter(http),
            synthetic=False,
            shortlist=5,
        )
        self._runtime = runtime
        self._start_runtime(runtime)

    def _start_runtime(self, runtime: MarketRuntime) -> None:
        if self._thread is not None:
            return
        loop = asyncio.new_event_loop()
        self._loop = loop

        def _run() -> None:
            asyncio.set_event_loop(loop)
            loop.run_until_complete(runtime.run())

        self._thread = threading.Thread(target=_run, name="webull-runtime", daemon=True)
        self._thread.start()

    def sample(self, *, now_ns: int, now_mono_ns: int) -> RealFrame | None:
        if not self._connected:
            raise SourceRejected("Webull source is not connected")
        if self._adapter_source is not None:
            return self._adapter_source.sample(now_ns=now_ns, now_mono_ns=now_mono_ns)
        if self._runtime is None:
            raise SourceRejected("Webull runtime is unavailable")
        coverage = self._runtime.measure()
        if not coverage.observational:
            return None
        snapshot = coverage.observational[0]
        from optionsbeta.intelligence.freeze import freeze_real_runtime_request

        iv = snapshot.option.quote.implied_volatility if hasattr(snapshot.option.quote, "implied_volatility") else None
        bid = getattr(snapshot.option.quote, "bid", None)
        ask = getattr(snapshot.option.quote, "ask", None)
        premium = None if bid is None or ask is None else (bid + ask) / Decimal("2")
        stamp = getattr(snapshot.option.quote, "timestamp_ns", snapshot.cutoff_ns)
        available = snapshot.option.available_ns or snapshot.cutoff_ns
        if iv is not None:
            self._iv.append((int(stamp), int(available), iv if isinstance(iv, Decimal) else Decimal(str(iv))))
            self._iv = self._iv[-SERIES_MAX:]
        if premium is not None:
            self._premium.append((int(stamp), int(available), premium if isinstance(premium, Decimal) else Decimal(str(premium))))
            self._premium = self._premium[-SERIES_MAX:]
        iv_series: tuple = ()
        premium_series: tuple = ()
        if len(self._iv) >= 2:
            iv_series = trusted_real_observation_series(
                run_id="webull-aapl",
                contract_id=snapshot.contract.instrument_id,
                timestamps_ns=[item[0] for item in self._iv],
                available_ns=[item[1] for item in self._iv],
                values=[item[2] for item in self._iv],
                provenance=SeriesProvenance.REAL_WEBULL_OBSERVATION,
            )
        if len(self._premium) >= 2:
            premium_series = trusted_real_observation_series(
                run_id="webull-aapl",
                contract_id=snapshot.contract.instrument_id,
                timestamps_ns=[item[0] for item in self._premium],
                available_ns=[item[1] for item in self._premium],
                values=[item[2] for item in self._premium],
                provenance=SeriesProvenance.REAL_WEBULL_OBSERVATION,
            )
        try:
            request = freeze_real_runtime_request(
                self._runtime,
                coverage,
                run_id="webull-aapl",
                clock_domain="webull-operator",
                symbol=snapshot.contract.underlying,
                context_bars=32,
                health_epoch=1,
                contract_id=snapshot.contract.instrument_id,
                iv_series=iv_series,
                premium_series=premium_series,
            )
        except Exception:
            return None
        option = _quote_book(
            instrument_id=snapshot.contract.instrument_id,
            quote=snapshot.option.quote,  # type: ignore[arg-type]
            available_ns=snapshot.option.available_ns or snapshot.cutoff_ns,
            request_ns=snapshot.option.requested_ns,
            receipt_ns=snapshot.option.received_ns,
            clock_domain_id=request.clock_domain,
        )
        underlying = _quote_book(
            instrument_id=snapshot.contract.underlying,
            quote=snapshot.stock.quote,  # type: ignore[arg-type]
            available_ns=snapshot.stock.available_ns or snapshot.cutoff_ns,
            request_ns=snapshot.stock.requested_ns,
            receipt_ns=snapshot.stock.received_ns,
            clock_domain_id=request.clock_domain,
        )
        option, underlying = recompute_books(option, underlying, now_ns=now_ns)
        return RealFrame(
            request=request,
            contract=snapshot.contract,
            option_book=option,
            underlying_book=underlying,
            observed_iv=iv,
            source_kind=self.source_kind,
            synthetic=False,
        )

    def disconnect(self) -> None:
        if self._adapter_source is not None:
            self._adapter_source.disconnect()
        if self._runtime is not None:
            self._runtime.stop()
        self._connected = False
        self.authenticated = False

    def connected(self) -> bool:
        return self._connected


_ = Mapping
