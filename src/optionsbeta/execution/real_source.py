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


REAL_CLOCK_DOMAIN = "real-operator"
REAL_RUN_ID = "webull-aapl"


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
    ) -> None:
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
        self._iv: dict[str, list[tuple[int, int, Decimal]]] = {}
        self._premium: dict[str, list[tuple[int, int, Decimal]]] = {}
        self._last_quote_stamp: dict[str, int] = {}
        self._authorized_mode: str | None = None
        self._authorized_session_id: str | None = None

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
        self._connect_authenticated(require_frozen_shortlist=require_frozen)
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

    def _connect_authenticated(self, *, require_frozen_shortlist: bool) -> None:
        import os

        from optionsbeta.activation.scope import SHORTLIST_SIZE, load_frozen_shortlist, require_dated_scope
        from optionsbeta.broker.webull_read_only import WebullReadOnlyAdapter
        from optionsbeta.config import UniverseConfig
        from optionsbeta.core.clock import SystemClock
        from optionsbeta.market_data.probe import HOSTS, _clients
        from optionsbeta.market_data.rate_limit import Budgets

        if self.environment not in HOSTS:
            raise SourceRejected("unknown Webull environment")
        shortlist = self.shortlist or load_frozen_shortlist(os.environ.get("OPTIONSBETA_SHORTLIST_PATH"))
        if require_frozen_shortlist:
            require_dated_scope(now_ns=SystemClock().utc_now_ns(), shortlist=shortlist)
            if len(shortlist) != SHORTLIST_SIZE:
                raise SourceRejected("preflight/paper require a frozen five-contract shortlist")
        else:
            # Discovery-only: dated scope must still be valid; shortlist may be empty until freeze.
            require_dated_scope(now_ns=SystemClock().utc_now_ns(), shortlist=())
        self.shortlist = shortlist
        budgets = Budgets(SystemClock(), environment=self.environment)
        http, stream = _clients(self.environment, "AAPL", "US_STOCK", budgets, os.getenv)
        self._http_client = http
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

    def _append_series(
        self,
        store: dict[str, list[tuple[int, int, Decimal]]],
        *,
        contract_id: str,
        stamp: int,
        available: int,
        value: Decimal,
    ) -> None:
        rows = store.setdefault(contract_id, [])
        if rows and stamp < rows[-1][0]:
            raise SourceRejected(f"out-of-order quote-change history for {contract_id}")
        if rows and stamp == rows[-1][0] and value == rows[-1][2]:
            # Identical quote-change reobservation: preserve series, refresh availability only.
            rows[-1] = (stamp, available, value)
        elif not rows or stamp > rows[-1][0] or value != rows[-1][2]:
            rows.append((stamp, available, value))
        store[contract_id] = rows[-SERIES_MAX:]

    def _series_for(self, store: dict[str, list[tuple[int, int, Decimal]]], contract_id: str):
        rows = store.get(contract_id) or []
        if len(rows) < 2:
            return ()
        provenance = (
            SeriesProvenance.GATED_TEST_DOUBLE
            if self.source_kind == GATED_SOURCE
            else SeriesProvenance.REAL_WEBULL_OBSERVATION
        )
        return trusted_real_observation_series(
            run_id=REAL_RUN_ID,
            contract_id=contract_id,
            timestamps_ns=[item[0] for item in rows],
            available_ns=[item[1] for item in rows],
            values=[item[2] for item in rows],
            provenance=provenance,
        )

    def _frame_from_snapshot(self, snapshot, *, now_ns: int, now_mono_ns: int, coverage) -> RealFrame | None:
        from optionsbeta.intelligence.freeze import freeze_real_runtime_request

        contract_id = snapshot.contract.instrument_id
        if self.shortlist and contract_id not in self.shortlist:
            return None
        iv = snapshot.option.quote.implied_volatility if hasattr(snapshot.option.quote, "implied_volatility") else None
        bid = getattr(snapshot.option.quote, "bid", None)
        ask = getattr(snapshot.option.quote, "ask", None)
        premium = None if bid is None or ask is None else (bid + ask) / Decimal("2")
        stamp = int(getattr(snapshot.option.quote, "timestamp_ns", snapshot.cutoff_ns))
        available = int(snapshot.option.available_ns or snapshot.cutoff_ns)
        request_ns = snapshot.option.requested_ns
        receipt_ns = snapshot.option.received_ns
        if iv is not None:
            self._append_series(
                self._iv,
                contract_id=contract_id,
                stamp=stamp,
                available=available,
                value=iv if isinstance(iv, Decimal) else Decimal(str(iv)),
            )
        if premium is not None:
            self._append_series(
                self._premium,
                contract_id=contract_id,
                stamp=stamp,
                available=available,
                value=premium if isinstance(premium, Decimal) else Decimal(str(premium)),
            )
        self._last_quote_stamp[contract_id] = stamp
        try:
            request = freeze_real_runtime_request(
                self._runtime,
                coverage,
                run_id=REAL_RUN_ID,
                clock_domain=self.clock_domain_id,
                symbol=snapshot.contract.underlying,
                context_bars=self.context_bars,
                health_epoch=1,
                contract_id=contract_id,
                iv_series=self._series_for(self._iv, contract_id),
                premium_series=self._series_for(self._premium, contract_id),
            )
        except Exception:
            return None
        option = _quote_book(
            instrument_id=contract_id,
            quote=snapshot.option.quote,  # type: ignore[arg-type]
            available_ns=available,
            request_ns=request_ns,
            receipt_ns=receipt_ns,
            clock_domain_id=self.clock_domain_id,
        )
        underlying = _quote_book(
            instrument_id=snapshot.contract.underlying,
            quote=snapshot.stock.quote,  # type: ignore[arg-type]
            available_ns=snapshot.stock.available_ns or snapshot.cutoff_ns,
            request_ns=snapshot.stock.requested_ns,
            receipt_ns=snapshot.stock.received_ns,
            clock_domain_id=self.clock_domain_id,
        )
        option, underlying = recompute_books(option, underlying, now_ns=now_ns)
        return RealFrame(
            request=request.model_copy(update={"mono_ns": now_mono_ns, "clock_domain": self.clock_domain_id}),
            contract=snapshot.contract,
            option_book=option,
            underlying_book=underlying,
            observed_iv=None if iv is None else (iv if isinstance(iv, Decimal) else Decimal(str(iv))),
            source_kind=self.source_kind,
            synthetic=False,
        )

    def sample(self, *, now_ns: int, now_mono_ns: int) -> RealFrame | None:
        if self._runtime_error:
            self._connected = False
            raise SourceRejected(self._runtime_error)
        if not self._connected:
            raise SourceRejected("Webull source is not connected")
        if self.connect_mode == "entitlement_metadata":
            raise SourceRejected("metadata-only entitlement probe cannot sample market observations")
        if self._adapter_source is not None:
            return self._adapter_source.sample(now_ns=now_ns, now_mono_ns=now_mono_ns)
        if self._runtime is None:
            raise SourceRejected("Webull runtime is unavailable")
        if self.held_instrument_id:
            self._runtime.monitor(self.held_instrument_id)
        coverage = self._runtime.measure()
        if not coverage.observational:
            return None
        by_id = {item.contract.instrument_id: item for item in coverage.observational}
        if self.shortlist:
            extras = set(by_id) - set(self.shortlist)
            if extras:
                raise SourceRejected("observed contracts are outside the frozen five-contract shortlist")
            ordered = [by_id[item] for item in self.shortlist if item in by_id]
        else:
            ordered = list(coverage.observational)
        if not ordered:
            return None
        if self.held_instrument_id and self.held_instrument_id in by_id:
            primary_snap = by_id[self.held_instrument_id]
            others = [item for item in ordered if item.contract.instrument_id != self.held_instrument_id]
        else:
            primary_snap = ordered[0]
            others = ordered[1:]
        primary = self._frame_from_snapshot(primary_snap, now_ns=now_ns, now_mono_ns=now_mono_ns, coverage=coverage)
        if primary is None:
            return None
        candidates: list[RealFrame] = []
        for snap in others:
            frame = self._frame_from_snapshot(snap, now_ns=now_ns, now_mono_ns=now_mono_ns, coverage=coverage)
            if frame is not None:
                # Keep contract-specific request/IV/premium histories; do not reuse primary series.
                candidates.append(frame)
        return RealFrame(
            request=primary.request,
            contract=primary.contract,
            option_book=primary.option_book,
            underlying_book=primary.underlying_book,
            observed_iv=primary.observed_iv,
            source_kind=primary.source_kind,
            synthetic=False,
            cycle_candidates=tuple(candidates),
        )

    def require_authorized_session(self) -> None:
        if self._authorized_mode is None or self._authorized_session_id is None:
            return
        from optionsbeta.activation.authorization import parse_session_authorization

        auth = parse_session_authorization(self.authorization_path or None)
        if auth.mode != self._authorized_mode:
            raise SourceRejected("session authorization mode no longer matches the connected source")
        if auth.session_id != self._authorized_session_id:
            raise SourceRejected("session authorization identity no longer matches the connected source")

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
