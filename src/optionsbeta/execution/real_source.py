"""Read-only real-source adapter. Authenticated access stays gated."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Protocol

from optionsbeta.activation.authorization import (
    AuthorizationRejected,
    authorization_path_from_env,
    require_session_authorization,
)
from optionsbeta.core.schemas import (
    Candle,
    DataQuality,
    EquityTerms,
    ExerciseStyle,
    OptionContract,
    OptionRight,
    SettlementType,
)
from optionsbeta.execution.fixture_pipeline import FRESH_NS, recompute_books
from optionsbeta.execution.real_pipeline import RealFrame
from optionsbeta.intelligence.forecast_types import (
    ForecastRequest,
    FrozenCandle,
    SeriesProvenance,
    trusted_real_observation_series,
)
from optionsbeta.market_data.sessions import MINUTE, instant
from optionsbeta.market_data.webull_contracts import EXPIRY, RULE_REVISION
from optionsbeta.strategy.types import ResearchBook

GATED_SESSION = date(2026, 12, 17)
GATED_OPEN_NS = instant(GATED_SESSION, 9, 30)
GATED_DECISION_END_NS = instant(EXPIRY, 16, 0)
GATED_EXPIRY_NS = instant(EXPIRY, 23, 59)
GATED_CLOCK_DOMAIN = "gated-real-domain"
GATED_RUN_ID = "gated-real-run"
GATED_CONTRACT_ID = "AAPL261218C00100000"
GATED_SOURCE = "gated_test_double"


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
        values_iv.append(Decimal("0.25") + Decimal(index) * Decimal("0.0001"))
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
    observed_iv: str | None = "0.25",
    option_overrides: dict[str, object] | None = None,
    underlying_overrides: dict[str, object] | None = None,
) -> RealFrame:
    request = gated_real_request()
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


@dataclass
class GatedTestMarketSource:
    """Labeled adapter-contract source. Not a genuine Webull observation."""

    frames: tuple[RealFrame, ...]
    index: int = 0
    is_connected: bool = True

    def sample(self, *, now_ns: int, now_mono_ns: int) -> RealFrame | None:
        _ = (now_ns, now_mono_ns, FRESH_NS)
        if not self.is_connected:
            raise SourceRejected("market source is disconnected")
        if self.index >= len(self.frames):
            return None
        frame = self.frames[self.index]
        self.index += 1
        return frame

    def disconnect(self) -> None:
        self.is_connected = False

    def connected(self) -> bool:
        return self.is_connected


class WebullReadOnlySource:
    """Webull read-only adapter gate. Login is not started without later approval."""

    def __init__(self, *, authorization_path: str | None = None) -> None:
        self.authorization_path = authorization_path if authorization_path is not None else authorization_path_from_env()
        self._connected = False
        self.authenticated = False

    def connect(self, *, mode: str = "read_only_preflight") -> None:
        try:
            require_session_authorization(self.authorization_path or None, mode=mode)
        except AuthorizationRejected as exc:
            raise SourceRejected(str(exc)) from exc
        raise SourceRejected(
            "authenticated Webull login remains blocked until independent activation review and explicit per-session approval"
        )

    def sample(self, *, now_ns: int, now_mono_ns: int) -> RealFrame | None:
        _ = (now_ns, now_mono_ns)
        if not self.authenticated:
            raise SourceRejected("Webull source is not authenticated")
        raise SourceRejected("genuine Webull sampling is unavailable before authorized preflight")

    def disconnect(self) -> None:
        self._connected = False
        self.authenticated = False

    def connected(self) -> bool:
        return self._connected
