"""Synthetic Phase 4 fixtures. Not observed market records."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from optionsbeta.core.schemas import Candle, DataQuality
from optionsbeta.intelligence.forecast_types import (
    ForecastRequest,
    FrozenCandle,
    trusted_synthetic_fixture_series,
)
from optionsbeta.market_data.sessions import MINUTE, instant


SESSION_DAY = date(2026, 12, 14)
OPEN = instant(SESSION_DAY, 9, 30)
RUN_ID = "synth-run"


def synthetic_candles(
    *,
    count: int = 32,
    start_ns: int = OPEN,
    with_amount: bool = True,
    close_start: Decimal = Decimal("100"),
    generation: int = 1,
) -> tuple[FrozenCandle, ...]:
    rows: list[FrozenCandle] = []
    for index in range(count):
        start = start_ns + index * MINUTE
        close = close_start + Decimal(index) * Decimal("0.10")
        candle = Candle(
            instrument_id="SIM",
            start_ns=start,
            end_ns=start + MINUTE,
            open=close - Decimal("0.05"),
            high=close + Decimal("0.20"),
            low=close - Decimal("0.20"),
            close=close,
            volume=Decimal("50") + Decimal(index),
            amount=(Decimal("5000") + Decimal(index)) if with_amount else None,
            is_complete=True,
            data_quality=DataQuality.SYNTHETIC,
        )
        available = candle.end_ns
        rows.append(
            FrozenCandle(
                candle=candle,
                received_ns=available,
                available_ns=available,
                generation=generation,
            )
        )
    return tuple(rows)


def synthetic_series(
    *,
    instrument_id: str,
    contract_id: str,
    count: int,
    start_ns: int,
    start_value: Decimal,
    step: Decimal,
    run_id: str = RUN_ID,
):
    timestamps = []
    available = []
    values = []
    for index in range(count):
        stamp = start_ns + (index + 1) * MINUTE
        timestamps.append(stamp)
        available.append(stamp)
        values.append(start_value + step * Decimal(index))
    return trusted_synthetic_fixture_series(
        run_id=run_id,
        contract_id=contract_id,
        timestamps_ns=timestamps,
        available_ns=available,
        values=values,
    )


def synthetic_request(
    *,
    count: int = 32,
    with_options: bool = True,
    with_amount: bool = True,
    cutoff_ns: int | None = None,
    health_epoch: int = 1,
    generation: int = 1,
) -> ForecastRequest:
    candles = synthetic_candles(count=count, with_amount=with_amount, generation=generation)
    last_end = candles[-1].candle.end_ns
    cutoff = cutoff_ns if cutoff_ns is not None else last_end + 15_000_000_000
    iv = premium = ()
    contract_id = None
    expiration = None
    if with_options:
        contract_id = "SIM-OPT"
        expiration = instant(SESSION_DAY, 16, 0)
        iv = synthetic_series(
            instrument_id=contract_id,
            contract_id=contract_id,
            count=count,
            start_ns=OPEN,
            start_value=Decimal("0.25"),
            step=Decimal("0.001"),
        )
        premium = synthetic_series(
            instrument_id=contract_id,
            contract_id=contract_id,
            count=count,
            start_ns=OPEN,
            start_value=Decimal("1.20"),
            step=Decimal("0.01"),
        )
    return ForecastRequest(
        request_id="synthetic-forecast-1",
        cutoff_ns=cutoff,
        mono_ns=0,
        generation=generation,
        stream_generation=1,
        revision=1,
        run_id=RUN_ID,
        clock_domain="synth-domain",
        health_epoch=health_epoch,
        symbol="SIM",
        candles=candles,
        iv_series=iv,
        premium_series=premium,
        contract_id=contract_id,
        option_expiration_ns=expiration,
        iv_unit="annualized_decimal" if iv else None,
        synthetic=True,
    )
