"""Freeze an as-of forecast request from MarketRuntime observations."""

from __future__ import annotations

from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import ForecastRequest, FrozenCandle, SeriesPoint
from optionsbeta.market_data.runtime import DualCoverage, MarketRuntime
from optionsbeta.market_data.state import CandleObservation


def freeze_candles(observations: tuple[CandleObservation, ...], *, context_bars: int) -> tuple[FrozenCandle, ...]:
    selected = observations[-context_bars:]
    return tuple(
        FrozenCandle(
            candle=item.candle,
            received_ns=item.received_ns,
            available_ns=item.available_ns,
            generation=item.generation,
        )
        for item in selected
    )


def freeze_runtime_request(
    runtime: MarketRuntime,
    coverage: DualCoverage,
    *,
    run_id: str,
    symbol: str,
    context_bars: int,
    iv_series: tuple[SeriesPoint, ...] = (),
    premium_series: tuple[SeriesPoint, ...] = (),
    contract_id: str | None = None,
    option_expiration_ns: int | None = None,
) -> ForecastRequest:
    if not coverage.clock_ok:
        raise ForecastRejected("clock fault; forecast input not frozen")
    observations = runtime.candles(symbol)
    if not observations:
        raise ForecastRejected("runtime has no current complete candles")
    snapshot = next((item for item in coverage.observational if item.contract.underlying == symbol), None)
    generation = runtime.state.generation
    stream_generation = runtime.stream.generation
    revision = runtime.poller.revision
    if snapshot is not None:
        generation = snapshot.generation
        stream_generation = snapshot.stream_generation
        revision = snapshot.revision
        if option_expiration_ns is None:
            option_expiration_ns = snapshot.contract.decision_end_ns
        if contract_id is None:
            contract_id = snapshot.contract.instrument_id
    return ForecastRequest(
        request_id=f"{run_id}:{symbol}:{coverage.cutoff_ns}",
        cutoff_ns=coverage.cutoff_ns,
        mono_ns=coverage.mono_ns,
        generation=generation,
        stream_generation=stream_generation,
        revision=revision,
        run_id=run_id,
        symbol=symbol,
        candles=freeze_candles(observations, context_bars=context_bars),
        iv_series=iv_series,
        premium_series=premium_series,
        contract_id=contract_id,
        option_expiration_ns=option_expiration_ns,
        iv_unit="annualized_decimal" if iv_series else None,
        synthetic=True,
    )
