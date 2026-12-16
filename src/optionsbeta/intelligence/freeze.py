"""Freeze an as-of forecast request from MarketRuntime observations."""

from __future__ import annotations

from optionsbeta.core.schemas import Candle, DataQuality
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import ForecastRequest, FrozenCandle, SeriesPoint
from optionsbeta.market_data.runtime import DualCoverage, MarketRuntime
from optionsbeta.market_data.state import CandleObservation
from optionsbeta.storage.decision_replay import ReconstructedDecisionView
from optionsbeta.storage.records import StoredCandle, StoredOptionQuote
from optionsbeta.storage.rights import Provenance


def freeze_candles(
    observations: tuple[CandleObservation, ...],
    *,
    context_bars: int,
    generation: int,
    stock_generation: int,
    cutoff_ns: int,
) -> tuple[FrozenCandle, ...]:
    selected = observations[-context_bars:]
    frozen = []
    for item in selected:
        if item.candle.data_quality is not DataQuality.SYNTHETIC:
            raise ForecastRejected("non-synthetic candle quality denied")
        if item.generation != stock_generation:
            raise ForecastRejected("stale candle generation denied")
        if item.available_ns > cutoff_ns or item.received_ns > cutoff_ns:
            raise ForecastRejected("candle availability leaks past the cutoff")
        frozen.append(
            FrozenCandle(
                candle=item.candle,
                received_ns=item.received_ns,
                available_ns=item.available_ns,
                generation=generation,
            )
        )
    return tuple(frozen)


def freeze_runtime_request(
    runtime: MarketRuntime,
    coverage: DualCoverage,
    *,
    run_id: str,
    clock_domain: str,
    symbol: str,
    context_bars: int,
    iv_series: tuple[SeriesPoint, ...] = (),
    premium_series: tuple[SeriesPoint, ...] = (),
    contract_id: str | None = None,
    option_expiration_ns: int | None = None,
) -> ForecastRequest:
    if not runtime.state.synthetic:
        raise ForecastRejected("non-synthetic runtime denied")
    if not coverage.clock_ok:
        raise ForecastRejected("clock fault; forecast input not frozen")
    observations = runtime.candles(symbol)
    if not observations:
        raise ForecastRejected("runtime has no current complete candles")
    snapshot = _exact_snapshot(coverage, symbol=symbol, contract_id=contract_id)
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
        elif contract_id != snapshot.contract.instrument_id:
            raise ForecastRejected("frozen contract identity mismatch")
    elif iv_series or premium_series:
        raise ForecastRejected("option series require an exact selected contract snapshot")
    return ForecastRequest(
        request_id=f"{run_id}:{symbol}:{coverage.cutoff_ns}",
        cutoff_ns=coverage.cutoff_ns,
        mono_ns=coverage.mono_ns,
        generation=generation,
        stream_generation=stream_generation,
        revision=revision,
        run_id=run_id,
        clock_domain=clock_domain,
        symbol=symbol,
        candles=freeze_candles(
            observations,
            context_bars=context_bars,
            generation=generation,
            stock_generation=runtime.state.stock_generation,
            cutoff_ns=coverage.cutoff_ns,
        ),
        iv_series=iv_series,
        premium_series=premium_series,
        contract_id=contract_id,
        option_expiration_ns=option_expiration_ns,
        iv_unit="annualized_decimal" if iv_series else None,
        synthetic=True,
    )


def freeze_stored_candles(
    rows: tuple[StoredCandle, ...],
    *,
    context_bars: int,
    generation: int,
    cutoff_ns: int,
    symbol: str,
) -> tuple[FrozenCandle, ...]:
    eligible = [
        item
        for item in rows
        if item.instrument_id == symbol
        and item.available_ns <= cutoff_ns
        and item.receipt_ns <= cutoff_ns
        and item.end_ns <= cutoff_ns
    ]
    selected = tuple(eligible[-context_bars:])
    if not selected:
        raise ForecastRejected("reconstructed store has no current complete candles")
    frozen = []
    for item in selected:
        if item.provenance is not Provenance.TRUSTED_SYNTHETIC:
            raise ForecastRejected("non-synthetic stored candle denied")
        candle = Candle(
            instrument_id=item.instrument_id,
            start_ns=item.start_ns,
            end_ns=item.end_ns,
            open=item.open,
            high=item.high,
            low=item.low,
            close=item.close,
            volume=item.volume,
            amount=None,
            is_complete=True,
            data_quality=DataQuality.SYNTHETIC,
        )
        frozen.append(
            FrozenCandle(
                candle=candle,
                received_ns=item.receipt_ns,
                available_ns=item.available_ns,
                generation=generation,
            )
        )
    return tuple(frozen)


def freeze_reconstructed_request(
    view: ReconstructedDecisionView,
    candles: tuple[StoredCandle, ...],
    *,
    symbol: str,
    context_bars: int,
    contract_id: str | None = None,
    option_expiration_ns: int | None = None,
    option_quotes: tuple[StoredOptionQuote, ...] = (),
    iv_series: tuple[SeriesPoint, ...] = (),
    premium_series: tuple[SeriesPoint, ...] = (),
) -> ForecastRequest:
    if not view.evaluation_valid or not view.clock_ok:
        raise ForecastRejected("reconstructed frame is not a valid as-of input")
    if view.state_generation is None or view.stream_generation is None:
        raise ForecastRejected("reconstructed frame is missing generation context")
    revision = _reconstructed_revision(view, contract_id=contract_id, symbol=symbol)
    if contract_id is not None:
        matches = [
            item
            for item in view.admitted
            if item.get("option_symbol") == contract_id and item.get("underlying_symbol") == symbol
        ]
        if len(matches) != 1:
            raise ForecastRejected("exact reconstructed contract snapshot unavailable")
        if option_expiration_ns is None:
            option_expiration_ns = _reconstructed_expiration(
                option_quotes,
                contract_id=contract_id,
                cutoff_ns=view.cutoff_ns,
            )
    elif iv_series or premium_series:
        raise ForecastRejected("option series require an exact selected contract snapshot")
    return ForecastRequest(
        request_id=f"{view.run_id}:{symbol}:{view.cutoff_ns}",
        cutoff_ns=view.cutoff_ns,
        mono_ns=view.mono_ns,
        generation=view.state_generation,
        stream_generation=view.stream_generation,
        revision=revision,
        run_id=view.run_id,
        clock_domain=view.clock_domain_id,
        symbol=symbol,
        candles=freeze_stored_candles(
            candles,
            context_bars=context_bars,
            generation=view.state_generation,
            cutoff_ns=view.cutoff_ns,
            symbol=symbol,
        ),
        iv_series=iv_series,
        premium_series=premium_series,
        contract_id=contract_id,
        option_expiration_ns=option_expiration_ns,
        iv_unit="annualized_decimal" if iv_series else None,
        synthetic=True,
    )


def _reconstructed_revision(
    view: ReconstructedDecisionView,
    *,
    contract_id: str | None,
    symbol: str,
) -> int:
    revisions = []
    for item in view.admitted:
        if item.get("underlying_symbol") != symbol:
            continue
        if contract_id is not None and item.get("option_symbol") != contract_id:
            continue
        revision = item.get("polling_revision")
        if revision is None:
            raise ForecastRejected("reconstructed revision unavailable")
        revisions.append(int(revision))
    if not revisions:
        raise ForecastRejected("reconstructed revision unavailable")
    if len(set(revisions)) != 1:
        raise ForecastRejected("reconstructed revision is not unique")
    return revisions[0]


def _reconstructed_expiration(
    option_quotes: tuple[StoredOptionQuote, ...],
    *,
    contract_id: str,
    cutoff_ns: int,
) -> int:
    matches = [
        item
        for item in option_quotes
        if item.instrument_id == contract_id and item.available_ns <= cutoff_ns
    ]
    if not matches:
        raise ForecastRejected("reconstructed contract expiration unavailable")
    return matches[-1].expiration_ns


def _exact_snapshot(coverage: DualCoverage, *, symbol: str, contract_id: str | None):
    matches = [item for item in coverage.observational if item.contract.underlying == symbol]
    if contract_id is not None:
        exact = [item for item in matches if item.contract.instrument_id == contract_id]
        if len(exact) != 1:
            raise ForecastRejected("exact contract snapshot unavailable")
        return exact[0]
    if len(matches) > 1:
        raise ForecastRejected("multiple observational contracts; exact contract_id required")
    if len(matches) == 1:
        return matches[0]
    return None
