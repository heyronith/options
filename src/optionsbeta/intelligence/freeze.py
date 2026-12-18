"""Freeze an as-of forecast request from MarketRuntime observations."""

from __future__ import annotations

from optionsbeta.core.schemas import Candle, DataQuality
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import (
    ForecastRequest,
    FrozenCandle,
    SeriesPoint,
    require_real_observation_request,
    require_trusted_fixture_request,
)
from optionsbeta.market_data.runtime import DualCoverage, MarketRuntime, SampleView
from optionsbeta.market_data.state import CandleObservation
from optionsbeta.storage.decision_replay import ReconstructedDecisionView, candle_row_content_digest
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
    health_epoch: int,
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
        authoritative = snapshot.contract.decision_end_ns
        if option_expiration_ns is None:
            option_expiration_ns = authoritative
        elif option_expiration_ns != authoritative:
            raise ForecastRejected("option expiration cannot override authoritative contract terms")
        if coverage.cutoff_ns >= option_expiration_ns:
            raise ForecastRejected("contract expired at or before the decision cutoff")
        if contract_id is None:
            contract_id = snapshot.contract.instrument_id
        elif contract_id != snapshot.contract.instrument_id:
            raise ForecastRejected("frozen contract identity mismatch")
    elif iv_series or premium_series:
        raise ForecastRejected("option series require an exact selected contract snapshot")
    request = ForecastRequest(
        request_id=f"{run_id}:{contract_id or symbol}:{coverage.cutoff_ns}",
        cutoff_ns=coverage.cutoff_ns,
        mono_ns=coverage.mono_ns,
        generation=generation,
        stream_generation=stream_generation,
        revision=revision,
        run_id=run_id,
        clock_domain=clock_domain,
        health_epoch=health_epoch,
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
    try:
        return require_trusted_fixture_request(request)
    except ValueError as exc:
        raise ForecastRejected(str(exc)) from exc


def freeze_real_candles(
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
        if item.candle.data_quality is not DataQuality.COMPLETE_FIELDS:
            raise ForecastRejected("incomplete or non-observed candle quality denied")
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


def freeze_real_runtime_request(
    runtime: MarketRuntime | SampleView,
    coverage: DualCoverage,
    *,
    run_id: str,
    clock_domain: str,
    symbol: str,
    context_bars: int,
    health_epoch: int,
    iv_series: tuple[SeriesPoint, ...] = (),
    premium_series: tuple[SeriesPoint, ...] = (),
    contract_id: str | None = None,
    option_expiration_ns: int | None = None,
) -> ForecastRequest:
    view = isinstance(runtime, SampleView)
    if view and runtime.coverage is not coverage:
        raise ForecastRejected("coverage is not from the same atomic sample view")
    if runtime.synthetic if view else runtime.state.synthetic:
        raise ForecastRejected("synthetic runtime denied on the real observation path")
    if view:
        generation = runtime.state_generation
        stream_generation = runtime.stream_generation
        revision = runtime.revision
        stock_generation = runtime.stock_generation
    else:
        generation = runtime.state.generation
        stream_generation = runtime.stream.generation
        revision = runtime.poller.revision
        stock_generation = runtime.state.stock_generation
    if not coverage.clock_ok:
        raise ForecastRejected("clock fault; forecast input not frozen")
    observations = runtime.candles(symbol)
    if not observations:
        raise ForecastRejected("runtime has no current complete candles")
    if contract_id is None and any(
        item.contract.underlying == symbol for item in coverage.observational
    ):
        raise ForecastRejected("real observation freeze requires an explicit contract_id")
    snapshot = _exact_snapshot(coverage, symbol=symbol, contract_id=contract_id)
    if snapshot is not None:
        generation = snapshot.generation
        stream_generation = snapshot.stream_generation
        revision = snapshot.revision
        authoritative = snapshot.contract.decision_end_ns
        if option_expiration_ns is None:
            option_expiration_ns = authoritative
        elif option_expiration_ns != authoritative:
            raise ForecastRejected("option expiration cannot override authoritative contract terms")
        if coverage.cutoff_ns >= option_expiration_ns:
            raise ForecastRejected("contract expired at or before the decision cutoff")
        if contract_id != snapshot.contract.instrument_id:
            raise ForecastRejected("frozen contract identity mismatch")
    elif iv_series or premium_series:
        raise ForecastRejected("option series require an exact selected contract snapshot")
    request = ForecastRequest(
        request_id=f"{run_id}:{contract_id or symbol}:{coverage.cutoff_ns}",
        cutoff_ns=coverage.cutoff_ns,
        mono_ns=coverage.mono_ns,
        generation=generation,
        stream_generation=stream_generation,
        revision=revision,
        run_id=run_id,
        clock_domain=clock_domain,
        health_epoch=health_epoch,
        symbol=symbol,
        candles=freeze_real_candles(
            observations,
            context_bars=context_bars,
            generation=generation,
            stock_generation=stock_generation,
            cutoff_ns=coverage.cutoff_ns,
        ),
        iv_series=iv_series,
        premium_series=premium_series,
        contract_id=contract_id,
        option_expiration_ns=option_expiration_ns,
        iv_unit="annualized_decimal" if iv_series else None,
        synthetic=False,
    )
    try:
        return require_real_observation_request(request)
    except ValueError as exc:
        raise ForecastRejected(str(exc)) from exc


def freeze_stored_candles(
    view: ReconstructedDecisionView,
    rows: tuple[StoredCandle, ...],
    *,
    context_bars: int,
    generation: int,
    cutoff_ns: int,
    symbol: str,
) -> tuple[FrozenCandle, ...]:
    for item in rows:
        if item.instrument_id != symbol:
            continue
        if item.run_id != view.run_id or item.clock_domain_id != view.clock_domain_id:
            raise ForecastRejected("mixed reconstructed candle run or clock domain")
    refs = [
        item
        for item in view.candle_refs
        if item.get("instrument_id") == symbol
    ]
    if not refs:
        raise ForecastRejected("reconstructed frame is missing verified candle refs")
    index: dict[tuple[str, int], list[StoredCandle]] = {}
    for item in rows:
        if item.instrument_id != symbol:
            continue
        if item.run_id != view.run_id or item.clock_domain_id != view.clock_domain_id:
            continue
        index.setdefault((item.instrument_id, int(item.sequence)), []).append(item)
    selected_rows: list[StoredCandle] = []
    seen_sequences: set[int] = set()
    for ref in refs:
        sequence = ref.get("sequence")
        if sequence is None:
            raise ForecastRejected("reconstructed candle ref missing sequence")
        sequence = int(sequence)
        if sequence in seen_sequences:
            raise ForecastRejected("duplicate reconstructed candle sequence")
        seen_sequences.add(sequence)
        matches = index.get((symbol, sequence), [])
        if len(matches) != 1:
            raise ForecastRejected("reconstructed candle ref is missing or ambiguous")
        row = matches[0]
        if int(row.revision) != int(ref["revision"]):
            raise ForecastRejected("reconstructed candle revision mismatch")
        if int(row.start_ns) != int(ref["start_ns"]) or int(row.end_ns) != int(ref["end_ns"]):
            raise ForecastRejected("reconstructed candle interval mismatch")
        digest = candle_row_content_digest(row)
        if digest != str(ref.get("content_digest")):
            raise ForecastRejected("reconstructed candle digest mismatch")
        if int(row.receipt_ns) != int(ref["receipt_ns"]) or int(row.available_ns) != int(ref["available_ns"]):
            raise ForecastRejected("reconstructed candle availability mismatch")
        if str(ref.get("clock_domain_id", view.clock_domain_id)) != view.clock_domain_id:
            raise ForecastRejected("reconstructed candle clock domain mismatch")
        if row.available_ns > cutoff_ns or row.receipt_ns > cutoff_ns or row.end_ns > cutoff_ns:
            raise ForecastRejected("reconstructed candle leaks past the cutoff")
        if row.provenance is not Provenance.TRUSTED_SYNTHETIC:
            raise ForecastRejected("non-synthetic stored candle denied")
        selected_rows.append(row)
    selected_rows.sort(key=lambda item: item.start_ns)
    selected = tuple(selected_rows[-context_bars:])
    if not selected:
        raise ForecastRejected("reconstructed store has no current complete candles")
    frozen = []
    for item in selected:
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
    health_epoch: int,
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
        admitted = matches[0]
        admitted_revision = admitted.get("polling_revision")
        if admitted_revision is None or int(admitted_revision) != revision:
            raise ForecastRejected("reconstructed contract revision mismatch")
        authoritative = _reconstructed_decision_end(
            option_quotes,
            view=view,
            contract_id=contract_id,
            cutoff_ns=view.cutoff_ns,
            admitted=admitted,
        )
        if option_expiration_ns is None:
            option_expiration_ns = authoritative
        elif option_expiration_ns != authoritative:
            raise ForecastRejected("option expiration cannot override authoritative contract terms")
        if view.cutoff_ns >= option_expiration_ns:
            raise ForecastRejected("contract expired at or before the decision cutoff")
    elif iv_series or premium_series:
        raise ForecastRejected("option series require an exact selected contract snapshot")
    request = ForecastRequest(
        request_id=f"{view.run_id}:{contract_id or symbol}:{view.cutoff_ns}",
        cutoff_ns=view.cutoff_ns,
        mono_ns=view.mono_ns,
        generation=view.state_generation,
        stream_generation=view.stream_generation,
        revision=revision,
        run_id=view.run_id,
        clock_domain=view.clock_domain_id,
        health_epoch=health_epoch,
        symbol=symbol,
        candles=freeze_stored_candles(
            view,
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
    try:
        return require_trusted_fixture_request(request)
    except ValueError as exc:
        raise ForecastRejected(str(exc)) from exc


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


def _reconstructed_decision_end(
    option_quotes: tuple[StoredOptionQuote, ...],
    *,
    view: ReconstructedDecisionView,
    contract_id: str,
    cutoff_ns: int,
    admitted: dict,
) -> int:
    matches = [
        item
        for item in option_quotes
        if item.instrument_id == contract_id
        and item.available_ns <= cutoff_ns
        and item.run_id == view.run_id
        and item.clock_domain_id == view.clock_domain_id
    ]
    if not matches:
        raise ForecastRejected("reconstructed contract terms unavailable")
    option = admitted.get("option")
    selected = matches
    if isinstance(option, dict) and option.get("available_ns") is not None:
        exact = [
            item
            for item in matches
            if item.available_ns == int(option["available_ns"])
            and item.receipt_ns == int(option["receipt_ns"])
            and item.source_ns == int(option["source_ns"])
        ]
        if len(exact) != 1:
            raise ForecastRejected("reconstructed contract quote ref is missing or ambiguous")
        selected = exact
    if any(item.provenance is not Provenance.TRUSTED_SYNTHETIC for item in selected):
        raise ForecastRejected("non-synthetic stored option quote denied")
    expirations = {item.expiration_ns for item in selected}
    terms = {(item.terms_effective_ns, item.exercise_style, item.settlement_type) for item in selected}
    if len(expirations) != 1 or len(terms) != 1:
        raise ForecastRejected("reconstructed contract terms are mixed")
    quote = selected[0]
    if quote.terms_effective_ns is not None:
        raise ForecastRejected("reconstructed equity terms missing last_regular_ns")
    return quote.expiration_ns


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
