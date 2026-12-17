"""Cumulative fixture research cycle: capture, score, fill, replay, journal."""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.core.schemas import OptionContract
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_types import Forecast, ForecastRequest
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.pricing.types import PricingBatch
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.capture import ProductionCapture
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.replay_loader import load_committed
from optionsbeta.storage.records import StoredDecisionFrame, StoredOptionQuote, StoredUnderlyingQuote
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.entry import entry_intent
from optionsbeta.strategy.exit import exit_intent
from optionsbeta.strategy.fills import LiquidityLedger, simulate_limit_fill
from optionsbeta.strategy.journal import ResearchOutcomeJournal
from optionsbeta.strategy.ownership import require_writer_ownership
from optionsbeta.strategy.replay import ReplayArrival, ReplayFrame, ReplayInvalid, exact_replay
from optionsbeta.strategy.score import score_bound_research
from optionsbeta.strategy.types import FillResult, FillStatus, ResearchBook, ResearchContract, ResearchDecision, UnresolvedExit


@dataclass(frozen=True, slots=True)
class ResearchCycleResult:
    decision: ResearchDecision
    fill: FillResult | None
    replayed: bool
    replay_ask: Decimal | None
    exit_fill: FillResult | None = None
    net_cost: Decimal | None = None
    replay_decision: ResearchDecision | None = None
    replay_fill: FillResult | None = None
    replay_exit_fill: FillResult | None = None
    replay_net_cost: Decimal | None = None
    unresolved: bool = False


def _research_contract(contract: OptionContract, *, cutoff_ns: int) -> ResearchContract:
    terms = contract.equity_terms
    decision_end = terms.last_regular_ns if terms is not None else cutoff_ns + 1
    return ResearchContract(
        instrument_id=contract.instrument_id,
        underlying=contract.underlying,
        right=contract.right.value if hasattr(contract.right, "value") else str(contract.right),
        multiplier=int(contract.contract_multiplier or 0),
        decision_end_ns=decision_end,
        session_decision_end_ns=decision_end,
        dated_aapl_monthly=contract.underlying == "AAPL",
        terms_valid=terms is not None,
    )


def _quote_from_book(
    producer: TrustedSyntheticProducer,
    book: ResearchBook,
    *,
    sequence: int,
    contract: OptionContract,
    run_id: str,
    observed_iv: Decimal | None,
) -> StoredOptionQuote:
    return producer.option(
        sequence=sequence,
        available_ns=book.available_ns,
        run_id=run_id,
        clock_domain_id=book.clock_domain_id,
        symbol=contract.instrument_id,
        underlying=contract.underlying,
        bid=format(book.bid, "f"),
        ask=format(book.ask, "f"),
        bid_size=int(book.bid_size),
        ask_size=int(book.ask_size),
        source_ns=book.source_ns,
        request_ns=book.request_ns,
        receipt_ns=book.receipt_ns,
        cutoff_ns=book.available_ns,
        right=contract.right.value if hasattr(contract.right, "value") else str(contract.right),
        strike=format(contract.strike, "f"),
        expiration_ns=contract.expiration_timestamp_ns,
        implied_volatility=None if observed_iv is None else format(observed_iv, "f"),
    )


def _underlying_from_book(
    producer: TrustedSyntheticProducer,
    book: ResearchBook,
    *,
    sequence: int,
    symbol: str,
    run_id: str,
) -> StoredUnderlyingQuote:
    return producer.underlying(
        sequence=sequence,
        available_ns=book.available_ns,
        run_id=run_id,
        clock_domain_id=book.clock_domain_id,
        symbol=symbol,
        bid=format(book.bid, "f"),
        ask=format(book.ask, "f"),
        bid_size=int(book.bid_size),
        ask_size=int(book.ask_size),
        source_ns=book.source_ns,
        request_ns=book.request_ns,
        receipt_ns=book.receipt_ns,
        cutoff_ns=book.available_ns,
    )


def _arrival_from_quote(item: StoredOptionQuote | StoredUnderlyingQuote) -> ReplayArrival:
    return ReplayArrival(
        sequence=int(item.sequence),
        available_ns=int(item.available_ns),
        instrument_id=item.instrument_id,
        bid=None if item.bid is None else format(item.bid, "f"),
        ask=None if item.ask is None else format(item.ask, "f"),
        bid_size=0 if item.bid_size is None else int(item.bid_size),
        ask_size=0 if item.ask_size is None else int(item.ask_size),
        source_ns=int(item.source_ns),
        quote_time_ns=int(item.source_ns),
        request_ns=item.request_ns,
        receipt_ns=int(item.receipt_ns),
        clock_domain_id=item.clock_domain_id,
        observation_kind=item.observation_kind.value,
    )


def _frame_from_stored(item: StoredDecisionFrame) -> ReplayFrame:
    admitted_raw = json.loads(item.admitted_json)
    admitted: list[str] = []
    refs: list[int] = []
    if isinstance(admitted_raw, list):
        for row in admitted_raw:
            if isinstance(row, dict):
                symbol = str(row.get("option_symbol") or "")
                if symbol:
                    admitted.append(symbol)
                option_ref = row.get("option_ref") if isinstance(row.get("option_ref"), dict) else {}
                if option_ref.get("sequence") is not None:
                    refs.append(int(option_ref["sequence"]))
            elif isinstance(row, str):
                admitted.append(row)
    missing_raw = json.loads(item.missing_json)
    missing = tuple(str(row) for row in missing_raw) if isinstance(missing_raw, list) else ()
    return ReplayFrame(
        sequence=int(item.sequence),
        cutoff_ns=int(item.cutoff_ns),
        admitted=tuple(admitted),
        missing=missing,
        arrival_refs=tuple(refs),
    )


def _net_cost(
    *,
    entry: FillResult | None,
    exit_fill: FillResult | None,
    fees: VerifiedFeeSchedule,
    multiplier: int,
) -> Decimal | None:
    if entry is None or exit_fill is None:
        return None
    if entry.status is not FillStatus.FILLED or exit_fill.status is not FillStatus.FILLED:
        return None
    if entry.fill_price is None or exit_fill.fill_price is None:
        return None
    qty = Decimal(entry.filled_qty)
    entry_cost = Decimal(entry.fill_price) * Decimal(multiplier) * qty + fees.per_contract_open * qty
    exit_proceeds = Decimal(exit_fill.fill_price) * Decimal(multiplier) * qty - fees.per_contract_close * qty
    return exit_proceeds - entry_cost


def _score(
    *,
    request: ForecastRequest,
    forecasts: tuple[Forecast, ...],
    pricing_batch: PricingBatch,
    research_contract: ResearchContract,
    book: ResearchBook,
    underlying: ResearchBook | None,
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    now_ns: int,
    now_mono_ns: int,
    open_positions: int,
    forecasting: ForecastingConfig | None,
    pricing: PricingConfig | None,
    health: ForecastHealth | ForecastHealthFence | None,
    registry: ForecastRegistry | None,
) -> ResearchDecision:
    return score_bound_research(
        cutoff_ns=request.cutoff_ns,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        request=request,
        forecasts=forecasts,
        pricing_batches=(pricing_batch,),
        contracts=(research_contract,),
        books=(book,),
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        open_positions=open_positions,
        research_mode="fixture",
        forecasting=forecasting,
        pricing=pricing,
        health=health,
        registry=registry,
        underlying_books=() if underlying is None else (underlying,),
    )


def _fill_entry(
    decision: ResearchDecision,
    book: ResearchBook | None,
    *,
    now_ns: int,
    decision_end_ns: int,
) -> FillResult | None:
    if decision.kind.value != "RESEARCH_PAPER_CANDIDATE":
        return None
    intent = entry_intent(
        decision,
        intent_id="cycle-entry",
        submit_ns=now_ns,
        latency_ns=0,
        timeout_ns=now_ns + 5_000_000_000,
        decision_end_ns=decision_end_ns,
    )
    return simulate_limit_fill(
        intent,
        book,
        LiquidityLedger(),
        now_ns=max(now_ns, 0 if book is None else book.available_ns),
        session_or_contract_eligible=True,
    )


def _fill_exit(
    *,
    instrument_id: str,
    quantity: int,
    book: ResearchBook | None,
    submit_ns: int,
    decision_end_ns: int,
) -> FillResult | UnresolvedExit | None:
    if quantity < 1:
        return None
    intent = exit_intent(
        intent_id="cycle-exit",
        instrument_id=instrument_id,
        quantity=quantity,
        book=book,
        submit_ns=submit_ns,
        latency_ns=0,
        timeout_ns=submit_ns + 5_000_000_000,
        decision_end_ns=decision_end_ns,
        now_ns=None if book is None else book.available_ns,
    )
    if isinstance(intent, UnresolvedExit):
        return intent
    return simulate_limit_fill(
        intent,
        book,
        LiquidityLedger(),
        now_ns=max(submit_ns, 0 if book is None else book.available_ns),
        session_or_contract_eligible=True,
    )


def run_research_cycle(
    *,
    publisher: LocalParquetPublisher,
    request: ForecastRequest,
    forecasts: tuple[Forecast, ...],
    pricing_batch: PricingBatch,
    contract: OptionContract,
    book: ResearchBook,
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    now_ns: int,
    now_mono_ns: int,
    open_positions: int = 0,
    forecasting: ForecastingConfig | None = None,
    pricing: PricingConfig | None = None,
    health: ForecastHealth | ForecastHealthFence | None = None,
    registry: ForecastRegistry | None = None,
    entry_book: ResearchBook | None = None,
    exit_book: ResearchBook | None = None,
    underlying_book: ResearchBook | None = None,
    replay_only: bool = False,
) -> ResearchCycleResult:
    require_writer_ownership(publisher)
    research_contract = _research_contract(contract, cutoff_ns=request.cutoff_ns)
    observed_iv = pricing_batch.observed.iv
    if underlying_book is None:
        underlying_book = book.model_copy(update={"instrument_id": contract.underlying})
    if not replay_only:
        capture = ProductionCapture(
            fence=publisher._fence,
            publisher=publisher,
            collection_enabled=False,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
            run_id=request.run_id,
            clock_domain_id=request.clock_domain,
        )
        producer = TrustedSyntheticProducer(publisher._fence)
        quotes = [
            _quote_from_book(
                producer,
                book,
                sequence=1,
                contract=contract,
                run_id=request.run_id,
                observed_iv=observed_iv,
            )
        ]
        unders = [
            _underlying_from_book(
                producer, underlying_book, sequence=1, symbol=contract.underlying, run_id=request.run_id
            )
        ]
        if entry_book is not None:
            quotes.append(
                _quote_from_book(
                    producer,
                    entry_book,
                    sequence=2,
                    contract=contract,
                    run_id=request.run_id,
                    observed_iv=observed_iv,
                )
            )
            unders.append(
                _underlying_from_book(
                    producer,
                    underlying_book.model_copy(
                        update={
                            "request_ns": entry_book.request_ns,
                            "receipt_ns": entry_book.receipt_ns,
                            "available_ns": entry_book.available_ns,
                            "source_ns": entry_book.source_ns,
                            "quote_time_ns": entry_book.quote_time_ns,
                        }
                    ),
                    sequence=2,
                    symbol=contract.underlying,
                    run_id=request.run_id,
                )
            )
        if exit_book is not None:
            exit_seq = 3 if entry_book is not None else 2
            quotes.append(
                _quote_from_book(
                    producer,
                    exit_book,
                    sequence=exit_seq,
                    contract=contract,
                    run_id=request.run_id,
                    observed_iv=observed_iv,
                )
            )
            unders.append(
                _underlying_from_book(
                    producer,
                    underlying_book.model_copy(
                        update={
                            "request_ns": exit_book.request_ns,
                            "receipt_ns": exit_book.receipt_ns,
                            "available_ns": exit_book.available_ns,
                            "source_ns": exit_book.source_ns,
                            "quote_time_ns": exit_book.quote_time_ns,
                        }
                    ),
                    sequence=exit_seq,
                    symbol=contract.underlying,
                    run_id=request.run_id,
                )
            )
        admitted = {
            "option_symbol": quotes[0].instrument_id,
            "underlying_symbol": contract.underlying,
            "option_ref": {"dataset": "option_quotes", "sequence": 1, "symbol": quotes[0].instrument_id},
            "underlying_ref": {"dataset": "underlying_quotes", "sequence": 1, "symbol": contract.underlying},
            "option": {
                "available_ns": quotes[0].available_ns,
                "implied_volatility": None if quotes[0].implied_volatility is None else format(quotes[0].implied_volatility, "f"),
                "delta": None if quotes[0].delta is None else format(quotes[0].delta, "f"),
                "gamma": None if quotes[0].gamma is None else format(quotes[0].gamma, "f"),
            },
        }
        frame = producer.decision_frame(
            sequence=1,
            cutoff_ns=max(request.cutoff_ns, quotes[0].available_ns),
            mono_ns=max(1, now_mono_ns),
            expected_json=json.dumps([contract.underlying, quotes[0].instrument_id]),
            admitted_json=json.dumps([admitted]),
            missing_json="[]",
            candle_refs_json="[]",
            run_id=request.run_id,
            clock_domain_id=request.clock_domain,
        )
        for item in (*unders, *quotes, frame):
            capture.enqueue_fixture(item)
        capture.drain_wait()
        capture.close()
    loaded = load_committed(publisher.root, fence=publisher._fence)
    quotes = [item.record for item in loaded if isinstance(item.record, StoredOptionQuote)]
    unders = [item.record for item in loaded if isinstance(item.record, StoredUnderlyingQuote)]
    frames = [item.record for item in loaded if isinstance(item.record, StoredDecisionFrame)]
    if not quotes or not frames:
        raise RuntimeError("cumulative cycle did not persist capture arrivals and frames")
    arrivals = tuple(_arrival_from_quote(item) for item in sorted(quotes, key=lambda row: row.sequence))
    under_arrivals = tuple(_arrival_from_quote(item) for item in sorted(unders, key=lambda row: row.sequence))
    replay_frames = tuple(_frame_from_stored(item) for item in sorted(frames, key=lambda row: row.sequence))
    bound = exact_replay(frames=replay_frames, arrivals=arrivals)
    replay_book = bound[0].books[0]
    replay_under = None
    under_by_seq = {item.sequence: item for item in under_arrivals}
    option_by_seq = {item.sequence: item for item in arrivals}
    from optionsbeta.strategy.replay import _book_from_arrival, observational_pair_skew_ok

    if 1 in under_by_seq and 1 in option_by_seq:
        replay_under = _book_from_arrival(
            under_by_seq[1],
            cutoff_ns=replay_frames[0].cutoff_ns,
            skew_ok=observational_pair_skew_ok(option_by_seq[1], under_by_seq[1]),
        )
    decision = _score(
        request=request,
        forecasts=forecasts,
        pricing_batch=pricing_batch,
        research_contract=research_contract,
        book=replay_book,
        underlying=replay_under,
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        open_positions=open_positions,
        forecasting=forecasting,
        pricing=pricing,
        health=health,
        registry=registry,
    )
    later_entry = None
    later_exit = None
    by_seq = option_by_seq
    if 2 in by_seq:
        later_entry = _book_from_arrival(
            by_seq[2],
            cutoff_ns=by_seq[2].available_ns,
            skew_ok=observational_pair_skew_ok(by_seq[2], under_by_seq.get(2)),
        )
    if 3 in by_seq:
        later_exit = _book_from_arrival(
            by_seq[3],
            cutoff_ns=by_seq[3].available_ns,
            skew_ok=observational_pair_skew_ok(by_seq[3], under_by_seq.get(3)),
        )
    fill = _fill_entry(
        decision,
        later_entry,
        now_ns=now_ns,
        decision_end_ns=research_contract.session_decision_end_ns,
    )
    exit_fill: FillResult | None = None
    unresolved = False
    if fill is not None and fill.status is FillStatus.FILLED:
        exit_submit = now_ns if later_exit is None else (
            later_exit.request_ns if later_exit.request_ns is not None else later_exit.receipt_ns
        )
        exited = _fill_exit(
            instrument_id=research_contract.instrument_id,
            quantity=fill.filled_qty,
            book=later_exit,
            submit_ns=exit_submit,
            decision_end_ns=research_contract.session_decision_end_ns,
        )
        if isinstance(exited, UnresolvedExit):
            unresolved = True
        elif isinstance(exited, FillResult):
            exit_fill = exited
            unresolved = exited.status is not FillStatus.FILLED
    net = _net_cost(
        entry=fill,
        exit_fill=exit_fill,
        fees=fees,
        multiplier=research_contract.multiplier,
    )
    replay_decision = _score(
        request=request,
        forecasts=forecasts,
        pricing_batch=pricing_batch,
        research_contract=research_contract,
        book=replay_book,
        underlying=replay_under,
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        open_positions=open_positions,
        forecasting=forecasting,
        pricing=pricing,
        health=health,
        registry=registry,
    )
    replay_fill = _fill_entry(
        replay_decision,
        later_entry,
        now_ns=now_ns,
        decision_end_ns=research_contract.session_decision_end_ns,
    )
    replay_exit = None
    if replay_fill is not None and replay_fill.status is FillStatus.FILLED:
        exited = _fill_exit(
            instrument_id=research_contract.instrument_id,
            quantity=replay_fill.filled_qty,
            book=later_exit,
            submit_ns=now_ns
            if later_exit is None
            else (later_exit.request_ns if later_exit.request_ns is not None else later_exit.receipt_ns),
            decision_end_ns=research_contract.session_decision_end_ns,
        )
        if isinstance(exited, FillResult):
            replay_exit = exited
    replay_net = _net_cost(
        entry=replay_fill,
        exit_fill=replay_exit,
        fees=fees,
        multiplier=research_contract.multiplier,
    )
    journal = ResearchOutcomeJournal(publisher)
    if decision.kind.value == "RESEARCH_PAPER_CANDIDATE":
        journal.record(
            kind="candidate",
            instrument_id=research_contract.instrument_id,
            reason="frozen research candidate",
            provenance="trusted_synthetic",
        )
    else:
        journal.record(
            kind="reject",
            instrument_id=research_contract.instrument_id,
            reason=";".join(decision.reasons) or decision.kind.value,
            provenance="trusted_synthetic",
        )
    if fill is None:
        journal.record(
            kind="no_fill",
            instrument_id=research_contract.instrument_id,
            reason="no candidate entry",
            provenance="trusted_synthetic",
        )
    elif fill.status is FillStatus.FILLED:
        journal.record(
            kind="fill",
            instrument_id=research_contract.instrument_id,
            reason="entry",
            provenance="trusted_synthetic",
            filled_qty=str(fill.filled_qty),
            fill_price=format(fill.fill_price, "f") if fill.fill_price is not None else "",
        )
    else:
        journal.record(
            kind="no_fill",
            instrument_id=research_contract.instrument_id,
            reason=fill.reason,
            provenance="trusted_synthetic",
        )
    if exit_fill is not None and exit_fill.status is FillStatus.FILLED:
        journal.record(
            kind="fill",
            instrument_id=research_contract.instrument_id,
            reason="exit",
            provenance="trusted_synthetic",
            filled_qty=str(exit_fill.filled_qty),
            fill_price=format(exit_fill.fill_price, "f") if exit_fill.fill_price is not None else "",
        )
    if net is not None:
        journal.record(
            kind="cost",
            instrument_id=research_contract.instrument_id,
            reason="round_trip_net",
            provenance="trusted_synthetic",
            net_cost=format(net, "f"),
        )
    if unresolved:
        journal.record_unresolved(
            instrument_id=research_contract.instrument_id,
            reason="unresolved_exit",
        )
    replay_ask = replay_book.ask
    return ResearchCycleResult(
        decision=decision,
        fill=fill,
        replayed=True,
        replay_ask=replay_ask,
        exit_fill=exit_fill,
        net_cost=net,
        replay_decision=replay_decision,
        replay_fill=replay_fill,
        replay_exit_fill=replay_exit,
        replay_net_cost=replay_net,
        unresolved=unresolved,
    )


_ = ReplayInvalid
