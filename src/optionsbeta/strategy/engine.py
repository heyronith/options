"""Cumulative fixture research cycle: capture, score, fill, replay, journal."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from optionsbeta.core.schemas import OptionContract
from optionsbeta.intelligence.forecast_types import Forecast, ForecastRequest
from optionsbeta.pricing.types import PricingBatch
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.capture import ProductionCapture
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.replay_loader import load_committed
from optionsbeta.storage.records import StoredDecisionFrame, StoredOptionQuote
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.entry import entry_intent
from optionsbeta.strategy.fills import LiquidityLedger, simulate_limit_fill
from optionsbeta.strategy.journal import ResearchOutcomeJournal
from optionsbeta.strategy.ownership import require_writer_ownership
from optionsbeta.strategy.replay import ReplayArrival, ReplayFrame, exact_replay
from optionsbeta.strategy.score import score_bound_research
from optionsbeta.strategy.types import FillResult, ResearchBook, ResearchContract, ResearchDecision


@dataclass(frozen=True, slots=True)
class ResearchCycleResult:
    decision: ResearchDecision
    fill: FillResult | None
    replayed: bool
    replay_ask: Decimal | None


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
) -> ResearchCycleResult:
    require_writer_ownership(publisher)
    capture = ProductionCapture(
        fence=publisher._fence,
        publisher=publisher,
        collection_enabled=False,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
        run_id=request.run_id,
        clock_domain_id=request.clock_domain,
    )
    producer = TrustedSyntheticProducer(publisher._fence)
    quote = producer.option(
        sequence=1,
        available_ns=book.available_ns,
        run_id=request.run_id,
        clock_domain_id=book.clock_domain_id,
        symbol=contract.instrument_id,
        underlying=contract.underlying,
    )
    frame = producer.decision_frame(
        sequence=1,
        cutoff_ns=max(request.cutoff_ns, quote.available_ns),
        mono_ns=max(1, now_mono_ns),
        expected_json=f'["{quote.instrument_id}"]',
        admitted_json=f'["{quote.instrument_id}"]',
        missing_json="[]",
        candle_refs_json="[]",
        run_id=request.run_id,
        clock_domain_id=request.clock_domain,
    )
    capture.enqueue_fixture(quote)
    capture.enqueue_fixture(frame)
    capture.drain_wait()
    capture.close()
    research_contract = _research_contract(contract, cutoff_ns=request.cutoff_ns)
    decision = score_bound_research(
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
    )
    fill: FillResult | None = None
    if decision.kind.value == "RESEARCH_PAPER_CANDIDATE":
        intent = entry_intent(
            decision,
            intent_id="cycle-entry",
            submit_ns=now_ns,
            latency_ns=0,
            timeout_ns=now_ns + 5_000_000_000,
            decision_end_ns=research_contract.session_decision_end_ns,
        )
        fill = simulate_limit_fill(
            intent,
            book,
            LiquidityLedger(),
            now_ns=now_ns,
            session_or_contract_eligible=True,
        )
    loaded = load_committed(publisher.root, fence=publisher._fence)
    quotes = [item.record for item in loaded if isinstance(item.record, StoredOptionQuote)]
    frames = [item.record for item in loaded if isinstance(item.record, StoredDecisionFrame)]
    if not quotes or not frames:
        raise RuntimeError("cumulative cycle did not persist capture arrivals and frames")
    arrivals = tuple(
        ReplayArrival(
            sequence=int(item.sequence),
            available_ns=int(item.available_ns),
            instrument_id=item.instrument_id,
            bid=None if item.bid is None else format(item.bid, "f"),
            ask=None if item.ask is None else format(item.ask, "f"),
            bid_size=int(item.bid_size or 0),
            ask_size=int(item.ask_size or 0),
            source_ns=int(item.source_ns),
            quote_time_ns=int(item.source_ns),
            request_ns=item.request_ns,
            receipt_ns=int(item.receipt_ns),
            clock_domain_id=item.clock_domain_id,
            observation_kind=item.observation_kind.value,
        )
        for item in sorted(quotes, key=lambda row: row.sequence)
    )
    replay_frames = tuple(
        ReplayFrame(
            sequence=int(item.sequence),
            cutoff_ns=int(item.cutoff_ns),
            admitted=(quote.instrument_id,),
            missing=(),
            arrival_refs=(int(quotes[0].sequence),),
        )
        for item in sorted(frames, key=lambda row: row.sequence)
    )
    bound = exact_replay(frames=replay_frames, arrivals=arrivals)
    replay_ask = bound[0].books[0].ask if bound and bound[0].books else None
    journal = ResearchOutcomeJournal(publisher)
    journal.record_unresolved(
        instrument_id=research_contract.instrument_id,
        reason=decision.kind.value,
    )
    return ResearchCycleResult(
        decision=decision,
        fill=fill,
        replayed=True,
        replay_ask=replay_ask,
    )
