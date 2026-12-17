"""Remaining PR #20 HOLD regressions. Fail closed on current head 54c91c9."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from forecast_support import SESSION_DAY, synthetic_candles, synthetic_request, synthetic_series
from pricing_support import american_contract, make_pricing_worker, observed_inputs, pricing_config

from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap
from optionsbeta.intelligence.forecast_types import (
    PointKind,
    QuantileKind,
    TargetKind,
    apply_operational_policy,
    operational_max_path_length,
)
from optionsbeta.intelligence.forecast_worker import ForecastWorker
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.market_data.sessions import instant
from optionsbeta.pricing.handoff import take_complete_forecast_batch
from optionsbeta.pricing.types import DividendEvent
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import LATENCY_V1_NS, run_research_cycle
from optionsbeta.strategy.fills import LiquidityLedger, simulate_limit_fill
from optionsbeta.strategy.journal import ResearchOutcomeJournal
from optionsbeta.strategy.replay import ReplayArrival, ReplayFrame, ReplayInvalid, exact_replay
from optionsbeta.strategy.score import score_bound_research
from optionsbeta.strategy.types import FillStatus, LimitIntent, ResearchBook, Side
from optionsbeta.strategy.replay import observational_pair_skew_ok
from optionsbeta.strategy.walkforward import (
    FixtureMetricRow,
    fixture_cost_aware_metrics,
    insufficient_real_data_report,
    metric_row_from_cycle,
)

ROOT = Path(__file__).resolve().parents[1]
FEES = VerifiedFeeSchedule(
    version="synthetic-fee-v1",
    per_contract_open="0.01",
    per_contract_close="0.01",
    synthetic=True,
)
QUANTILES = (Decimal("0.1"), Decimal("0.5"), Decimal("0.9"))


def _book(**overrides: object) -> ResearchBook:
    values = dict(
        instrument_id="AAPL-OPT",
        bid="0.03",
        ask="0.04",
        bid_size=5,
        ask_size=5,
        source_ns=1_000,
        quote_time_ns=1_000,
        request_ns=1_100,
        receipt_ns=1_180,
        available_ns=1_190,
        clock_domain_id="synth-domain",
        observation_kind="source_change",
        observational_fresh=True,
        observational_skew_ok=True,
    )
    values.update(overrides)
    return ResearchBook(**values)


def _arrival(**overrides: object) -> ReplayArrival:
    values = dict(
        sequence=1,
        available_ns=1_190,
        instrument_id="AAPL-OPT",
        bid="0.03",
        ask="0.04",
        bid_size=5,
        ask_size=5,
        source_ns=1_000,
        quote_time_ns=1_000,
        request_ns=1_100,
        receipt_ns=1_180,
        clock_domain_id="synth-domain",
        observation_kind="source_change",
    )
    values.update(overrides)
    return ReplayArrival(**values)


def aapl_request():
    request = synthetic_request()
    candles = tuple(
        item.model_copy(update={"candle": item.candle.model_copy(update={"instrument_id": "AAPL"})})
        for item in request.candles
    )
    iv = synthetic_series(
        instrument_id="AAPL-OPT",
        contract_id="AAPL-OPT",
        count=32,
        start_ns=request.candles[0].candle.start_ns,
        start_value=Decimal("0.25"),
        step=Decimal("0.001"),
        run_id=request.run_id,
    )
    premium = synthetic_series(
        instrument_id="AAPL-OPT",
        contract_id="AAPL-OPT",
        count=32,
        start_ns=request.candles[0].candle.start_ns,
        start_value=Decimal("1.20"),
        step=Decimal("0.01"),
        run_id=request.run_id,
    )
    return request.model_copy(
        update={
            "symbol": "AAPL",
            "contract_id": "AAPL-OPT",
            "candles": candles,
            "iv_series": iv,
            "premium_series": premium,
        }
    )


def aapl_contract():
    base = american_contract()
    terms = base.equity_terms.model_copy(update={"underlying_id": "AAPL"})
    return american_contract(
        instrument_id="AAPL-OPT",
        option_symbol="AAPL-OPT",
        underlying="AAPL",
        equity_terms=terms,
    )


def _clone_model_forecast(template, *, model_name: str, point: Decimal, request):
    updated = template.model_copy(
        update={
            "model_name": model_name,
            "model_version": "synthetic-fixture-v1",
            "model_revision": "synthetic-fixture-v1",
            "predicted_point": point,
            "predicted_median": point,
            "point_kind": PointKind.QUANTILE_0_5,
            "quantile_levels": QUANTILES,
            "quantile_values": (point * Decimal("0.99"), point, point * Decimal("1.01")),
            "quantile_kind": QuantileKind.MODEL_QUANTILE,
            "limitations": (
                "synthetic identity-bound forecast fixture",
                "not model inference",
                "not a calibrated signal",
                "not executable premium",
            ),
        }
    )
    return apply_operational_policy(
        updated,
        request,
        max_path_length=updated.max_path_length,
    )


def identity_bound_complete_forecasts(request, forecasting, *, observed_mid: Decimal):
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = ForecastHealth(
        epoch=1,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    fence.publish(health)
    worker = ForecastWorker(
        config=forecasting,
        tap=ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000),
        registry=registry,
        health=fence,
        kronos=None,
        chronos=None,
        clock=ReplayClock(request.cutoff_ns),
    )
    baselines = worker.process_request(request)
    extras = []
    last_close = request.candles[-1].candle.close
    last_iv = request.iv_series[-1].value
    for item in baselines:
        if item.model_name == "baseline-no-change" and item.target_variable is TargetKind.UNDERLYING_CLOSE:
            extras.append(
                _clone_model_forecast(item, model_name=forecasting.kronos_model, point=last_close, request=request)
            )
        if item.model_name == "baseline-no-change" and item.target_variable is TargetKind.IMPLIED_VOLATILITY:
            extras.append(
                _clone_model_forecast(item, model_name=forecasting.chronos_model, point=last_iv, request=request)
            )
        if item.model_name == "baseline-no-change" and item.target_variable is TargetKind.OBSERVED_MID:
            extras.append(
                _clone_model_forecast(
                    item, model_name=forecasting.chronos_model, point=observed_mid, request=request
                )
            )
    complete = tuple(baselines) + tuple(extras)
    return fence, registry, health, complete


def publish_and_price(*, request, forecasts, health, fence, registry, forecasting, pricing, contract, dividend_schedule=()):
    registry.publish_batch(
        forecasts,
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    complete = take_complete_forecast_batch(
        registry,
        request,
        forecasting=forecasting,
        pricing=pricing,
        kronos=True,
        chronos=True,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
    )
    worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=ReplayClock(request.cutoff_ns),
    )
    batch = worker.price_request(
        request,
        contract,
        observed=observed_inputs(request, contract),
        kronos=True,
        chronos=True,
        dividend_schedule=dividend_schedule,
    )
    return complete, batch, published


def eligible_fixture():
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    request = aapl_request()
    contract = aapl_contract()
    fence, registry, health, preview = identity_bound_complete_forecasts(
        request, forecasting, observed_mid=Decimal("1.00")
    )
    _, preview_batch, _ = publish_and_price(
        request=request,
        forecasts=preview,
        health=health,
        fence=fence,
        registry=registry,
        forecasting=forecasting,
        pricing=pricing,
        contract=contract,
    )
    structural = preview_batch.comparisons[0].structural_theoretical
    assert structural is not None
    fence, registry, health, forecasts = identity_bound_complete_forecasts(
        request, forecasting, observed_mid=Decimal(structural)
    )
    complete, batch, published = publish_and_price(
        request=request,
        forecasts=forecasts,
        health=health,
        fence=fence,
        registry=registry,
        forecasting=forecasting,
        pricing=pricing,
        contract=contract,
    )
    return {
        "forecasting": forecasting,
        "pricing": pricing,
        "request": request,
        "contract": contract,
        "health_fence": fence,
        "registry": registry,
        "health": health,
        "forecasts": complete,
        "batch": batch,
        "published": published,
    }


def test_incomplete_forecasts_fail_closed_without_inferred_config() -> None:
    fixture = eligible_fixture()
    incomplete = fixture["forecasts"][:-1]
    book = _book(
        instrument_id=fixture["contract"].instrument_id,
        request_ns=fixture["request"].cutoff_ns,
        receipt_ns=fixture["request"].cutoff_ns,
        available_ns=fixture["request"].cutoff_ns,
        source_ns=fixture["request"].cutoff_ns,
        quote_time_ns=fixture["request"].cutoff_ns,
        clock_domain_id=fixture["request"].clock_domain,
    )
    from optionsbeta.strategy.engine import _research_contract

    decision = score_bound_research(
        cutoff_ns=fixture["request"].cutoff_ns,
        now_ns=fixture["request"].cutoff_ns,
        now_mono_ns=fixture["request"].mono_ns,
        request=fixture["request"],
        forecasts=incomplete,
        pricing_batches=(fixture["batch"],),
        contracts=(_research_contract(fixture["contract"], cutoff_ns=fixture["request"].cutoff_ns),),
        books=(book,),
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        open_positions=0,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health"],
        registry=fixture["registry"],
    )
    assert decision.kind.value != "RESEARCH_PAPER_CANDIDATE"


def test_dividend_and_diagnostic_gates_are_not_hardcoded() -> None:
    fixture = eligible_fixture()
    cash_ex = DividendEvent(
        ex_timestamp_ns=fixture["request"].cutoff_ns + 60_000_000_000,
        amount=Decimal("0.25"),
    )
    batch = fixture["batch"].model_copy(
        update={
            "dividend_schedule_kind": "discrete_schedule",
            "dividend_schedule": (cash_ex,),
            "valid": True,
        }
    )
    book = _book(
        instrument_id=fixture["contract"].instrument_id,
        request_ns=fixture["request"].cutoff_ns,
        receipt_ns=fixture["request"].cutoff_ns,
        available_ns=fixture["request"].cutoff_ns,
        source_ns=fixture["request"].cutoff_ns,
        quote_time_ns=fixture["request"].cutoff_ns,
        clock_domain_id=fixture["request"].clock_domain,
    )
    from optionsbeta.strategy.engine import _research_contract

    decision = score_bound_research(
        cutoff_ns=fixture["request"].cutoff_ns,
        now_ns=fixture["request"].cutoff_ns,
        now_mono_ns=fixture["request"].mono_ns,
        request=fixture["request"],
        forecasts=fixture["forecasts"],
        pricing_batches=(batch,),
        contracts=(_research_contract(fixture["contract"], cutoff_ns=fixture["request"].cutoff_ns),),
        books=(book,),
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        open_positions=0,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health"],
        registry=fixture["registry"],
    )
    assert decision.kind.value != "RESEARCH_PAPER_CANDIDATE"
    diagnostic = fixture["batch"].model_copy(update={"valid": False, "rejection_reasons": ("diagnostic",)})
    denied = score_bound_research(
        cutoff_ns=fixture["request"].cutoff_ns,
        now_ns=fixture["request"].cutoff_ns,
        now_mono_ns=fixture["request"].mono_ns,
        request=fixture["request"],
        forecasts=fixture["forecasts"],
        pricing_batches=(diagnostic,),
        contracts=(_research_contract(fixture["contract"], cutoff_ns=fixture["request"].cutoff_ns),),
        books=(book,),
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        open_positions=0,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health"],
        registry=fixture["registry"],
    )
    assert denied.kind.value != "RESEARCH_PAPER_CANDIDATE"


def test_replay_rejects_missing_sizes_timestamps_and_does_not_invent_freshness() -> None:
    frames = (
        ReplayFrame(sequence=1, cutoff_ns=1_200, admitted=("AAPL-OPT",), missing=(), arrival_refs=(1,)),
    )
    with pytest.raises(ReplayInvalid):
        exact_replay(frames=frames, arrivals=(_arrival(bid_size=0, ask_size=0),))
    with pytest.raises(ReplayInvalid):
        exact_replay(frames=frames, arrivals=(_arrival(source_ns=None, receipt_ns=None),))
    stale = exact_replay(
        frames=(
            ReplayFrame(
                sequence=1,
                cutoff_ns=3_000_000_000,
                admitted=("AAPL-OPT",),
                missing=(),
                arrival_refs=(1,),
            ),
        ),
        arrivals=(
            _arrival(
                request_ns=1,
                receipt_ns=2,
                available_ns=3,
                source_ns=1,
            ),
        ),
    )
    assert stale[0].books[0].observational_fresh is False
    assert stale[0].books[0].observational_skew_ok is False
    assert observational_pair_skew_ok(_arrival(), None) is False


def test_partial_fill_residual_survives_timeout_and_cancel() -> None:
    ledger = LiquidityLedger()
    intent = LimitIntent(
        intent_id="partial-1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=2,
        limit_price="0.04",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=1_400,
        decision_end_ns=9_000,
        clock_domain_id="synth-domain",
        valid_until_ns=1_400,
    )
    partial = simulate_limit_fill(
        intent,
        _book(ask_size=1, request_ns=1_100, receipt_ns=1_120, available_ns=1_150),
        ledger,
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert partial.status is FillStatus.PARTIAL
    assert partial.filled_qty == 1
    assert partial.remaining_qty == 1
    timed = simulate_limit_fill(
        intent,
        _book(ask_size=1, request_ns=1_300, receipt_ns=1_310, available_ns=1_320, quote_time_ns=1_300),
        ledger,
        now_ns=1_500,
        session_or_contract_eligible=True,
    )
    assert timed.status is FillStatus.TIMEOUT
    assert timed.remaining_qty == 1
    cancel_ledger = LiquidityLedger()
    cancel_intent = intent.model_copy(update={"intent_id": "partial-2", "timeout_ns": 9_000, "valid_until_ns": 8_000})
    first = simulate_limit_fill(
        cancel_intent,
        _book(ask_size=1, request_ns=1_100, receipt_ns=1_120, available_ns=1_150),
        cancel_ledger,
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert first.remaining_qty == 1
    cancelled = simulate_limit_fill(
        cancel_intent.model_copy(update={"cancelled": True}),
        _book(ask_size=1),
        cancel_ledger,
        now_ns=1_250,
        session_or_contract_eligible=True,
    )
    assert cancelled.status is FillStatus.CANCELLED
    assert cancelled.remaining_qty == 1


def test_observational_skew_blocks_fill() -> None:
    intent = LimitIntent(
        intent_id="skew-1",
        side=Side.BUY,
        instrument_id="AAPL-OPT",
        quantity=1,
        limit_price="0.04",
        submit_ns=1_000,
        latency_ns=0,
        timeout_ns=9_000,
        decision_end_ns=9_000,
        clock_domain_id="synth-domain",
        valid_until_ns=8_000,
    )
    result = simulate_limit_fill(
        intent,
        _book(observational_skew_ok=False, request_ns=1_100, receipt_ns=1_120, available_ns=1_150),
        LiquidityLedger(),
        now_ns=1_200,
        session_or_contract_eligible=True,
    )
    assert result.status is not FillStatus.FILLED


def test_journal_records_candidate_and_fill_under_ownership(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    journal = ResearchOutcomeJournal(publisher)
    journal.record(
        kind="candidate",
        instrument_id="AAPL-OPT",
        reason="frozen research candidate",
        provenance="trusted_synthetic",
    )
    journal.record(
        kind="fill",
        instrument_id="AAPL-OPT",
        reason="entry",
        provenance="trusted_synthetic",
        filled_qty="1",
        fill_price="0.04",
    )
    loaded = journal.load()
    kinds = {item["kind"] for item in loaded}
    assert "candidate" in kinds
    assert "fill" in kinds
    publisher.close()
    with pytest.raises(Exception):
        journal.load()


def test_walkforward_ignores_unfilled_and_reports_uncertainty() -> None:
    filled = FixtureMetricRow(
        session_date="2026-12-15",
        baseline_pnl=Decimal("1.00"),
        strategy_pnl=Decimal("0.50"),
        fees=Decimal("0.02"),
        filled=True,
    )
    unfilled = FixtureMetricRow(
        session_date="2026-12-16",
        baseline_pnl=Decimal("9.00"),
        strategy_pnl=Decimal("9.00"),
        fees=Decimal("0.02"),
        filled=False,
    )
    baseline, strategy = fixture_cost_aware_metrics((filled, unfilled))
    assert strategy == Decimal("0.48")
    assert baseline == Decimal("0.98")
    unavailable = FixtureMetricRow(
        session_date="2026-12-15",
        baseline_pnl=None,
        strategy_pnl=Decimal("0.50"),
        fees=Decimal("0.02"),
        filled=True,
    )
    missing_base, missing_strat = fixture_cost_aware_metrics((unavailable,))
    assert missing_base is None
    assert missing_strat == Decimal("0.48")
    report = insufficient_real_data_report(
        prospective_session_count=2,
        fixture_rows=(filled, unfilled),
    )
    assert report.insufficient_sample is True
    assert report.promotion is False
    assert report.sample_uncertainty is not None


def _under(book: ResearchBook, *, clock: str) -> ResearchBook:
    return _book(
        instrument_id="AAPL",
        bid="100.00",
        ask="100.10",
        bid_size=5,
        ask_size=5,
        request_ns=book.request_ns,
        receipt_ns=book.receipt_ns,
        available_ns=book.available_ns,
        source_ns=book.source_ns,
        quote_time_ns=book.quote_time_ns,
        clock_domain_id=clock,
    )


def test_complete_deterministic_fixture_cycle_replays_identically(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    request = fixture["request"]
    contract = fixture["contract"]
    cutoff = request.cutoff_ns
    decision_book = _book(
        instrument_id=contract.instrument_id,
        request_ns=cutoff,
        receipt_ns=cutoff,
        available_ns=cutoff,
        source_ns=cutoff,
        quote_time_ns=cutoff,
        clock_domain_id=request.clock_domain,
    )
    entry_book = _book(
        instrument_id=contract.instrument_id,
        bid="0.03",
        ask="0.04",
        request_ns=cutoff + LATENCY_V1_NS + 1,
        receipt_ns=cutoff + LATENCY_V1_NS + 2,
        available_ns=cutoff + LATENCY_V1_NS + 3,
        source_ns=cutoff + LATENCY_V1_NS,
        quote_time_ns=cutoff + LATENCY_V1_NS,
        clock_domain_id=request.clock_domain,
    )
    hold = cutoff + LATENCY_V1_NS + 3 + 60_000_000_000
    exit_decision = _book(
        instrument_id=contract.instrument_id,
        bid="0.05",
        ask="0.06",
        request_ns=hold,
        receipt_ns=hold,
        available_ns=hold,
        source_ns=hold,
        quote_time_ns=hold,
        clock_domain_id=request.clock_domain,
    )
    exit_book = _book(
        instrument_id=contract.instrument_id,
        bid="0.05",
        ask="0.06",
        request_ns=hold + LATENCY_V1_NS + 3,
        receipt_ns=hold + LATENCY_V1_NS + 4,
        available_ns=hold + LATENCY_V1_NS + 5,
        source_ns=hold + LATENCY_V1_NS,
        quote_time_ns=hold + LATENCY_V1_NS,
        clock_domain_id=request.clock_domain,
    )
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    cycle = run_research_cycle(
        publisher=publisher,
        request=request,
        forecasts=fixture["forecasts"],
        pricing_batch=fixture["batch"],
        contract=contract,
        book=decision_book,
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        now_ns=cutoff,
        now_mono_ns=request.mono_ns,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_book=_under(decision_book, clock=request.clock_domain),
        entry_book=entry_book,
        entry_underlying=_under(entry_book, clock=request.clock_domain),
        exit_decision_book=exit_decision,
        exit_decision_underlying=_under(exit_decision, clock=request.clock_domain),
        exit_book=exit_book,
        exit_underlying=_under(exit_book, clock=request.clock_domain),
    )
    assert cycle.decision.kind.value == "RESEARCH_PAPER_CANDIDATE"
    assert cycle.fill is not None
    assert cycle.fill.status is FillStatus.FILLED
    assert cycle.exit_fill is not None
    assert cycle.exit_fill.status is FillStatus.FILLED
    assert cycle.net_cost is not None
    assert cycle.replayed is False
    assert cycle.replay_decision is None
    assert cycle.replay_fill is None
    assert cycle.replay_net_cost is None
    stored_asks = {format(entry_book.ask, "f"), format(decision_book.ask, "f")}
    assert cycle.replay_ask is None
    journal = ResearchOutcomeJournal(publisher)
    kinds = {item["kind"] for item in journal.load()}
    assert "unresolved_exit" not in kinds or cycle.unresolved is False
    assert "candidate" in kinds
    assert "fill" in kinds
    journal_before = journal.load()
    publisher.close()
    recovered = LocalParquetPublisher(
        tmp_path / "data",
        fence=make_fence(tmp_path / "catalog.json"),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    replayed = run_research_cycle(publisher=recovered, replay_only=True)
    assert replayed.decision == cycle.decision
    assert replayed.fill == cycle.fill
    assert replayed.exit_fill == cycle.exit_fill
    assert replayed.net_cost == cycle.net_cost
    assert ResearchOutcomeJournal(recovered).load() == journal_before
    row = metric_row_from_cycle("2026-12-16", cycle)
    assert row.filled is True
    assert row.strategy_pnl == cycle.net_cost
    assert cycle.baseline_no_change_net is None
    assert row.baseline_pnl is None
    replayed_row = metric_row_from_cycle("2026-12-16", replayed)
    assert replayed.replayed is True
    assert replayed_row.strategy_pnl == cycle.net_cost
    report = insufficient_real_data_report(prospective_session_count=1, fixture_rows=(row,))
    assert report.insufficient_sample is True
    assert report.promotion is False
    recovered.close()
    _ = (SESSION_DAY, instant, operational_max_path_length, stored_asks)


def test_adversarial_missing_stale_storage_and_partial_cycle(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    request = fixture["request"]
    contract = fixture["contract"]
    cutoff = request.cutoff_ns
    decision_book = _book(
        instrument_id=contract.instrument_id,
        request_ns=cutoff,
        receipt_ns=cutoff,
        available_ns=cutoff,
        source_ns=cutoff,
        quote_time_ns=cutoff,
        clock_domain_id=request.clock_domain,
    )
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    missing = run_research_cycle(
        publisher=publisher,
        request=request,
        forecasts=fixture["forecasts"],
        pricing_batch=fixture["batch"],
        contract=contract,
        book=decision_book,
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        now_ns=cutoff,
        now_mono_ns=request.mono_ns,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_book=None,
        entry_book=None,
        exit_book=None,
    )
    assert missing.fill is None or missing.fill.status is FillStatus.NO_QUOTE_EVIDENCE
    publisher.close()
    stale_publisher = LocalParquetPublisher(
        tmp_path / "stale",
        fence=make_fence(tmp_path / "stale-catalog.json"),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    stale = run_research_cycle(
        publisher=stale_publisher,
        request=request,
        forecasts=fixture["forecasts"],
        pricing_batch=fixture["batch"],
        contract=contract,
        book=_book(
            instrument_id=contract.instrument_id,
            request_ns=1,
            receipt_ns=2,
            available_ns=3,
            source_ns=1,
            quote_time_ns=1,
            clock_domain_id=request.clock_domain,
            observational_fresh=True,
        ),
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        now_ns=cutoff,
        now_mono_ns=request.mono_ns,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_book=_under(decision_book, clock=request.clock_domain),
        entry_book=decision_book,
        entry_underlying=_under(decision_book, clock=request.clock_domain),
        exit_book=decision_book,
        exit_underlying=_under(decision_book, clock=request.clock_domain),
    )
    assert stale.decision.kind.value != "RESEARCH_PAPER_CANDIDATE"
    stale_publisher.close()
    broken = LocalParquetPublisher(
        tmp_path / "broken",
        fence=make_fence(tmp_path / "broken-catalog.json"),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    broken.close()
    with pytest.raises(Exception):
        run_research_cycle(
            publisher=broken,
            request=request,
            forecasts=fixture["forecasts"],
            pricing_batch=fixture["batch"],
            contract=contract,
            book=decision_book,
            fees=FEES,
            cash=Decimal("100"),
            settled_cash=Decimal("100"),
            daily_loss=Decimal("0"),
            now_ns=cutoff,
            now_mono_ns=request.mono_ns,
            forecasting=fixture["forecasting"],
            pricing=fixture["pricing"],
            health=fixture["health_fence"],
            registry=fixture["registry"],
            underlying_book=_under(decision_book, clock=request.clock_domain),
            entry_book=decision_book,
            entry_underlying=_under(decision_book, clock=request.clock_domain),
            exit_book=decision_book,
            exit_underlying=_under(decision_book, clock=request.clock_domain),
        )
