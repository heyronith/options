"""Remaining Phase 6 engineering HOLD blockers after causal reconstruction."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from test_hold_pr20_causal import _causal_books, _publisher, _under
from test_hold_pr20_remaining import FEES, _book, eligible_fixture

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.strategy.engine import LATENCY_V1_NS, TIMEOUT_V1_NS, run_research_cycle
from optionsbeta.strategy.exit import last_eligible_exit_submit_ns
from optionsbeta.strategy.types import ExitReason, FillStatus

NS = 1_000_000_000


def _cycle(tmp_path: Path, fixture, books, **overrides):
    publisher = _publisher(tmp_path)
    kwargs = dict(
        publisher=publisher,
        request=fixture["request"],
        forecasts=fixture["forecasts"],
        pricing_batch=fixture["batch"],
        contract=fixture["contract"],
        book=books["decision"],
        fees=FEES,
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        now_ns=fixture["request"].cutoff_ns,
        now_mono_ns=fixture["request"].mono_ns,
        forecasting=fixture["forecasting"],
        pricing=fixture["pricing"],
        health=fixture["health_fence"],
        registry=fixture["registry"],
        underlying_book=books["decision_under"],
        entry_book=books["entry"],
        entry_underlying=books["entry_under"],
        exit_decision_book=books["exit_decision"],
        exit_decision_underlying=books["exit_decision_under"],
        exit_book=books["exit_fill"],
        exit_underlying=books["exit_fill_under"],
    )
    kwargs.update(overrides)
    return publisher, run_research_cycle(**kwargs)


def test_late_fill_starts_hold_at_actual_fill_timestamp(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    unmarketable = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.04",
        ask="0.05",
        request_ns=cutoff + LATENCY_V1_NS + 1,
        receipt_ns=cutoff + LATENCY_V1_NS + 2,
        available_ns=cutoff + LATENCY_V1_NS + 3,
        source_ns=cutoff + LATENCY_V1_NS,
        quote_time_ns=cutoff + LATENCY_V1_NS,
        clock_domain_id=clock,
    )
    late_fill = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.03",
        ask="0.04",
        request_ns=cutoff + LATENCY_V1_NS + 1_000_000_000,
        receipt_ns=cutoff + LATENCY_V1_NS + 1_000_000_001,
        available_ns=cutoff + LATENCY_V1_NS + 1_000_000_002,
        source_ns=cutoff + LATENCY_V1_NS + 999_999_000,
        quote_time_ns=cutoff + LATENCY_V1_NS + 999_999_000,
        clock_domain_id=clock,
    )
    hold = late_fill.available_ns + 59 * NS
    exit_decision = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.05",
        ask="0.06",
        request_ns=hold,
        receipt_ns=hold,
        available_ns=hold,
        source_ns=hold,
        quote_time_ns=hold,
        clock_domain_id=clock,
    )
    publisher, cycle = _cycle(
        tmp_path,
        fixture,
        books,
        entry_book=unmarketable,
        entry_underlying=_under(unmarketable, cutoff=cutoff, clock=clock),
        extra_entry_book=late_fill,
        extra_entry_underlying=_under(late_fill, cutoff=cutoff, clock=clock),
        exit_decision_book=exit_decision,
        exit_decision_underlying=_under(exit_decision, cutoff=cutoff, clock=clock),
        exit_book=None,
        cash=Decimal("5"),
        settled_cash=Decimal("5"),
    )
    assert cycle.fill is not None and cycle.fill.status is FillStatus.FILLED
    assert cycle.exit_intent is not None
    assert cycle.exit_intent.submit_ns == late_fill.available_ns + 60 * NS
    assert cycle.exit_intent.submit_ns != unmarketable.available_ns + 60 * NS
    assert cycle.exit_intent.submit_ns > hold
    assert ExitReason.TIME_LIMIT in cycle.exit_reasons
    publisher.close()


def test_partial_entry_timeout_still_tracks_open_quantity(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    decision = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.01",
        ask="0.02",
        request_ns=cutoff,
        receipt_ns=cutoff,
        available_ns=cutoff,
        source_ns=cutoff,
        quote_time_ns=cutoff,
        clock_domain_id=clock,
    )
    partial = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.01",
        ask="0.02",
        bid_size=1,
        ask_size=1,
        request_ns=cutoff + LATENCY_V1_NS + 1,
        receipt_ns=cutoff + LATENCY_V1_NS + 2,
        available_ns=cutoff + LATENCY_V1_NS + 3,
        source_ns=cutoff + LATENCY_V1_NS,
        quote_time_ns=cutoff + LATENCY_V1_NS,
        clock_domain_id=clock,
    )
    valid_until = cutoff + 2 * NS
    timeout_book = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.01",
        ask="0.02",
        request_ns=valid_until + 1,
        receipt_ns=valid_until + 2,
        available_ns=valid_until + 3,
        source_ns=valid_until,
        quote_time_ns=valid_until,
        clock_domain_id=clock,
    )
    hold = partial.available_ns + 60 * NS
    exit_decision = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.03",
        ask="0.04",
        request_ns=hold,
        receipt_ns=hold,
        available_ns=hold,
        source_ns=hold,
        quote_time_ns=hold,
        clock_domain_id=clock,
    )
    exit_fill = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.03",
        ask="0.04",
        request_ns=hold + LATENCY_V1_NS + 3,
        receipt_ns=hold + LATENCY_V1_NS + 4,
        available_ns=hold + LATENCY_V1_NS + 5,
        source_ns=hold + LATENCY_V1_NS,
        quote_time_ns=hold + LATENCY_V1_NS,
        clock_domain_id=clock,
    )
    publisher, cycle = _cycle(
        tmp_path,
        fixture,
        books,
        book=decision,
        underlying_book=_under(decision, cutoff=cutoff, clock=clock),
        entry_book=partial,
        entry_underlying=_under(partial, cutoff=cutoff, clock=clock),
        extra_entry_book=timeout_book,
        extra_entry_underlying=_under(timeout_book, cutoff=cutoff, clock=clock),
        exit_decision_book=exit_decision,
        exit_decision_underlying=_under(exit_decision, cutoff=cutoff, clock=clock),
        exit_book=exit_fill,
        exit_underlying=_under(exit_fill, cutoff=cutoff, clock=clock),
    )
    assert cycle.decision.quantity >= 2
    assert cycle.fill is not None
    assert cycle.fill.status is FillStatus.PARTIAL
    assert cycle.fill.filled_qty == 1
    assert cycle.exit_intent is not None
    assert cycle.exit_intent.quantity == 1
    publisher.close()


def test_emergency_and_preclose_exit_before_horizon(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    cutoff = fixture["request"].cutoff_ns
    clock = fixture["request"].clock_domain
    early = cutoff + LATENCY_V1_NS + 1_000_000_000
    emergency_book = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.05",
        ask="0.06",
        request_ns=early,
        receipt_ns=early + 1,
        available_ns=early + 2,
        source_ns=early - 1,
        quote_time_ns=early - 1,
        clock_domain_id=clock,
    )
    publisher, emergency = _cycle(
        tmp_path,
        fixture,
        books,
        emergency=True,
        cash=Decimal("5"),
        settled_cash=Decimal("5"),
        exit_decision_book=emergency_book,
        exit_decision_underlying=_under(emergency_book, cutoff=cutoff, clock=clock),
        exit_book=_book(
            instrument_id=fixture["contract"].instrument_id,
            bid="0.05",
            ask="0.06",
            request_ns=early + LATENCY_V1_NS + 3,
            receipt_ns=early + LATENCY_V1_NS + 4,
            available_ns=early + LATENCY_V1_NS + 5,
            source_ns=early + LATENCY_V1_NS,
            quote_time_ns=early + LATENCY_V1_NS,
            clock_domain_id=clock,
        ),
        exit_underlying=_under(
            _book(
                instrument_id=fixture["contract"].instrument_id,
                bid="0.05",
                ask="0.06",
                request_ns=early + LATENCY_V1_NS + 3,
                receipt_ns=early + LATENCY_V1_NS + 4,
                available_ns=early + LATENCY_V1_NS + 5,
                source_ns=early + LATENCY_V1_NS,
                quote_time_ns=early + LATENCY_V1_NS,
                clock_domain_id=clock,
            ),
            cutoff=cutoff,
            clock=clock,
        ),
    )
    assert emergency.fill is not None and emergency.fill.status is FillStatus.FILLED
    assert ExitReason.EMERGENCY in emergency.exit_reasons
    assert emergency.exit_intent is not None
    assert emergency.exit_intent.submit_ns < books["exit_decision"].available_ns
    publisher.close()

    session_end = fixture["contract"].decision_end_ns
    preclose = last_eligible_exit_submit_ns(
        session_or_contract_end_ns=session_end,
        latency_ns=LATENCY_V1_NS,
        timeout_ns_span=TIMEOUT_V1_NS,
    )
    close_book = _book(
            instrument_id=fixture["contract"].instrument_id,
            bid="0.05",
            ask="0.06",
            request_ns=preclose - 2,
            receipt_ns=preclose - 1,
            available_ns=preclose,
            source_ns=preclose - 3,
            quote_time_ns=preclose - 3,
            clock_domain_id=clock,
        )
    publisher, closed = _cycle(
        tmp_path / "close",
        fixture,
        books,
        exit_decision_book=close_book,
        exit_decision_underlying=_under(close_book, cutoff=cutoff, clock=clock),
        exit_book=_book(
            instrument_id=fixture["contract"].instrument_id,
            bid="0.05",
            ask="0.06",
            request_ns=preclose + LATENCY_V1_NS + 3,
            receipt_ns=preclose + LATENCY_V1_NS + 4,
            available_ns=preclose + LATENCY_V1_NS + 5,
            source_ns=preclose + LATENCY_V1_NS,
            quote_time_ns=preclose + LATENCY_V1_NS,
            clock_domain_id=clock,
        ),
        exit_underlying=_under(
            _book(
                instrument_id=fixture["contract"].instrument_id,
                request_ns=preclose + LATENCY_V1_NS + 3,
                receipt_ns=preclose + LATENCY_V1_NS + 4,
                available_ns=preclose + LATENCY_V1_NS + 5,
                source_ns=preclose + LATENCY_V1_NS,
                quote_time_ns=preclose + LATENCY_V1_NS,
                clock_domain_id=clock,
            ),
            cutoff=cutoff,
            clock=clock,
        ),
    )
    assert closed.unresolved is True
    assert ExitReason.TIME_LIMIT in closed.exit_reasons
    publisher.close()


def test_session_inputs_are_run_bound_and_fail_closed_on_overwrite(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    publisher, cycle = _cycle(tmp_path, fixture, books)
    session = Path(publisher.root) / "journal" / f"research_session.{fixture['request'].run_id}.json"
    assert session.is_file()
    assert not (Path(publisher.root) / "journal" / "research_session.json").exists()
    try:
        run_research_cycle(
            publisher=publisher,
            request=fixture["request"],
            forecasts=fixture["forecasts"],
            pricing_batch=fixture["batch"],
            contract=fixture["contract"],
            book=books["decision"],
            fees=FEES,
            cash=Decimal("100"),
            settled_cash=Decimal("100"),
            daily_loss=Decimal("0"),
            now_ns=fixture["request"].cutoff_ns,
            now_mono_ns=fixture["request"].mono_ns,
            forecasting=fixture["forecasting"],
            pricing=fixture["pricing"],
            health=fixture["health_fence"],
            registry=fixture["registry"],
            underlying_book=books["decision_under"],
            entry_book=books["entry"],
            entry_underlying=books["entry_under"],
            exit_decision_book=books["exit_decision"],
            exit_decision_underlying=books["exit_decision_under"],
            exit_book=books["exit_fill"],
            exit_underlying=books["exit_fill_under"],
        )
        raise AssertionError("session overwrite must fail closed")
    except RuntimeError:
        pass
    publisher.close()
    _ = cycle


def test_load_pairs_uses_stored_underlying_ref_not_option_sequence(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    publisher, cycle = _cycle(tmp_path, fixture, books)
    producer = TrustedSyntheticProducer(publisher._fence)
    stale = books["decision"].available_ns - 10 * NS
    other_run = producer.underlying(
        sequence=1,
        available_ns=books["decision"].available_ns,
        run_id="zzz-run",
        clock_domain_id=fixture["request"].clock_domain,
        symbol="AAPL",
        bid="1.00",
        ask="1.10",
        bid_size=5,
        ask_size=5,
        source_ns=stale,
        request_ns=stale,
        receipt_ns=stale + 1,
        session_date="2026-12-16",
    )
    publisher.publish([other_run])
    replayed = run_research_cycle(publisher=publisher, replay_only=True)
    assert replayed.decision == cycle.decision
    assert replayed.fill == cycle.fill
    publisher.close()


def test_original_cycle_does_not_claim_independent_replay_fields(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    publisher, cycle = _cycle(tmp_path, fixture, books)
    assert cycle.replayed is False
    assert cycle.replay_fill is None
    assert cycle.replay_net_cost is None
    publisher.close()
    recovered = LocalParquetPublisher(
        tmp_path / "data",
        fence=make_fence(tmp_path / "catalog.json"),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    replayed = run_research_cycle(publisher=recovered, replay_only=True)
    assert replayed.replayed is True
    assert replayed.decision == cycle.decision
    assert replayed.fill == cycle.fill
    assert replayed.exit_fill == cycle.exit_fill
    assert replayed.net_cost == cycle.net_cost
    recovered.close()


def test_baselines_are_aligned_mark_errors_not_fabricated_pnl(tmp_path: Path) -> None:
    fixture = eligible_fixture()
    books = _causal_books(fixture)
    publisher, cycle = _cycle(tmp_path, fixture, books)
    assert cycle.net_cost is not None
    assert cycle.baseline_no_change_net is None
    assert cycle.baseline_drift_net is None
    assert cycle.forecast_error is None
    assert cycle.no_change_mark_error is None
    chronos = next(
        item
        for item in fixture["forecasts"]
        if item.model_name == "chronos-2"
        and item.horizon_seconds == cycle.decision.horizon_seconds
        and item.instrument_id == fixture["contract"].instrument_id
        and item.target_variable.value == "observed_mid_not_executable"
    )
    target = chronos.target_timestamp_ns
    clock = fixture["request"].clock_domain
    labeled = _book(
        instrument_id=fixture["contract"].instrument_id,
        bid="0.07",
        ask="0.09",
        request_ns=target,
        receipt_ns=target,
        available_ns=target,
        source_ns=target,
        quote_time_ns=target,
        clock_domain_id=clock,
    )
    publisher.close()
    labeled_dir = tmp_path / "labeled"
    labeled_dir.mkdir()
    publisher, labeled_cycle = _cycle(
        labeled_dir,
        fixture,
        books,
        extra_label_book=labeled,
        extra_label_underlying=_under(labeled, cutoff=target, clock=clock),
    )
    expected = ((labeled.bid + labeled.ask) / Decimal(2)) - Decimal(chronos.predicted_point)
    assert labeled_cycle.forecast_error == expected
    assert labeled_cycle.baseline_no_change_net is None
    assert labeled_cycle.current_iv_static_mark_error is not None
    assert labeled_cycle.current_iv_mark_error is None
    assert labeled_cycle.drift_mark_error is None
    publisher.close()
