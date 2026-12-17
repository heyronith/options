"""Phase 8 fixture owner: production forecast/pricing/score path and OMS recovery."""

from __future__ import annotations

import os
from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.core.clock import ReplayClock
from optionsbeta.execution.fixture_pipeline import (
    FixtureFrame,
    default_fixture_frame,
    synthetic_aapl_request,
    synthetic_book,
    synthetic_aapl_contract,
)
from optionsbeta.execution.owner import FixtureRuntimeOwner
from optionsbeta.execution.paper_loop import LoopTick, PaperLoop
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.strategy.engine import LATENCY_V1_NS
from optionsbeta.strategy.types import ComparisonMarks, DecisionKind, ResearchGates
from phase7_support import FEES, OPEN, clock, health, store

WEIGHTS = os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1"


def _owner(tmp_path: Path, *, paper: bool = True, shadow: bool = False, load_models: bool = False) -> FixtureRuntimeOwner:
    frame = default_fixture_frame()
    owner = FixtureRuntimeOwner(
        tmp_path / "ops.sqlite",
        fees=FEES,
        paper_submission_enabled=paper,
        shadow=shadow,
        clock=ReplayClock(frame.request.cutoff_ns),
        load_models=load_models,
        models_root=Path(__file__).resolve().parents[1],
    )
    owner.start()
    return owner


def _later_frame(*, cutoff_ns: int, ask: str, bid: str, request_id: str) -> FixtureFrame:
    request = synthetic_aapl_request(cutoff_ns=cutoff_ns, request_id=request_id)
    return FixtureFrame(
        request=request,
        contract=synthetic_aapl_contract(),
        option_book=synthetic_book(
            instrument_id="AAPL-OPT",
            available_ns=cutoff_ns,
            bid=bid,
            ask=ask,
        ),
        underlying_book=synthetic_book(
            instrument_id="AAPL",
            available_ns=cutoff_ns,
            bid="100.00",
            ask="100.05",
        ),
        observed_iv=__import__("decimal").Decimal("0.05"),
        synthetic=True,
    )


def test_owner_rejects_nonsynthetic_frames_before_journal(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    frame = default_fixture_frame()
    denied = FixtureFrame(
        request=frame.request.model_copy(update={"synthetic": False}),
        contract=frame.contract,
        option_book=frame.option_book,
        underlying_book=frame.underlying_book,
        observed_iv=frame.observed_iv,
        synthetic=False,
    )
    with pytest.raises(ValueError, match="nonsynthetic|synthetic"):
        owner.enqueue_frame(denied)
    assert owner.loop is not None
    assert owner.loop.runtime.orders.orders == {}
    owner.close()


def test_production_pipeline_scores_without_caller_marks(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=False, shadow=True, load_models=False)
    result = owner.ingest_default_frame()
    assert result.forecasts
    assert result.pricing_batch is not None
    assert result.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    assert result.decision.reasons
    assert owner.loop is not None
    with pytest.raises(RuntimeError, match="caller-supplied"):
        owner.loop.evaluate(
            LoopTick(
                clock=owner.sample_clock(),
                health=owner.current_health(),
                book=owner.last_frame.option_book if owner.last_frame else None,
                gates=ResearchGates(
                    forecast_batch_complete=True,
                    forecast_unexpired=True,
                    pricing_consumable=True,
                    diagnostic_pricing=False,
                    dividend_eligible=True,
                    observed_iv_present=True,
                    rate_assumption_version="synthetic-rate-v1",
                    risk_free_rate="0.04",
                    cost_assumption_version=FEES.version,
                    cash="100.00",
                    settled_cash="100.00",
                    open_positions=0,
                    daily_loss="0",
                    starting_equity="100.00",
                ),
                marks=(
                    ComparisonMarks(
                        instrument_id="AAPL-OPT",
                        horizon_seconds=60,
                        direct_chronos_observed_mid="0.05",
                        structural_crr_median_mark="0.05",
                    ),
                ),
            )
        )
    assert owner.latency.snapshot()["measured"] is True
    stages = owner.latency.snapshot()["stages"]
    assert "forecast" in stages
    assert "pricing" in stages
    assert "score" in stages
    assert "pipeline_total" in stages
    owner.close()


def test_risk_veto_and_shadow_do_not_submit_orders(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=False, shadow=True)
    owner.ingest_default_frame()
    started = owner.submit_command({"command_id": "start-shadow", "kind": "trading_start"})
    assert started.status in {"applied", "rejected"}
    owner.ingest_default_frame()
    assert owner.loop is not None
    assert owner.loop.runtime.orders.orders == {}
    owner.close()


def test_stale_book_vetoes_entries(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    frame = default_fixture_frame()
    stale = FixtureFrame(
        request=frame.request,
        contract=frame.contract,
        option_book=frame.option_book.model_copy(
            update={"request_ns": frame.request.cutoff_ns - 3_000_000_000, "observational_fresh": False}
        ),
        underlying_book=frame.underlying_book,
        observed_iv=frame.observed_iv,
        synthetic=True,
    )
    result = owner.enqueue_frame(stale)
    assert result.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    start = owner.submit_command({"command_id": "stale-start", "kind": "trading_start"})
    assert start.status == "rejected"
    owner.close()


def test_restart_recovery_preserves_runtime_balances(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True, shadow=False)
    owner.ingest_default_frame()
    cash = owner.loop.runtime.ledger.cash if owner.loop is not None else None
    owner.close()
    recovered = _owner(tmp_path, paper=True, shadow=False)
    assert recovered.loop is not None
    assert recovered.loop.runtime.ledger.cash == cash
    assert recovered.loop.runtime.reconciled is False or recovered.loop.runtime.ledger.cash == cash
    recovered.close()


def test_command_conflict_stale_start_and_emergency_priority(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    first = owner.submit_command(
        {
            "command_id": "cfg-1",
            "kind": "session_config",
            "expected_config_version": 1,
            "config": {"max_daily_loss": "4.00"},
        }
    )
    assert first.status == "applied"
    with pytest.raises(Exception, match="conflicting"):
        owner.submit_command(
            {
                "command_id": "cfg-1",
                "kind": "session_config",
                "expected_config_version": 1,
                "config": {"max_daily_loss": "3.00"},
            }
        )
    missing = owner.submit_command({"command_id": "cfg-missing", "kind": "session_config", "config": {"max_daily_loss": "4.00"}})
    assert missing.status == "rejected"
    stale_rev = owner.submit_command(
        {
            "command_id": "cfg-stale",
            "kind": "session_config",
            "expected_config_version": 1,
            "config": {"max_daily_loss": "3.50"},
        }
    )
    assert stale_rev.status == "rejected"
    emergency = owner.submit_command(
        {"command_id": "em-stale-rev", "kind": "emergency_stop", "expected_config_version": 1, "reason": "stale ui"}
    )
    assert emergency.status == "applied"
    owner.close()


def test_independent_clock_and_dashboard_isolation(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    before = owner.snapshot_version
    owner.advance_replay(default_fixture_frame().request.cutoff_ns + LATENCY_V1_NS + 3)
    assert owner.snapshot_version > before
    assert owner.loop is not None
    supervisor = owner.loop.runtime.supervisor.state
    snapshot = owner.copy_snapshot()
    assert snapshot is not None
    assert snapshot["engine_continues_without_dashboard"] is True
    assert owner.loop.runtime.supervisor.state is supervisor
    owner.close()


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_weighted_owner_can_auto_enter_exit_and_liquidate(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True, shadow=False, load_models=True)
    first = owner.ingest_default_frame()
    assert first.kronos is True
    assert first.chronos is True
    assert first.forecasts
    assert first.pricing_batch is not None
    start = owner.submit_command({"command_id": "start-weighted", "kind": "trading_start"})
    assert start.status == "applied"
    second = owner.ingest_default_frame()
    assert second.decision.policy_id == "research_paper_v1" or second.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    assert second.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE
    if second.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE:
        cutoff = default_fixture_frame().request.cutoff_ns
        fill_at = cutoff + LATENCY_V1_NS + 3
        owner.enqueue_frame(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="fill-1"))
        owner.advance_replay(fill_at + 1)
        assert owner.loop is not None
        qty = owner.loop.runtime.positions.open_quantity()
        assert qty == 1
        cash_after_entry = owner.loop.runtime.ledger.cash
        assert cash_after_entry == Decimal("95.99")
        exit_at = cutoff + 60_000_000_000
        owner.enqueue_frame(_later_frame(cutoff_ns=exit_at, ask="0.05", bid="0.03", request_id="exit-1"))
        sell_fill = exit_at + LATENCY_V1_NS + 3
        owner.enqueue_frame(_later_frame(cutoff_ns=sell_fill, ask="0.05", bid="0.03", request_id="exit-fill-1"))
        owner.advance_replay(sell_fill + 1)
        if owner.loop.runtime.positions.open_quantity() > 0:
            owner.submit_command({"command_id": "em-exit", "kind": "emergency_stop"})
            liq_at = sell_fill + LATENCY_V1_NS + 10
            owner.enqueue_frame(_later_frame(cutoff_ns=liq_at, ask="0.05", bid="0.03", request_id="liq-1"))
            owner.advance_replay(liq_at + LATENCY_V1_NS + 3)
        assert owner.loop.runtime.positions.open_quantity() == 0
        assert owner.loop.runtime.ledger.cash == Decimal("98.98")
        snapshot = owner.copy_snapshot()
        assert snapshot is not None
        assert snapshot["latency"]["measured"] is True
        assert snapshot["resources"]["pipeline_runs"] >= 2
    else:
        assert second.decision.reasons
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    owner.close()


def test_exclusive_runtime_ownership_and_forecast_reversal_unavailable(tmp_path: Path) -> None:
    opened = store(tmp_path)
    runtime = PaperRuntime(opened, fees=FEES, paper_submission_enabled=True, committed_runtime=True)
    loop = PaperLoop(runtime, fees=FEES)
    sample = clock(OPEN)
    loop.reconcile(sample, health(sample))
    with pytest.raises(RuntimeError, match="already owns"):
        PaperRuntime(opened, fees=FEES, paper_submission_enabled=True)
    assert loop.runtime.forecast_exit_evidence == "missing_later_complete_batch"
    reversal = next(item for item in loop.health.matrix() if item.field_id == "forecast.reversal")
    assert reversal.available is False
    loop.runtime.close()
    opened.close()
