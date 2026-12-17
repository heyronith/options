"""Phase 8 fixture owner: production forecast/pricing/score path and OMS recovery."""

from __future__ import annotations

import os
import threading
import time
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
from optionsbeta.execution.fixture_replay import replay_recorded_session
from optionsbeta.execution.owner import FixtureRuntimeOwner, production_storage_budgets
from optionsbeta.dashboard.commands import CommandRejected
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.execution.paper_loop import LoopTick, PaperLoop
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.strategy.engine import LATENCY_V1_NS
from optionsbeta.strategy.types import ComparisonMarks, DecisionKind, ResearchGates
from phase7_support import FEES, OPEN, clock, health, store

WEIGHTS = os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1"


class AdvancingSampleClock:
    """Injectable clock that advances on every utc/monotonic sample."""

    def __init__(self, start_utc_ns: int) -> None:
        self._utc_ns = start_utc_ns
        self._mono_ns = 1

    def utc_now_ns(self) -> int:
        self._utc_ns += 1
        return self._utc_ns

    def monotonic_ns(self) -> int:
        self._mono_ns += 1
        return self._mono_ns


class AlignedWallClock:
    """Wall-aligned clock starting at a fixture cutoff. Advances during compute."""

    def __init__(self, start_utc_ns: int) -> None:
        self._utc0 = start_utc_ns
        self._mono0 = time.monotonic_ns()

    def utc_now_ns(self) -> int:
        return self._utc0 + (time.monotonic_ns() - self._mono0)

    def monotonic_ns(self) -> int:
        return time.monotonic_ns()


def _owner(
    tmp_path: Path,
    *,
    paper: bool = True,
    shadow: bool = False,
    load_models: bool = False,
    clock=None,
    name: str = "ops.sqlite",
    storage_budgets: StorageBudgets | None = None,
) -> FixtureRuntimeOwner:
    frame = default_fixture_frame()
    owner = FixtureRuntimeOwner(
        tmp_path / name,
        fees=FEES,
        paper_submission_enabled=paper,
        shadow=shadow,
        clock=clock if clock is not None else ReplayClock(frame.request.cutoff_ns),
        load_models=load_models,
        models_root=Path(__file__).resolve().parents[1],
        storage_budgets=storage_budgets,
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


def test_newer_quote_is_not_overwritten_by_older_inference(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, clock=AlignedWallClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    owner.inference_delay_s = 0.4
    worker = threading.Thread(target=owner.ingest_default_frame)
    worker.start()
    time.sleep(0.1)
    newer = _later_frame(
        cutoff_ns=owner.sample_clock().utc_ns,
        ask="0.09",
        bid="0.08",
        request_id="newer-quote-1",
    )
    assert owner.admit_quote(newer) is True
    worker.join(timeout=10)
    assert owner.last_frame is not None
    assert format(owner.last_frame.option_book.bid, "f") == "0.08"
    assert format(owner.last_frame.option_book.ask, "f") == "0.09"
    assert owner.last_frame.request.request_id == "newer-quote-1"
    owner.close()


def test_queue_saturation_does_not_block_emergency(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, clock=AlignedWallClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    owner.inference_delay_s = 0.5
    worker = threading.Thread(target=owner.ingest_default_frame)
    worker.start()
    time.sleep(0.05)
    overflow = 0

    def _enqueue(index: int) -> None:
        nonlocal overflow
        try:
            owner.enqueue_frame(
                _later_frame(
                    cutoff_ns=frame.request.cutoff_ns + index + 1,
                    ask="0.04",
                    bid="0.01",
                    request_id=f"sat-{index}",
                ),
                timeout_s=20.0,
            )
        except Exception:
            overflow += 1

    threads = [threading.Thread(target=_enqueue, args=(index,)) for index in range(16)]
    for thread in threads:
        thread.start()
    time.sleep(0.05)
    started = time.monotonic()
    emergency = owner.submit_command({"command_id": "em-sat", "kind": "emergency_stop"})
    assert emergency.status == "applied"
    assert time.monotonic() - started < 2.0
    worker.join(timeout=10)
    for thread in threads:
        thread.join(timeout=10)
    owner.close()
    assert overflow >= 1


def test_command_recovery_is_tied_to_exact_effect(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    owner.command_fault = "after_intent"
    first = {
        "command_id": "cfg-a",
        "kind": "session_config",
        "expected_config_version": 1,
        "config": {"max_daily_loss": "3.00"},
    }
    with pytest.raises(Exception, match="fault after command identity"):
        owner.submit_command(first)
    owner.command_fault = None
    second = owner.submit_command(
        {
            "command_id": "cfg-b",
            "kind": "session_config",
            "expected_config_version": 1,
            "config": {"max_daily_loss": "4.00"},
        }
    )
    assert second.status == "applied"
    retry = owner.submit_command(first)
    assert retry.status == "rejected"
    assert owner.loop is not None
    assert format(owner.loop.runtime.config.max_daily_loss, "f") == "4.00"
    owner.close()


def test_concurrent_conflicting_command_id_and_durable_lookup(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    errors: list[str] = []
    results: list[str] = []

    def _submit(payload: dict[str, object]) -> None:
        try:
            result = owner.submit_command(payload)
            results.append(result.status)
        except Exception as exc:
            errors.append(str(exc))

    left = threading.Thread(
        target=_submit,
        args=({"command_id": "same-id", "kind": "trading_start"},),
    )
    right = threading.Thread(
        target=_submit,
        args=({"command_id": "same-id", "kind": "graceful_stop"},),
    )
    left.start()
    right.start()
    left.join(timeout=5)
    right.join(timeout=5)
    assert any("conflicting" in item for item in errors)
    owner.close()

    lookup = _owner(tmp_path, name="lookup.sqlite")
    lookup.ingest_default_frame()
    started = lookup.submit_command({"command_id": "start-lookup", "kind": "trading_start"})
    assert started.status == "applied"
    lookup.submit_command({"command_id": "grace-lookup", "kind": "graceful_stop"})
    lookup.commands._max_results = 1
    lookup.commands._results.clear()
    retry = lookup.submit_command({"command_id": "start-lookup", "kind": "trading_start"})
    assert retry.status == "applied"
    timed = None
    try:
        lookup.submit_command({"command_id": "timeout-1", "kind": "emergency_stop"}, timeout_s=0.0)
    except Exception as exc:
        timed = str(exc)
    retry_timeout = lookup.submit_command({"command_id": "timeout-1", "kind": "emergency_stop"})
    assert retry_timeout.status == "applied"
    _ = timed
    lookup.close()


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_weighted_delayed_worker_safety_exit_without_stale_buy(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(
        tmp_path,
        paper=True,
        shadow=False,
        load_models=True,
        clock=AlignedWallClock(frame.request.cutoff_ns),
    )
    first = owner.ingest_default_frame()
    assert first.kronos is True and first.chronos is True
    start = owner.submit_command({"command_id": "start-weighted-delay", "kind": "trading_start"})
    assert start.status == "applied"
    second = owner.ingest_default_frame()
    if second.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE:
        assert second.decision.reasons
        owner.close()
        return
    fill_at = owner.sample_clock().utc_ns + LATENCY_V1_NS + 3
    owner.enqueue_frame(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="fill-delay-1"))
    time.sleep((LATENCY_V1_NS + 20_000_000) / 1_000_000_000)
    assert owner.loop is not None
    assert owner.loop.runtime.positions.open_quantity() == 1
    owner.inference_delay_s = 0.6
    worker = threading.Thread(
        target=owner.enqueue_frame,
        args=(_later_frame(cutoff_ns=owner.sample_clock().utc_ns, ask="0.05", bid="0.03", request_id="slow-exit"),),
    )
    worker.start()
    time.sleep(0.15)
    overflow = 0

    def _saturate(index: int) -> None:
        nonlocal overflow
        try:
            owner.enqueue_frame(
                _later_frame(
                    cutoff_ns=owner.sample_clock().utc_ns + index + 1,
                    ask="0.05",
                    bid="0.03",
                    request_id=f"sat-delay-{index}",
                ),
                timeout_s=20.0,
            )
        except Exception:
            overflow += 1

    saturators = [threading.Thread(target=_saturate, args=(index,)) for index in range(16)]
    for thread in saturators:
        thread.start()
    time.sleep(0.05)
    ticks_before = owner.resource_stats()["clock_ticks"]
    newer = _later_frame(
        cutoff_ns=owner.sample_clock().utc_ns,
        ask="0.09",
        bid="0.08",
        request_id="newer-delay-quote",
    )
    assert owner.admit_quote(newer) is True
    started = time.monotonic()
    emergency = owner.submit_command({"command_id": "em-weighted-delay", "kind": "emergency_stop"})
    assert emergency.status == "applied"
    assert time.monotonic() - started < 2.0
    liq_at = owner.sample_clock().utc_ns
    owner.admit_quote(_later_frame(cutoff_ns=liq_at, ask="0.05", bid="0.03", request_id="liq-delay-1"))
    time.sleep((LATENCY_V1_NS + 40_000_000) / 1_000_000_000)
    assert owner.resource_stats()["inference_inflight"] is True or worker.is_alive()
    assert owner.loop.runtime.positions.open_quantity() == 0
    worker.join(timeout=15)
    for thread in saturators:
        thread.join(timeout=15)
    assert overflow >= 1
    assert owner.resource_stats()["clock_ticks"] > ticks_before
    sqlite_path = owner.sqlite_path
    cash = format(owner.loop.runtime.ledger.cash, "f")
    owner.close()
    replayed = replay_recorded_session(
        sqlite_path,
        fees=FEES,
        dest_sqlite=tmp_path / "weighted-replay.sqlite",
        load_models=True,
        paper_submission_enabled=True,
    )
    assert replayed["used_sidecar_frames"] is True
    assert replayed["quote_count"] >= 1
    assert replayed["cash"] == cash
    assert replayed["open_qty"] == 0
    assert replayed["fills"]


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


def test_production_storage_reserve_is_one_gib(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    assert owner.storage_budgets.free_space_reserve_bytes == 1_073_741_824
    assert production_storage_budgets(owner.config).free_space_reserve_bytes == 1_073_741_824
    injected = _owner(
        tmp_path,
        name="isolated.sqlite",
        storage_budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    assert injected.storage_budgets.free_space_reserve_bytes == 1
    owner.close()
    injected.close()


def test_system_clock_start_uses_same_paired_sample(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, clock=AdvancingSampleClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    started = owner.submit_command({"command_id": "start-advancing", "kind": "trading_start"})
    assert started.status == "applied"
    assert started.applied is not None
    assert started.applied["started"] is True
    owner.close()


def test_command_fault_after_effect_reconciles_without_false_applied(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    owner.command_fault = "after_effect"
    payload = {"command_id": "start-fault", "kind": "trading_start"}
    with pytest.raises(Exception, match="fault after command effect"):
        owner.submit_command(payload)
    assert owner.loop is not None
    assert owner.loop.runtime.started is True
    owner.close()
    recovered = _owner(tmp_path)
    retry = recovered.submit_command(payload)
    assert retry.status == "applied"
    assert recovered.loop is not None
    assert recovered.loop.runtime.started is True
    recovered.close()


def test_command_fault_after_intent_does_not_apply(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    owner.command_fault = "after_intent"
    payload = {"command_id": "start-intent", "kind": "trading_start"}
    with pytest.raises(Exception, match="fault after command identity"):
        owner.submit_command(payload)
    assert owner.loop is not None
    assert owner.loop.runtime.started is False
    owner.command_fault = None
    retry = owner.submit_command(payload)
    assert retry.status == "applied"
    owner.close()


def test_delayed_worker_keeps_clock_and_rejects_stale_admission(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=AlignedWallClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-delay", "kind": "trading_start"})
    assert start.status == "applied"
    owner.inference_delay_s = 2.2
    ticks_before = owner.resource_stats()["clock_ticks"]
    started = time.monotonic()
    worker = threading.Thread(target=owner.ingest_default_frame)
    worker.start()
    time.sleep(0.3)
    emergency = owner.submit_command({"command_id": "em-delay", "kind": "emergency_stop"})
    assert emergency.status == "applied"
    worker.join(timeout=10)
    assert worker.is_alive() is False
    assert time.monotonic() - started >= 2.0
    assert owner.resource_stats()["clock_ticks"] > ticks_before
    assert owner.last_pipeline is not None
    assert owner.last_pipeline.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    assert owner.loop is not None
    assert owner.loop.runtime.orders.orders == {}
    owner.close()


def test_exact_fixture_replay_identity(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True, shadow=False, name="source.sqlite")
    first = owner.ingest_default_frame()
    owner.submit_command({"command_id": "start-replay", "kind": "trading_start"})
    second = owner.ingest_default_frame()
    owner.advance_replay(default_fixture_frame().request.cutoff_ns + 1)
    assert owner.loop is not None
    source = {
        "first_kind": first.decision.kind.value,
        "second_kind": second.decision.kind.value,
        "instrument": second.decision.instrument_id,
        "quantity": second.decision.quantity,
        "cash": format(owner.loop.runtime.ledger.cash, "f"),
        "open_qty": owner.loop.runtime.positions.open_quantity(),
        "orders": sorted(owner.loop.runtime.orders.orders),
        "admit_refs": list(owner.admit_refs),
        "fee_version": FEES.version,
    }
    sqlite_path = owner.sqlite_path
    owner.close()
    replayed = replay_recorded_session(
        sqlite_path,
        fees=FEES,
        dest_sqlite=tmp_path / "replayed.sqlite",
        paper_submission_enabled=True,
    )
    assert replayed["used_sidecar_frames"] is True
    assert replayed["frame_count"] == 2
    assert replayed["quote_count"] >= 1
    assert replayed["decisions"][0]["kind"] == source["first_kind"]
    assert replayed["decisions"][1]["kind"] == source["second_kind"]
    assert replayed["decisions"][1]["instrument_id"] == source["instrument"]
    assert replayed["decisions"][1]["quantity"] == source["quantity"]
    assert replayed["cash"] == source["cash"]
    assert replayed["open_qty"] == source["open_qty"]
    assert replayed["orders"] == source["orders"]
    assert replayed["fee_version"] == source["fee_version"]
    assert source["admit_refs"]


def test_measured_monotonic_pipeline_and_queue_stats(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, clock=AlignedWallClock(frame.request.cutoff_ns))
    result = owner.ingest_default_frame()
    assert result.forecasts
    assert owner.latency.snapshot()["measured"] is True
    assert "pipeline_total" in owner.latency.snapshot()["stages"]
    stats = owner.resource_stats()
    assert stats["pipeline_runs"] >= 1
    assert stats["free_space_reserve_bytes"] == 1_073_741_824
    assert "command_queue" in stats
    assert "emergency_queue" in stats
    assert "journal_appends" in stats
    snapshot = owner.copy_snapshot()
    assert snapshot is not None
    admission = snapshot["admission"]
    assert admission["forecast_published_utc_ns"] is None or isinstance(admission["forecast_published_utc_ns"], int)
    if result.forecast_published_utc_ns is not None:
        assert snapshot["admission"]["forecast_publications_age_ns"] is not None
        assert snapshot["admission"]["forecast_publications_age_ns"] >= 0
    owner.close()


def test_model_health_blocks_buy_without_blocking_market_health(tmp_path: Path) -> None:
    owner = _owner(tmp_path, load_models=False)
    owner.ingest_default_frame()
    market = owner.current_health()
    entry = owner.health_for_sample(owner.sample_clock(), entry=True)
    assert market.ready is True
    assert entry.ready is False
    owner.close()
