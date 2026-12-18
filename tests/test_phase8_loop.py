"""Phase 8 fixture owner: production forecast/pricing/score path and OMS recovery."""

from __future__ import annotations

import json
import os
import sqlite3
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
from optionsbeta.execution.fixture_replay import load_recorded_events, reconstruct_frame, replay_recorded_session
from optionsbeta.execution.owner import FixtureRuntimeOwner, production_storage_budgets
from optionsbeta.dashboard.commands import CommandRejected
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.execution.paper_loop import LoopTick, PaperLoop
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.strategy.engine import LATENCY_V1_NS
from optionsbeta.strategy.engine import _research_contract
from optionsbeta.strategy.types import ComparisonMarks, DecisionKind, ResearchDecision, ResearchGates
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


def _clamp_unit_lot_paper_risk(owner: FixtureRuntimeOwner, *, command_id: str) -> None:
    """Lifecycle tests assert one-lot fills; clamp below the paper 50%/$50 default."""
    applied = owner.submit_command(
        {
            "command_id": command_id,
            "kind": "session_config",
            "expected_config_version": 1,
            "config": {
                "max_risk_per_trade": "5.00",
                "max_daily_loss": "5.00",
            },
        }
    )
    assert applied.status == "applied", applied.detail


def _fill_trace(runtime) -> list[dict[str, object]]:
    fills = []
    for order in runtime.orders.orders.values():
        for fill in order.fills:
            fills.append(
                {
                    "fill_id": fill.fill_id,
                    "order_id": fill.order_id,
                    "quantity": fill.quantity,
                    "price": format(fill.price, "f"),
                }
            )
    return sorted(fills, key=lambda item: str(item["fill_id"]))


def _later_frame(
    *,
    cutoff_ns: int,
    ask: str,
    bid: str,
    request_id: str,
    underlying_bid: str = "100.00",
    underlying_ask: str = "100.05",
    observed_iv: str = "0.05",
) -> FixtureFrame:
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
            bid=underlying_bid,
            ask=underlying_ask,
        ),
        observed_iv=__import__("decimal").Decimal(observed_iv),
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
    _clamp_unit_lot_paper_risk(owner, command_id="cfg-weighted-unit")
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
    assert retry.status != "applied"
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
        clock=ReplayClock(frame.request.cutoff_ns),
    )
    _clamp_unit_lot_paper_risk(owner, command_id="cfg-weighted-delay-unit")
    first = owner.enqueue_frame(
        _later_frame(cutoff_ns=frame.request.cutoff_ns, ask="0.04", bid="0.01", request_id="weighted-delay-first")
    )
    assert first.kronos is True and first.chronos is True
    start = owner.submit_command({"command_id": "start-weighted-delay", "kind": "trading_start"})
    assert start.status == "applied"
    second = owner.enqueue_frame(
        _later_frame(
            cutoff_ns=frame.request.cutoff_ns + 1,
            ask="0.04",
            bid="0.01",
            request_id="weighted-delay-second",
        )
    )
    assert second.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    owner.enqueue_frame(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="fill-delay-1"))
    owner.advance_replay(fill_at + 1)
    assert owner.loop is not None
    assert owner.loop.runtime.positions.open_quantity() == 1
    owner.inference_delay_s = 1.2
    worker = threading.Thread(
        target=owner.enqueue_frame,
        args=(_later_frame(cutoff_ns=fill_at + 2, ask="0.05", bid="0.03", request_id="slow-exit"),),
    )
    worker.start()
    time.sleep(0.15)
    overflow = 0

    def _saturate(index: int) -> None:
        nonlocal overflow
        try:
                owner.enqueue_frame(
                    _later_frame(
                        cutoff_ns=fill_at + 10 + index,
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
        cutoff_ns=fill_at + 40,
        ask="0.09",
        bid="0.08",
        request_id="newer-delay-quote",
    )
    assert owner.admit_quote(newer) is True
    newer_deadline = time.monotonic() + 1.0
    while time.monotonic() < newer_deadline:
        if owner.last_frame is not None and owner.last_frame.request.request_id == "newer-delay-quote":
            break
        time.sleep(0.01)
    assert owner.last_frame is not None
    assert owner.last_frame.request.request_id == "newer-delay-quote"
    started = time.monotonic()
    emergency = owner.submit_command({"command_id": "em-weighted-delay", "kind": "emergency_stop"})
    assert emergency.status == "applied"
    assert time.monotonic() - started < 2.0
    owner.advance_replay(fill_at + 40 + LATENCY_V1_NS + 3)
    liq_at = fill_at + 40 + LATENCY_V1_NS + 4
    assert owner.admit_quote(
        _later_frame(cutoff_ns=liq_at, ask="0.09", bid="0.08", request_id="liq-delay-1")
    ) is True
    owner.advance_replay(liq_at + 1)
    deadline = time.monotonic() + 0.6
    while time.monotonic() < deadline:
        applied = owner.last_frame is not None and owner.last_frame.request.request_id == "liq-delay-1"
        if applied and owner.loop.runtime.positions.open_quantity() == 0:
            break
        time.sleep(0.01)
    assert owner.resource_stats()["inference_inflight"] is True or worker.is_alive()
    assert owner.last_frame is not None
    assert owner.last_frame.request.request_id == "liq-delay-1"
    assert owner.loop.runtime.positions.open_quantity() == 0
    worker.join(timeout=15)
    for thread in saturators:
        thread.join(timeout=15)
    assert overflow >= 1
    assert owner.resource_stats()["clock_ticks"] > ticks_before
    sqlite_path = owner.sqlite_path
    source = {
        "cash": format(owner.loop.runtime.ledger.cash, "f"),
        "settled_cash": format(owner.loop.runtime.ledger.settled_cash, "f"),
        "open_qty": owner.loop.runtime.positions.open_quantity(),
        "orders": sorted(owner.loop.runtime.orders.orders),
        "fills": _fill_trace(owner.loop.runtime),
        "decisions": [
            json.loads(str(item["payload_json"]))
            for item in load_recorded_events(sqlite_path)
            if item["kind"] == "phase8_admit"
        ],
    }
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
    assert replayed["cash"] == source["cash"]
    assert replayed["settled_cash"] == source["settled_cash"]
    assert replayed["open_qty"] == source["open_qty"] == 0
    assert replayed["orders"] == source["orders"]
    assert replayed["fills"] == source["fills"]
    assert [item["kind"] for item in replayed["decisions"]] == [
        str(item["decision_kind"]) for item in source["decisions"]
    ]
    assert source["fills"]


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
    assert owner.recovery_required is True
    assert owner.command_unresolved is True
    assert owner.entry_invalid is True
    owner.close()
    recovered = _owner(tmp_path)
    assert recovered.command_unresolved is True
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
        "settled_cash": format(owner.loop.runtime.ledger.settled_cash, "f"),
        "reserved": format(owner.loop.runtime.ledger.reserved, "f"),
        "open_qty": owner.loop.runtime.positions.open_quantity(),
        "orders": sorted(owner.loop.runtime.orders.orders),
        "fills": _fill_trace(owner.loop.runtime),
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
    assert replayed["settled_cash"] == source["settled_cash"]
    assert replayed["reserved"] == source["reserved"]
    assert replayed["open_qty"] == source["open_qty"]
    assert replayed["orders"] == source["orders"]
    assert replayed["fills"] == source["fills"]
    assert replayed["fee_version"] == source["fee_version"]
    assert source["admit_refs"]
    assert replayed["fills"] == []
    events = load_recorded_events(sqlite_path)
    admits = [item for item in events if item["kind"] == "phase8_admit"]
    effects = [item for item in events if item["kind"] == "phase8_admit_effect"]
    assert len(admits) == len(effects) == 2


def test_backlog_frame_keeps_admission_generation_when_ask_unchanged(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=AlignedWallClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    owner.submit_command({"command_id": "start-gen", "kind": "trading_start"})
    owner.inference_delay_s = 0.45
    blocker = threading.Thread(
        target=owner.enqueue_frame,
        args=(_later_frame(cutoff_ns=owner.sample_clock().utc_ns, ask="0.04", bid="0.01", request_id="block-a"),),
    )
    blocker.start()
    time.sleep(0.1)
    stale = {}

    def _enqueue_old() -> None:
        stale["result"] = owner.enqueue_frame(
            _later_frame(
                cutoff_ns=owner.sample_clock().utc_ns,
                ask="0.04",
                bid="0.01",
                request_id="old-a",
                underlying_bid="100.00",
                observed_iv="0.05",
            ),
            timeout_s=15.0,
        )

    old = threading.Thread(target=_enqueue_old)
    old.start()
    time.sleep(0.05)
    newer = _later_frame(
        cutoff_ns=owner.sample_clock().utc_ns,
        ask="0.04",
        bid="0.01",
        request_id="new-b",
        underlying_bid="101.00",
        underlying_ask="101.05",
        observed_iv="0.20",
    )
    assert owner.admit_quote(newer) is True
    old.join(timeout=15)
    blocker.join(timeout=15)
    result = stale["result"]
    assert result.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    assert any("superseded" in reason for reason in result.decision.reasons)
    assert owner.last_frame is not None
    assert owner.last_frame.request.request_id == "new-b"
    assert format(owner.last_frame.underlying_book.bid, "f") == "101.00"
    assert format(owner.last_frame.observed_iv, "f") == "0.20"
    assert owner.loop is not None
    assert owner.loop.runtime.orders.orders == {}
    owner.close()


def test_overflow_invalidates_entry_until_fresh_generation(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, clock=AlignedWallClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    overflowed = 0
    saw_invalid = False

    def _flood(index: int) -> None:
        nonlocal overflowed, saw_invalid
        if not owner.admit_quote(
            _later_frame(
                cutoff_ns=owner.sample_clock().utc_ns + index + 1,
                ask="0.04",
                bid="0.01",
                request_id=f"flood-{index}",
            )
        ):
            overflowed += 1
            if owner.entry_invalid:
                saw_invalid = True

    threads = [threading.Thread(target=_flood, args=(index,)) for index in range(32)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)
    assert overflowed >= 1
    assert saw_invalid is True
    deadline = time.monotonic() + 2.0
    while owner.resource_stats()["quote_queue"] and time.monotonic() < deadline:
        time.sleep(0.01)
    recovered = owner.admit_quote(
        _later_frame(
            cutoff_ns=owner.sample_clock().utc_ns + 100,
            ask="0.04",
            bid="0.01",
            request_id="fresh-gen",
        )
    )
    assert recovered is True
    deadline = time.monotonic() + 2.0
    while owner.entry_invalid and time.monotonic() < deadline:
        time.sleep(0.01)
    assert owner.entry_invalid is False
    owner.close()


def test_continuous_quote_producers_do_not_block_deadline_or_stop(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, clock=AlignedWallClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    stop = threading.Event()

    def _produce() -> None:
        index = 0
        while not stop.is_set():
            owner.admit_quote(
                _later_frame(
                    cutoff_ns=owner.sample_clock().utc_ns + index + 1,
                    ask="0.04",
                    bid="0.01",
                    request_id=f"cont-{index}",
                )
            )
            index += 1
            time.sleep(0.001)

    producer = threading.Thread(target=_produce)
    producer.start()
    time.sleep(0.1)
    ticks_before = owner.resource_stats()["clock_ticks"]
    started = time.monotonic()
    emergency = owner.submit_command({"command_id": "em-cont", "kind": "emergency_stop"})
    elapsed = time.monotonic() - started
    stop.set()
    producer.join(timeout=5)
    assert emergency.status == "applied"
    assert elapsed < 2.0
    assert owner.resource_stats()["clock_ticks"] > ticks_before
    owner.close()


def test_plan_only_crash_does_not_reuse_stale_clock_or_claim_other_effect(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    owner.command_fault = "after_plan"
    first = {
        "command_id": "cfg-plan-a",
        "kind": "session_config",
        "expected_config_version": 1,
        "config": {"daily_net_realized_profit_target": "1.00"},
    }
    with pytest.raises(Exception, match="fault after command plan"):
        owner.submit_command(first)
    owner.command_fault = None
    second = owner.submit_command(
        {
            "command_id": "cfg-plan-b",
            "kind": "session_config",
            "expected_config_version": 1,
            "config": {"daily_net_realized_profit_target": "2.00"},
        }
    )
    assert second.status == "applied"
    retry = owner.submit_command(first)
    assert retry.status != "applied"
    assert owner.loop is not None
    assert format(owner.loop.runtime.config.daily_net_realized_profit_target, "f") == "2.00"
    owner.close()


def test_quote_persist_precedes_book_effect(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    before = owner.last_frame.request.request_id if owner.last_frame is not None else None
    owner.quote_fault = "after_persist"
    newer = _later_frame(
        cutoff_ns=default_fixture_frame().request.cutoff_ns + 5,
        ask="0.09",
        bid="0.08",
        request_id="quote-fault-1",
    )
    assert owner.admit_quote(newer) is True
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        events = load_recorded_events(owner.sqlite_path)
        if any(item["kind"] == "phase8_quote" and "quote-fault-1" in str(item["payload_json"]) for item in events):
            break
        time.sleep(0.01)
    events = load_recorded_events(owner.sqlite_path)
    assert any(
        item["kind"] == "phase8_quote" and "quote-fault-1" in str(item["payload_json"]) for item in events
    )
    assert owner.last_frame is not None
    assert owner.last_frame.request.request_id == before
    owner.close()


def test_tampered_sidecar_content_hash_fails_closed(tmp_path: Path) -> None:
    owner = _owner(tmp_path, name="tamper.sqlite")
    owner.ingest_default_frame()
    sqlite_path = owner.sqlite_path
    owner.close()
    events = load_recorded_events(sqlite_path)
    ref = next(json.loads(str(item["payload_json"])) for item in events if item["kind"] == "phase8_frame_ref")
    path = sqlite_path.with_suffix(".frames") / str(ref["file"])
    body = json.loads(path.read_text(encoding="utf-8"))
    body["observed_iv"] = "0.99"
    path.write_text(json.dumps(body), encoding="utf-8")
    with pytest.raises(ValueError, match="content hash"):
        reconstruct_frame(sqlite_path.with_suffix(".frames"), ref)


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


def _wait_applied(owner: FixtureRuntimeOwner, request_id: str, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if owner.last_frame is not None and owner.last_frame.request.request_id == request_id:
            return
        time.sleep(0.01)
    raise AssertionError(f"quote {request_id} was not applied")


def test_rejected_older_frame_does_not_take_current_generation(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=AlignedWallClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    newer = _later_frame(
        cutoff_ns=owner.sample_clock().utc_ns + 10,
        ask="0.04",
        bid="0.01",
        request_id="newer-keep",
        underlying_bid="101.00",
        underlying_ask="101.05",
        observed_iv="0.20",
    )
    assert owner.admit_quote(newer) is True
    _wait_applied(owner, "newer-keep")
    generation = owner.resource_stats()["admit_generation"]
    older = _later_frame(
        cutoff_ns=frame.request.cutoff_ns,
        ask="0.04",
        bid="0.01",
        request_id="older-reject",
        underlying_bid="99.00",
        observed_iv="0.40",
    )
    result = owner.enqueue_frame(older, timeout_s=10)
    assert result.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    retry = owner.enqueue_frame(older, timeout_s=10)
    assert retry.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    assert owner.resource_stats()["admit_generation"] == generation
    assert owner.last_frame is not None
    assert owner.last_frame.request.request_id == "newer-keep"
    assert format(owner.last_frame.underlying_book.bid, "f") == "101.00"
    owner.close()


def test_equal_time_conflicting_payload_is_rejected(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, clock=ReplayClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    generation = owner.resource_stats()["admit_generation"]
    conflict = FixtureFrame(
        request=frame.request,
        contract=frame.contract,
        option_book=frame.option_book,
        underlying_book=synthetic_book_from_owner(frame, bid="101.00", ask="101.05"),
        observed_iv=Decimal("0.40"),
        synthetic=True,
    )
    result = owner.enqueue_frame(conflict, timeout_s=10)
    assert result.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    assert "conflicting" in " ".join(result.decision.reasons)
    assert owner.resource_stats()["admit_generation"] == generation
    assert owner.last_frame is not None
    assert format(owner.last_frame.observed_iv, "f") == "0.05"
    owner.close()


def synthetic_book_from_owner(frame: FixtureFrame, *, bid: str, ask: str):
    from optionsbeta.execution.fixture_pipeline import synthetic_book

    return synthetic_book(
        instrument_id="AAPL",
        available_ns=frame.underlying_book.available_ns,
        bid=bid,
        ask=ask,
    )


def test_superseded_publication_does_not_ready_entry_health(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=AlignedWallClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    owner.submit_command({"command_id": "start-super-health", "kind": "trading_start"})
    owner.inference_delay_s = 0.4
    worker = threading.Thread(
        target=owner.enqueue_frame,
        args=(_later_frame(cutoff_ns=owner.sample_clock().utc_ns, ask="0.04", bid="0.01", request_id="slow-super"),),
    )
    worker.start()
    time.sleep(0.08)
    newer = _later_frame(
        cutoff_ns=owner.sample_clock().utc_ns + 5,
        ask="0.04",
        bid="0.01",
        request_id="newer-super",
        underlying_bid="101.00",
        observed_iv="0.25",
    )
    assert owner.admit_quote(newer) is True
    worker.join(timeout=10)
    entry = owner.health_for_sample(owner.sample_clock(), entry=True)
    assert entry.ready is False
    assert owner.publication_generation is None or owner.publication_generation != owner.resource_stats()["admit_generation"]
    assert owner.last_pipeline is not None
    assert owner.last_pipeline.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
    market = owner.current_health()
    assert market.ready is True or "model" not in " ".join(market.reasons)
    assert owner.loop is not None
    assert owner.loop.runtime.orders.orders == {}
    owner.close()


def test_existing_buy_with_superseded_model_does_not_admit_stale_entry(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-existing-buy", "kind": "trading_start"})
    assert start.status == "applied"
    assert owner.loop is not None and owner.last_frame is not None
    clock_sample = owner.sample_clock()
    runtime = owner.loop.runtime
    contract = _research_contract(owner.last_frame.contract, cutoff_ns=clock_sample.utc_ns)
    decision = ResearchDecision(
        kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
        instrument_id="AAPL-OPT",
        horizon_seconds=60,
        buy_limit=owner.last_frame.option_book.ask,
        valid_until_ns=clock_sample.utc_ns + 5_000_000_000,
        quantity=1,
        clock_domain_id=clock_sample.clock_domain_id,
    )
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    fill_frame = _later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="fill-existing-buy")

    def _open() -> None:
        runtime.try_entry(
            order_id="entry-existing-buy",
            clock=clock_sample,
            decision=decision,
            contract=contract,
            book=owner.last_frame.option_book,
            health=health(clock_sample, ready=True),
            cost_assumption_version=FEES.version,
        )

    owner.call_on_owner(_open)
    owner.enqueue_frame(fill_frame)
    owner.advance_replay(fill_at + 1)

    def _fill() -> None:
        fill_clock = owner.sample_clock()
        runtime.on_book(
            "entry-existing-buy",
            fill_frame.option_book,
            clock=fill_clock,
            health=health(fill_clock, ready=True),
        )

    owner.call_on_owner(_fill)
    assert runtime.positions.open_quantity() == 1
    before_orders = set(runtime.orders.orders)
    owner.inference_delay_s = 0.4
    worker = threading.Thread(
        target=owner.enqueue_frame,
        args=(_later_frame(cutoff_ns=fill_at + 2, ask="0.04", bid="0.01", request_id="slow-existing-buy"),),
    )
    worker.start()
    time.sleep(0.08)
    newer = _later_frame(
        cutoff_ns=fill_at + 8,
        ask="0.05",
        bid="0.03",
        request_id="newer-existing-buy",
        underlying_bid="101.00",
        underlying_ask="101.05",
        observed_iv="0.25",
    )
    assert owner.admit_quote(newer) is True
    worker.join(timeout=10)
    entry = owner.health_for_sample(owner.sample_clock(), entry=True)
    assert entry.ready is False
    market = owner.current_health()
    assert market.ready is True
    assert set(runtime.orders.orders) == before_orders or all(
        order.intent.side.value != "BUY" or order.order_id in before_orders for order in runtime.orders.orders.values()
    )
    owner.close()


def test_same_utc_adverse_quote_marks_before_risk_exit(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-same-utc", "kind": "trading_start"})
    assert start.status == "applied"
    assert owner.loop is not None and owner.last_frame is not None
    clock_sample = owner.sample_clock()
    runtime = owner.loop.runtime
    contract = _research_contract(owner.last_frame.contract, cutoff_ns=clock_sample.utc_ns)
    decision = ResearchDecision(
        kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
        instrument_id="AAPL-OPT",
        horizon_seconds=60,
        buy_limit=owner.last_frame.option_book.ask,
        valid_until_ns=clock_sample.utc_ns + 5_000_000_000,
        quantity=1,
        clock_domain_id=clock_sample.clock_domain_id,
    )
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    fill_frame = _later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="fill-same-utc")

    def _open() -> None:
        ready = health(clock_sample, ready=True)
        runtime.try_entry(
            order_id="entry-same-utc",
            clock=clock_sample,
            decision=decision,
            contract=contract,
            book=owner.last_frame.option_book,
            health=ready,
            cost_assumption_version=FEES.version,
        )

    owner.call_on_owner(_open)
    owner.enqueue_frame(fill_frame)
    owner.advance_replay(fill_at + 1)

    def _fill() -> None:
        fill_clock = owner.sample_clock()
        runtime.on_book(
            "entry-same-utc",
            fill_frame.option_book,
            clock=fill_clock,
            health=health(fill_clock, ready=True),
        )

    owner.call_on_owner(_fill)
    assert runtime.positions.open_quantity() == 1
    assert not any(order.machine.working and not order.machine.terminal for order in runtime.orders.orders.values())
    owner.submit_command(
        {
            "command_id": "cfg-same-utc",
            "kind": "session_config",
            "expected_config_version": runtime.config.version,
            "config": {"max_daily_loss": "0.50"},
        }
    )
    before_loss = runtime.ledger.daily_loss
    adverse = _later_frame(
        cutoff_ns=owner.sample_clock().utc_ns,
        ask="0.04",
        bid="0.01",
        request_id="adverse-same-utc",
    )
    owner.enqueue_frame(adverse)
    assert runtime.ledger.daily_loss > before_loss or runtime.mark_available
    assert runtime.ledger.unrealized_pnl < 0
    owner.close()


def test_crash_after_mutation_before_bind_is_indeterminate(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    owner.command_fault = "after_mutation"
    payload = {
        "command_id": "cfg-mut",
        "kind": "session_config",
        "expected_config_version": 1,
        "config": {"daily_net_realized_profit_target": "1.25"},
    }
    result = owner.submit_command(payload)
    assert result.status == "indeterminate"
    assert owner.loop is not None
    assert format(owner.loop.runtime.config.daily_net_realized_profit_target, "f") == "1.25"
    assert owner.recovery_required is True
    assert owner.command_unresolved is True
    assert owner.entry_invalid is True
    owner.close()
    recovered = _owner(tmp_path)
    assert recovered.command_unresolved is True
    assert recovered.entry_invalid is True
    assert recovered.recovery_required is True
    retry = recovered.submit_command(payload)
    assert retry.status == "indeterminate"
    other = recovered.submit_command(
        {
            "command_id": "cfg-mut-b",
            "kind": "session_config",
            "expected_config_version": recovered.loop.runtime.config.version if recovered.loop else 2,
            "config": {"daily_net_realized_profit_target": "2.50"},
        }
    )
    assert other.status == "applied"
    again = recovered.submit_command(payload)
    assert again.status == "indeterminate"
    recovered.close()


def test_second_start_does_not_claim_applied_when_already_started(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    owner.ingest_default_frame()
    first = owner.submit_command({"command_id": "start-one", "kind": "trading_start"})
    assert first.status == "applied"
    second = owner.submit_command({"command_id": "start-two", "kind": "trading_start"})
    assert second.status != "applied"
    owner.close()


def test_same_utc_distinct_controls_do_not_share_effect(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, clock=ReplayClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-same-clock", "kind": "trading_start"})
    assert start.status == "applied"
    stop = owner.submit_command({"command_id": "grace-same-clock", "kind": "graceful_stop", "reason": "same utc"})
    assert stop.status == "applied"
    retry_start = owner.submit_command({"command_id": "start-same-clock", "kind": "trading_start"})
    assert retry_start.status == "applied"
    retry_stop = owner.submit_command({"command_id": "grace-same-clock", "kind": "graceful_stop", "reason": "same utc"})
    assert retry_stop.status == "applied"
    owner.close()


def test_reopen_restores_capture_seq_then_appends(tmp_path: Path) -> None:
    owner = _owner(tmp_path, name="reopen.sqlite")
    owner.ingest_default_frame()
    first_seq = owner.capture_seq
    owner.close()
    recovered = _owner(tmp_path, name="reopen.sqlite")
    assert recovered.capture_seq >= first_seq
    recovered.ingest_default_frame()
    later = _later_frame(
        cutoff_ns=default_fixture_frame().request.cutoff_ns + 20,
        ask="0.04",
        bid="0.01",
        request_id="after-reopen",
    )
    recovered.enqueue_frame(later)
    assert recovered.capture_seq > first_seq
    sqlite_path = recovered.sqlite_path
    recovered.close()
    events = load_recorded_events(sqlite_path)
    refs = [item["event_key"] for item in events if item["kind"] == "phase8_frame_ref"]
    assert len(refs) == len(set(refs))
    replayed = replay_recorded_session(sqlite_path, fees=FEES, dest_sqlite=tmp_path / "reopen-dest.sqlite")
    assert replayed["used_sidecar_frames"] is True
    assert replayed["frame_count"] == len(refs)
    assert replayed["decisions"]


def test_replay_rejects_tampered_fee_ref_and_incomplete_capture(tmp_path: Path) -> None:
    owner = _owner(tmp_path, name="fee-replay.sqlite")
    owner.ingest_default_frame()
    sqlite_path = owner.sqlite_path
    owner.close()
    events = load_recorded_events(sqlite_path)
    ref = next(json.loads(str(item["payload_json"])) for item in events if item["kind"] == "phase8_frame_ref")
    bad = dict(ref)
    bad["fee_version"] = "tampered-fee"
    with pytest.raises(ValueError, match="fee"):
        reconstruct_frame(sqlite_path.with_suffix(".frames"), bad)
    other_fees = FEES.__class__(
        version="other-fee-v1",
        per_contract_open="0.01",
        per_contract_close="0.01",
        synthetic=True,
    )
    with pytest.raises(ValueError, match="fee version"):
        replay_recorded_session(sqlite_path, fees=other_fees, dest_sqlite=tmp_path / "fee-dest.sqlite")
    faulted = _owner(tmp_path, name="incomplete.sqlite")
    faulted.ingest_default_frame()
    faulted.quote_fault = "after_persist"
    assert faulted.admit_quote(
        _later_frame(
            cutoff_ns=default_fixture_frame().request.cutoff_ns + 8,
            ask="0.09",
            bid="0.08",
            request_id="incomplete-quote",
        )
    )
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        recorded = load_recorded_events(faulted.sqlite_path)
        if any(item["kind"] == "phase8_quote" and "incomplete-quote" in str(item["payload_json"]) for item in recorded):
            break
        time.sleep(0.01)
    incomplete_path = faulted.sqlite_path
    faulted.close()
    with pytest.raises(ValueError, match="acknowledgement|admission|incomplete"):
        replay_recorded_session(incomplete_path, fees=FEES, dest_sqlite=tmp_path / "incomplete-dest.sqlite")


def test_storage_io_failure_halts_entries_and_keeps_stop(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(
        tmp_path,
        paper=True,
        shadow=False,
        clock=ReplayClock(frame.request.cutoff_ns),
        storage_budgets=StorageBudgets(free_space_reserve_bytes=1, staging_max_bytes=1_000_000),
    )
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-io", "kind": "trading_start"})
    assert start.status == "applied"
    assert owner.loop is not None and owner.last_frame is not None
    clock_sample = owner.sample_clock()
    runtime = owner.loop.runtime
    contract = _research_contract(owner.last_frame.contract, cutoff_ns=clock_sample.utc_ns)
    decision = ResearchDecision(
        kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
        instrument_id="AAPL-OPT",
        horizon_seconds=60,
        buy_limit=owner.last_frame.option_book.ask,
        valid_until_ns=clock_sample.utc_ns + 5_000_000_000,
        quantity=1,
        clock_domain_id=clock_sample.clock_domain_id,
    )
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    fill_frame = _later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="fill-io")

    def _open() -> None:
        runtime.try_entry(
            order_id="entry-io",
            clock=clock_sample,
            decision=decision,
            contract=contract,
            book=owner.last_frame.option_book,
            health=health(clock_sample, ready=True),
            cost_assumption_version=FEES.version,
        )

    owner.call_on_owner(_open)
    owner.enqueue_frame(fill_frame)
    owner.advance_replay(fill_at + 1)

    def _fill() -> None:
        fill_clock = owner.sample_clock()
        runtime.on_book(
            "entry-io",
            fill_frame.option_book,
            clock=fill_clock,
            health=health(fill_clock, ready=True),
        )

    owner.call_on_owner(_fill)
    assert runtime.positions.open_quantity() == 1
    owner.storage_fault = "sidecar_io"
    denied = False
    try:
        owner.enqueue_frame(
            _later_frame(
                cutoff_ns=fill_at + 20,
                ask="0.04",
                bid="0.01",
                request_id="io-fail",
            ),
            timeout_s=5,
        )
    except Exception:
        denied = True
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and not owner.entry_invalid:
        time.sleep(0.01)
    emergency = owner.submit_command({"command_id": "em-io", "kind": "emergency_stop"})
    assert emergency.status == "applied"
    assert owner.entry_invalid is True or denied
    assert runtime.emergency_latched is True
    assert runtime.positions.open_quantity() in {0, 1}
    owner.close()
    assert owner.writer_terminated() is True


def test_interrupted_admission_replay_fails_closed(tmp_path: Path) -> None:
    owner = _owner(tmp_path, name="admit-fault.sqlite")
    owner.admission_fault = "after_admit"
    try:
        owner.ingest_default_frame()
    except Exception:
        pass
    sqlite_path = owner.sqlite_path
    try:
        owner.close()
    except Exception:
        pass
    events = load_recorded_events(sqlite_path)
    assert any(item["kind"] == "phase8_admit" for item in events)
    effects = [item for item in events if item["kind"] == "phase8_admit_effect"]
    assert effects == [] or all(
        json.loads(str(item["payload_json"])).get("order_state") == "indeterminate" for item in effects
    )
    with pytest.raises((ValueError, RuntimeError), match="acknowledgement|execution|incomplete|admission|indeterminate"):
        replay_recorded_session(sqlite_path, fees=FEES, dest_sqlite=tmp_path / "admit-dest.sqlite")


def _wait_request(owner: FixtureRuntimeOwner, request_id: str, *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if owner.last_frame is not None and owner.last_frame.request.request_id == request_id:
            return
        time.sleep(0.01)
    raise AssertionError(f"quote {request_id} was not applied")


def _submit_pending_buy(owner: FixtureRuntimeOwner, *, order_id: str) -> Decimal:
    assert owner.loop is not None and owner.last_frame is not None
    clock_sample = owner.sample_clock()
    runtime = owner.loop.runtime
    contract = _research_contract(owner.last_frame.contract, cutoff_ns=clock_sample.utc_ns)
    decision = ResearchDecision(
        kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
        instrument_id="AAPL-OPT",
        horizon_seconds=60,
        buy_limit=owner.last_frame.option_book.ask,
        valid_until_ns=clock_sample.utc_ns + 5_000_000_000,
        quantity=1,
        clock_domain_id=clock_sample.clock_domain_id,
    )

    def _open() -> None:
        runtime.try_entry(
            order_id=order_id,
            clock=clock_sample,
            decision=decision,
            contract=contract,
            book=owner.last_frame.option_book,
            health=health(clock_sample, ready=True),
            cost_assumption_version=FEES.version,
        )

    owner.call_on_owner(_open)
    order = runtime.orders.orders[order_id]
    assert order.fills == []
    assert runtime.ledger.reserved > 0
    return runtime.ledger.reserved


def _assert_recovered_pending_buy_does_not_fill(
    owner: FixtureRuntimeOwner,
    *,
    order_id: str,
    reserved: Decimal,
) -> None:
    cutoff = owner.sample_clock().utc_ns + 25
    if owner.last_frame is not None:
        cutoff = max(cutoff, owner.last_frame.request.cutoff_ns + 25)
    first = owner.enqueue_frame(
        _later_frame(cutoff_ns=cutoff, ask="0.04", bid="0.01", request_id=f"recover-a-{owner.owner_epoch}-{cutoff}")
    )
    started = owner.submit_command({"command_id": f"start-{owner.owner_epoch}-{cutoff}", "kind": "trading_start"})
    assert started.status in {"applied", "rejected", "indeterminate"}
    owner.enqueue_frame(
        _later_frame(
            cutoff_ns=cutoff + 5,
            ask="0.04",
            bid="0.01",
            request_id=f"recover-b-{owner.owner_epoch}-{cutoff}",
        )
    )
    assert first.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE or owner.recovery_required
    assert owner.loop is not None
    buys = [order for order in owner.loop.runtime.orders.orders.values() if order.intent.side.value == "BUY"]
    assert [order.order_id for order in buys] == [order_id]
    assert owner.loop.runtime.orders.orders[order_id].fills == []
    assert owner.loop.runtime.positions.open_quantity() == 0
    assert owner.loop.runtime.ledger.reserved == reserved
    assert owner.recovery_required is True
    assert owner.entry_invalid is True


def _assert_no_new_buy(owner: FixtureRuntimeOwner) -> None:
    cutoff = owner.sample_clock().utc_ns + 25
    if owner.last_frame is not None:
        cutoff = max(cutoff, owner.last_frame.request.cutoff_ns + 25)
    first = owner.enqueue_frame(
        _later_frame(cutoff_ns=cutoff, ask="0.04", bid="0.01", request_id=f"recover-a-{owner.owner_epoch}-{cutoff}")
    )
    started = owner.submit_command({"command_id": f"start-{owner.owner_epoch}-{cutoff}", "kind": "trading_start"})
    assert started.status in {"applied", "rejected", "indeterminate"}
    owner.enqueue_frame(
        _later_frame(
            cutoff_ns=cutoff + 5,
            ask="0.04",
            bid="0.01",
            request_id=f"recover-b-{owner.owner_epoch}-{cutoff}",
        )
    )
    assert first.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE or owner.recovery_required
    assert owner.loop is not None
    buys = [order for order in owner.loop.runtime.orders.orders.values() if order.intent.side.value == "BUY"]
    assert buys == []
    assert owner.loop.runtime.positions.open_quantity() == 0
    assert owner.loop.runtime.ledger.reserved == Decimal("0")
    assert owner.recovery_required is True
    assert owner.entry_invalid is True


def test_fault_continuation_does_not_fill_working_buy(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-fault-buy", "kind": "trading_start"})
    assert start.status == "applied"
    reserved = _submit_pending_buy(owner, order_id="entry-fault-buy")
    owner.call_on_owner(lambda: owner.halt_new_entries("injected recovery halt"))
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    assert owner.admit_quote(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="fault-buy-quote")) is True
    _wait_request(owner, "fault-buy-quote")
    owner.advance_replay(fill_at + 1)
    market = owner.health_for_sample(owner.sample_clock())
    entry = owner.health_for_sample(owner.sample_clock(), entry=True)
    assert market.ready is True
    assert entry.ready is False
    owner.call_on_owner(owner._continue_risk_after_fault)
    assert owner.loop is not None
    order = owner.loop.runtime.orders.orders["entry-fault-buy"]
    assert order.fills == []
    assert owner.loop.runtime.positions.open_quantity() == 0
    assert owner.loop.runtime.ledger.reserved == reserved
    owner.close()


def test_fault_continuation_still_liquidates_acquired_exposure(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns))
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-fault-sell", "kind": "trading_start"})
    assert start.status == "applied"
    _submit_pending_buy(owner, order_id="entry-fault-sell")
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    fill_frame = _later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="fill-fault-sell")
    owner.enqueue_frame(fill_frame)
    owner.advance_replay(fill_at + 1)

    def _fill() -> None:
        assert owner.loop is not None
        fill_clock = owner.sample_clock()
        owner.loop.runtime.on_book(
            "entry-fault-sell",
            fill_frame.option_book,
            clock=fill_clock,
            health=health(fill_clock, ready=True),
        )

    owner.call_on_owner(_fill)
    assert owner.loop is not None
    assert owner.loop.runtime.positions.open_quantity() == 1
    owner.call_on_owner(lambda: owner.halt_new_entries("injected recovery halt"))
    emergency = owner.submit_command({"command_id": "em-fault-sell", "kind": "emergency_stop"})
    assert emergency.status == "applied"
    liq_at = fill_at + LATENCY_V1_NS + 10
    assert owner.admit_quote(_later_frame(cutoff_ns=liq_at, ask="0.05", bid="0.03", request_id="liq-fault-sell")) is True
    _wait_request(owner, "liq-fault-sell")
    owner.advance_replay(liq_at + 1)
    owner.call_on_owner(owner._continue_risk_after_fault)
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline and owner.loop.runtime.positions.open_quantity() > 0:
        owner.call_on_owner(owner._continue_risk_after_fault)
        time.sleep(0.01)
    assert owner.loop.runtime.positions.open_quantity() == 0
    owner.close()


def test_command_mutation_fault_halts_while_owner_running(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns), name="mut-run.sqlite")
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-mut-run", "kind": "trading_start"})
    assert start.status == "applied"
    reserved = _submit_pending_buy(owner, order_id="entry-mut-run")
    owner.command_fault = "after_mutation"
    result = owner.submit_command(
        {
            "command_id": "cfg-mut-run",
            "kind": "session_config",
            "expected_config_version": 1,
            "config": {"daily_net_realized_profit_target": "1.25"},
        }
    )
    assert result.status == "indeterminate"
    assert owner.recovery_required is True
    assert owner.command_unresolved is True
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    assert owner.admit_quote(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="mut-run-quote")) is True
    _wait_request(owner, "mut-run-quote")
    owner.advance_replay(fill_at + 1)
    owner.call_on_owner(owner._continue_risk_after_fault)
    assert owner.loop is not None
    assert owner.loop.runtime.orders.orders["entry-mut-run"].fills == []
    assert owner.loop.runtime.positions.open_quantity() == 0
    assert owner.loop.runtime.ledger.reserved == reserved
    owner.close()


def test_second_restart_keeps_indeterminate_and_storage_halt(tmp_path: Path) -> None:
    owner = _owner(tmp_path, name="restart-mut.sqlite")
    owner.ingest_default_frame()
    owner.command_fault = "after_mutation"
    payload = {
        "command_id": "cfg-restart-mut",
        "kind": "session_config",
        "expected_config_version": 1,
        "config": {"daily_net_realized_profit_target": "1.25"},
    }
    result = owner.submit_command(payload)
    assert result.status == "indeterminate"
    owner.close()
    first = _owner(tmp_path, name="restart-mut.sqlite")
    assert first.recovery_required is True
    _assert_no_new_buy(first)
    first.close()
    second = _owner(tmp_path, name="restart-mut.sqlite")
    assert second.recovery_required is True
    assert second.command_unresolved is True
    _assert_no_new_buy(second)
    later_cutoff = second.sample_clock().utc_ns + 40
    if second.last_frame is not None:
        later_cutoff = max(later_cutoff, second.last_frame.request.cutoff_ns + 8)
    later = _later_frame(
        cutoff_ns=later_cutoff,
        ask="0.04",
        bid="0.01",
        request_id="after-second-restart",
    )
    assert second.admit_quote(later) is True
    _wait_request(second, "after-second-restart")
    assert second.recovery_required is True
    _assert_no_new_buy(second)
    second.close()

    halted = _owner(tmp_path, paper=True, shadow=False, name="restart-io.sqlite")
    halted.ingest_default_frame()
    halted.storage_fault = "sidecar_io"
    try:
        halted.enqueue_frame(
            _later_frame(
                cutoff_ns=default_fixture_frame().request.cutoff_ns + 8,
                ask="0.04",
                bid="0.01",
                request_id="io-restart",
            ),
            timeout_s=5,
        )
    except Exception:
        pass
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and not halted.recovery_required:
        time.sleep(0.01)
    assert halted.recovery_required is True
    halted.close()
    io_first = _owner(tmp_path, name="restart-io.sqlite")
    assert io_first.recovery_required is True
    io_first.close()
    io_second = _owner(tmp_path, name="restart-io.sqlite")
    assert io_second.recovery_required is True
    _assert_no_new_buy(io_second)
    io_second.close()


def test_unacknowledged_quote_restart_blocks_new_buy(tmp_path: Path) -> None:
    owner = _owner(tmp_path, name="unacked.sqlite")
    owner.ingest_default_frame()
    owner.quote_fault = "after_persist"
    assert owner.admit_quote(
        _later_frame(
            cutoff_ns=default_fixture_frame().request.cutoff_ns + 8,
            ask="0.09",
            bid="0.08",
            request_id="unacked-quote",
        )
    )
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        recorded = load_recorded_events(owner.sqlite_path)
        if any(item["kind"] == "phase8_quote" and "unacked-quote" in str(item["payload_json"]) for item in recorded):
            break
        time.sleep(0.01)
    owner.close()
    recovered = _owner(tmp_path, name="unacked.sqlite")
    assert recovered.recovery_required is True
    assert recovered.command_unresolved is True
    later = _later_frame(
        cutoff_ns=recovered.sample_clock().utc_ns + 16,
        ask="0.04",
        bid="0.01",
        request_id="after-unacked",
    )
    assert recovered.admit_quote(later) is True
    _wait_request(recovered, "after-unacked")
    assert recovered.recovery_required is True
    _assert_no_new_buy(recovered)
    recovered.close()


def test_clock_journal_failure_vetoes_working_buy_and_latches_restart(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns), name="clock-buy.sqlite")
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-clock-buy", "kind": "trading_start"})
    assert start.status == "applied"
    reserved = _submit_pending_buy(owner, order_id="entry-clock-buy")
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    assert owner.admit_quote(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="clock-buy-quote")) is True
    _wait_request(owner, "clock-buy-quote")

    owner.call_on_owner(lambda: setattr(owner, "journal_fault", "phase8_clock"))
    with pytest.raises(Exception, match="journal write failure|clock"):
        owner.advance_replay(fill_at + 1)
    assert owner._thread is not None and owner._thread.is_alive()
    assert owner.recovery_required is True
    assert owner.entry_invalid is True
    owner.call_on_owner(owner._continue_risk_after_fault)
    assert owner.loop is not None
    assert owner.loop.runtime.orders.orders["entry-clock-buy"].fills == []
    assert owner.loop.runtime.positions.open_quantity() == 0
    assert owner.loop.runtime.ledger.reserved == reserved
    sqlite_path = owner.sqlite_path
    owner.close()
    recovered = _owner(tmp_path, name="clock-buy.sqlite", clock=ReplayClock(fill_at + 8))
    assert recovered.recovery_required is True
    _assert_recovered_pending_buy_does_not_fill(recovered, order_id="entry-clock-buy", reserved=reserved)
    recovered.close()
    events = load_recorded_events(sqlite_path)
    assert any(item["kind"] == "phase8_halt" for item in events)


def test_clock_journal_failure_still_liquidates_acquired_exposure(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns), name="clock-sell.sqlite")
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-clock-sell", "kind": "trading_start"})
    assert start.status == "applied"
    _submit_pending_buy(owner, order_id="entry-clock-sell")
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    fill_frame = _later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="fill-clock-sell")
    owner.enqueue_frame(fill_frame)
    owner.advance_replay(fill_at + 1)

    def _fill() -> None:
        assert owner.loop is not None
        fill_clock = owner.sample_clock()
        owner.loop.runtime.on_book(
            "entry-clock-sell",
            fill_frame.option_book,
            clock=fill_clock,
            health=health(fill_clock, ready=True),
        )

    owner.call_on_owner(_fill)
    assert owner.loop is not None
    assert owner.loop.runtime.positions.open_quantity() == 1
    emergency = owner.submit_command({"command_id": "em-clock-sell", "kind": "emergency_stop"})
    assert emergency.status == "applied"
    liq_at = fill_at + LATENCY_V1_NS + 10
    assert owner.admit_quote(_later_frame(cutoff_ns=liq_at, ask="0.05", bid="0.03", request_id="liq-clock-sell")) is True
    _wait_request(owner, "liq-clock-sell")

    owner.call_on_owner(lambda: setattr(owner, "journal_fault", "phase8_clock"))
    with pytest.raises(Exception):
        owner.advance_replay(liq_at + 1)
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline and owner.loop.runtime.positions.open_quantity() > 0:
        owner.call_on_owner(owner._continue_risk_after_fault)
        time.sleep(0.01)
    assert owner.recovery_required is True
    assert owner.loop.runtime.positions.open_quantity() == 0
    owner.close()


def test_clock_ack_failure_vetoes_working_buy_while_owner_running(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns), name="clock-ack.sqlite")
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-clock-ack", "kind": "trading_start"})
    assert start.status == "applied"
    reserved = _submit_pending_buy(owner, order_id="entry-clock-ack")
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    assert owner.admit_quote(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="clock-ack-quote")) is True
    _wait_request(owner, "clock-ack-quote")
    owner.call_on_owner(lambda: setattr(owner, "journal_fault", "phase8_clock_applied"))
    owner.advance_replay(fill_at + 1)
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline and not owner.recovery_required:
        time.sleep(0.01)
    assert owner._thread is not None and owner._thread.is_alive()
    assert owner.recovery_required is True
    assert owner.journal_fault is None
    owner.call_on_owner(owner._continue_risk_after_fault)
    assert owner.loop is not None
    assert owner.loop.runtime.orders.orders["entry-clock-ack"].fills == []
    assert owner.loop.runtime.ledger.reserved == reserved
    owner.close()
    recovered = _owner(tmp_path, name="clock-ack.sqlite", clock=ReplayClock(fill_at + 8))
    assert recovered.recovery_required is True
    _assert_recovered_pending_buy_does_not_fill(recovered, order_id="entry-clock-ack", reserved=reserved)
    recovered.close()


def test_admission_faults_halt_running_owner_and_block_buy_fill(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns), name="admit-run.sqlite")
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-admit-run", "kind": "trading_start"})
    assert start.status == "applied"
    reserved = _submit_pending_buy(owner, order_id="entry-admit-run")
    owner.admission_fault = "after_admit"
    try:
        owner.enqueue_frame(
            _later_frame(
                cutoff_ns=owner.sample_clock().utc_ns + 8,
                ask="0.04",
                bid="0.01",
                request_id="admit-run-frame",
            ),
            timeout_s=8,
        )
    except Exception:
        pass
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and not owner.recovery_required:
        time.sleep(0.01)
    assert owner._thread is not None and owner._thread.is_alive()
    assert owner.recovery_required is True
    fill_at = max(frame.request.cutoff_ns + LATENCY_V1_NS + 3, owner.sample_clock().utc_ns)
    assert owner.admit_quote(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="admit-run-quote")) is True
    _wait_request(owner, "admit-run-quote")
    owner.advance_replay(fill_at + 1)
    owner.call_on_owner(owner._continue_risk_after_fault)
    assert owner.loop is not None
    assert owner.loop.runtime.orders.orders["entry-admit-run"].fills == []
    assert owner.loop.runtime.ledger.reserved == reserved
    owner.close()
    recovered = _owner(tmp_path, name="admit-run.sqlite")
    assert recovered.recovery_required is True
    _assert_recovered_pending_buy_does_not_fill(recovered, order_id="entry-admit-run", reserved=reserved)
    recovered.close()

    submitted = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns), name="submit-run.sqlite")
    submitted.ingest_default_frame()
    start = submitted.submit_command({"command_id": "start-submit-run", "kind": "trading_start"})
    assert start.status == "applied"
    reserved = _submit_pending_buy(submitted, order_id="entry-submit-run")
    submitted.admission_fault = "after_submit"
    try:
        submitted.enqueue_frame(
            _later_frame(
                cutoff_ns=submitted.sample_clock().utc_ns + 8,
                ask="0.04",
                bid="0.01",
                request_id="submit-run-frame",
            ),
            timeout_s=8,
        )
    except Exception:
        pass
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and not submitted.recovery_required:
        time.sleep(0.01)
    assert submitted.recovery_required is True
    fill_at = max(frame.request.cutoff_ns + LATENCY_V1_NS + 3, submitted.sample_clock().utc_ns)
    assert submitted.admit_quote(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="submit-run-quote")) is True
    _wait_request(submitted, "submit-run-quote")
    submitted.advance_replay(fill_at + 1)
    submitted.call_on_owner(submitted._continue_risk_after_fault)
    assert submitted.loop is not None
    assert submitted.loop.runtime.orders.orders["entry-submit-run"].fills == []
    assert submitted.loop.runtime.ledger.reserved == reserved
    submitted.close()


def test_command_oserror_after_prebind_is_indeterminate_while_running(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = _owner(tmp_path, paper=True, shadow=False, clock=ReplayClock(frame.request.cutoff_ns), name="prebind-os.sqlite")
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-prebind-os", "kind": "trading_start"})
    assert start.status == "applied"
    reserved = _submit_pending_buy(owner, order_id="entry-prebind-os")
    assert owner.loop is not None
    original = owner.loop.apply_session_config

    def _boom(proposed, *, clock):
        raise OSError("injected command mutation failure after prebind")

    owner.loop.apply_session_config = _boom  # type: ignore[method-assign]
    result = owner.submit_command(
        {
            "command_id": "cfg-prebind-os",
            "kind": "session_config",
            "expected_config_version": 1,
            "config": {"daily_net_realized_profit_target": "1.25"},
        }
    )
    owner.loop.apply_session_config = original
    assert result.status == "indeterminate"
    assert owner.recovery_required is True
    assert owner.command_unresolved is True
    assert owner._thread is not None and owner._thread.is_alive()
    fill_at = frame.request.cutoff_ns + LATENCY_V1_NS + 3
    assert owner.admit_quote(_later_frame(cutoff_ns=fill_at, ask="0.04", bid="0.01", request_id="prebind-os-quote")) is True
    _wait_request(owner, "prebind-os-quote")
    owner.advance_replay(fill_at + 1)
    owner.call_on_owner(owner._continue_risk_after_fault)
    assert owner.loop.runtime.orders.orders["entry-prebind-os"].fills == []
    assert owner.loop.runtime.ledger.reserved == reserved
    owner.close()
    recovered = _owner(tmp_path, name="prebind-os.sqlite")
    assert recovered.recovery_required is True
    _assert_recovered_pending_buy_does_not_fill(recovered, order_id="entry-prebind-os", reserved=reserved)
    recovered.close()


def test_replay_compares_destination_admission_effects(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True, shadow=False, name="effect-replay.sqlite")
    owner.ingest_default_frame()
    owner.submit_command({"command_id": "start-effect-replay", "kind": "trading_start"})
    owner.ingest_default_frame()
    sqlite_path = owner.sqlite_path
    owner.close()
    replayed = replay_recorded_session(
        sqlite_path,
        fees=FEES,
        dest_sqlite=tmp_path / "effect-replay-dest.sqlite",
        paper_submission_enabled=True,
    )
    dest_events = load_recorded_events(tmp_path / "effect-replay-dest.sqlite")
    source_effects = {
        json.loads(str(item["payload_json"]))["frame_ref"]: json.loads(str(item["payload_json"]))
        for item in load_recorded_events(sqlite_path)
        if item["kind"] == "phase8_admit_effect"
    }
    dest_effects = {
        json.loads(str(item["payload_json"]))["frame_ref"]: json.loads(str(item["payload_json"]))
        for item in dest_events
        if item["kind"] == "phase8_admit_effect"
    }
    assert source_effects
    assert dest_effects.keys() == source_effects.keys()
    for frame_ref, source in source_effects.items():
        dest = dest_effects[frame_ref]
        assert dest["submitted"] == source["submitted"]
        assert dest["approved"] == source["approved"]
        assert dest["order_id"] == source["order_id"]
        assert dest["order_state"] == source["order_state"]
        assert dest["reasons"] == source["reasons"]
    assert all(item["submitted"] is False for item in replayed["decisions"])
    store_events = load_recorded_events(sqlite_path)
    tampered_path = tmp_path / "effect-tamper.sqlite"
    tampered_path.write_bytes(sqlite_path.read_bytes())
    catalog_src = sqlite_path.with_suffix(".catalog.json")
    if catalog_src.exists():
        tampered_path.with_suffix(".catalog.json").write_bytes(catalog_src.read_bytes())
    frames_src = sqlite_path.with_suffix(".frames")
    frames_dst = tampered_path.with_suffix(".frames")
    if frames_src.exists():
        frames_dst.mkdir(exist_ok=True)
        for child in frames_src.iterdir():
            (frames_dst / child.name).write_bytes(child.read_bytes())
    conn = sqlite3.connect(tampered_path)
    try:
        row = conn.execute(
            "SELECT event_key, payload_json FROM event_journal WHERE kind = ?",
            ("phase8_admit_effect",),
        ).fetchone()
        assert row is not None
        body = json.loads(row[1])
        body["submitted"] = True
        body["approved"] = True
        body["order_id"] = "fabricated-order"
        conn.execute(
            "UPDATE event_journal SET payload_json = ? WHERE event_key = ?",
            (json.dumps(body, sort_keys=True, separators=(",", ":")), row[0]),
        )
        conn.commit()
    finally:
        conn.close()
    with pytest.raises((ValueError, RuntimeError, PermissionError)):
        replay_recorded_session(tampered_path, fees=FEES, dest_sqlite=tmp_path / "effect-tamper-dest.sqlite")
    assert store_events

