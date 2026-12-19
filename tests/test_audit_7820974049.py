"""Audit 7820974049 D–F regressions. Offline only: gated test doubles, never Webull observations."""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import threading
import time
from concurrent.futures import Future
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_phase8_real_runtime import _PASSING_PREFLIGHT_OUTCOME, _fees, _later, _owner, _submit_pending_buy

from optionsbeta.activation.review import ReviewRejected, current_git_head, parse_preflight_report, write_preflight_report
from optionsbeta.activation.warmup import WarmupState, same_session_bar_count, warmup_diagnostics
from optionsbeta.execution.fixture_pipeline import recompute_books, source_stamps_ok
from optionsbeta.execution.paper_runtime import book_for_instrument
from optionsbeta.execution.real_pipeline import SampleCycle, book_updates_from_frame
from optionsbeta.execution.real_source import (
    GATED_CONTRACT_ID,
    SourceRejected,
    WebullReadOnlySource,
    gated_book,
    gated_real_frame,
)
from optionsbeta.market_data.runtime import SampleView
from optionsbeta.market_data.sessions import MINUTE, instant, regular_session
from optionsbeta.strategy.types import DecisionKind

OTHER_CONTRACT_ID = "AAPL261218P00095000"
SHORTLIST = (
    "AAPL261218C00100000",
    "AAPL261218C00105000",
    "AAPL261218P00100000",
    "AAPL261218P00095000",
)


def _view() -> SampleView:
    return SampleView(
        coverage=object(),  # type: ignore[arg-type]
        candle_tails=(),
        state_generation=1,
        stream_generation=1,
        revision=1,
        stock_generation=1,
        synthetic=False,
        position=None,
    )


class _LoopThread:
    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(timeout=2)
        self.loop.close()


# D1 — atomic sample view marshaled onto the runtime loop


def test_sample_view_is_marshaled_onto_runtime_loop_thread() -> None:
    worker = _LoopThread()
    seen: dict[str, object] = {}
    view = _view()

    class _Runtime:
        def measure(self):  # pragma: no cover - must never run off-loop
            raise AssertionError("measure called from a non-loop thread")

        async def atomic_sample_view(self, held):
            seen["thread"] = threading.get_ident()
            seen["held"] = held
            return view

    source = WebullReadOnlySource(runtime=_Runtime(), held_instrument_id=GATED_CONTRACT_ID)  # type: ignore[arg-type]
    source._loop, source._thread = worker.loop, worker.thread
    try:
        assert source._capture_view() is view
        assert seen["thread"] == worker.thread.ident
        assert seen["thread"] != threading.get_ident()
        assert seen["held"] == GATED_CONTRACT_ID
        assert source.last_view is view
    finally:
        worker.close()


def test_sample_view_timeout_and_monitor_error_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    import optionsbeta.execution.real_source as real_source

    worker = _LoopThread()

    class _Slow:
        async def atomic_sample_view(self, held):
            await asyncio.sleep(1.0)
            return _view()

    class _MonitorFault:
        async def atomic_sample_view(self, held):
            return dataclasses.replace(_view(), monitor_error="held contract is not monitored")

    monkeypatch.setattr(real_source, "SAMPLE_VIEW_TIMEOUT_S", 0.05)
    try:
        slow = WebullReadOnlySource(runtime=_Slow())  # type: ignore[arg-type]
        slow._loop, slow._thread = worker.loop, worker.thread
        with pytest.raises(SourceRejected, match="timed out"):
            slow._capture_view()
        fault = WebullReadOnlySource(runtime=_MonitorFault())  # type: ignore[arg-type]
        fault._loop, fault._thread = worker.loop, worker.thread
        with pytest.raises(SourceRejected, match="not monitored"):
            fault._capture_view()
        assert fault.last_view is None
    finally:
        worker.close()


def test_preflight_waiter_uses_source_sample_not_raw_runtime() -> None:
    from optionsbeta.operator.__main__ import _preflight_on_source, cmd_preflight

    text = inspect.getsource(cmd_preflight) + inspect.getsource(_preflight_on_source)
    assert "runtime.measure(" not in text
    assert "runtime.candles(" not in text
    assert "source.sample(" in text
    assert "warmup_status(" in text


# D2 — pump: books never bump generation, true duplicates dedupe, compute coalesces


class _CycleSource:
    def __init__(self, cycles: list[SampleCycle]) -> None:
        self.cycles = cycles
        self.held_instrument_id: str | None = None

    def sample_cycle(self, *, now_ns: int, now_mono_ns: int) -> SampleCycle:
        return self.cycles.pop(0)


def _wait_for(predicate, timeout_s: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def test_pump_dedupes_coalesces_and_books_do_not_bump_generation(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    try:
        submitted: list[object] = []
        futures: list[Future] = []

        def _submit(frame):
            future: Future = Future()
            submitted.append(frame)
            futures.append(future)
            return future

        owner.submit_frame = _submit  # type: ignore[method-assign]
        generation = owner._admit_generation
        cutoff = gated_real_frame().request.cutoff_ns
        first = _later(cutoff + 100_000_000, "pump-1")
        second = _later(cutoff + 200_000_000, "pump-2", ask="0.05")
        third = _later(cutoff + 300_000_000, "pump-3", ask="0.06")
        source = _CycleSource(
            [
                SampleCycle(first, book_updates_from_frame(first)),  # type: ignore[arg-type]
                SampleCycle(first, book_updates_from_frame(first)),  # type: ignore[arg-type]
                SampleCycle(second, book_updates_from_frame(second)),  # type: ignore[arg-type]
                SampleCycle(third, book_updates_from_frame(third)),  # type: ignore[arg-type]
                SampleCycle(None, ()),
            ]
        )
        owner._pump_once(source)  # type: ignore[arg-type]
        assert submitted == [first]
        owner._pump_once(source)  # type: ignore[arg-type]
        assert owner.arrivals_deduped == 1
        assert len(submitted) == 1
        owner._pump_once(source)  # type: ignore[arg-type]
        owner._pump_once(source)  # type: ignore[arg-type]
        assert owner.frames_coalesced == 2
        assert len(submitted) == 1, "at most one decision frame in flight"
        futures[0].set_result(None)
        owner._pump_once(source)  # type: ignore[arg-type]
        assert submitted[-1] is third, "only the latest coalesced frame is computed"
        assert len(submitted) == 2
        latest_available = third.option_book.available_ns  # type: ignore[attr-defined]
        assert _wait_for(
            lambda: getattr(owner.books_by_instrument.get(GATED_CONTRACT_ID), "available_ns", None) == latest_available
        )
        assert owner._admit_generation == generation, "book delivery must not supersede compute"
    finally:
        owner.close()


# E1/E2 — instrument-bound books only


def test_book_for_instrument_never_falls_back_to_another_contract() -> None:
    cutoff = gated_real_frame().request.cutoff_ns
    held = gated_book(instrument_id=GATED_CONTRACT_ID, available_ns=cutoff, bid="0.01", ask="0.04")
    other = gated_book(instrument_id=OTHER_CONTRACT_ID, available_ns=cutoff + 1, bid="0.50", ask="0.60")
    assert book_for_instrument(GATED_CONTRACT_ID, other, {GATED_CONTRACT_ID: held}) is held
    assert book_for_instrument(GATED_CONTRACT_ID, held, {}) is held
    assert book_for_instrument(GATED_CONTRACT_ID, other, {}) is None
    assert book_for_instrument(GATED_CONTRACT_ID, other, {GATED_CONTRACT_ID: other}) is None


def test_pending_buy_health_and_exit_book_use_the_pending_instrument(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True)
    try:
        owner.enqueue_frame(gated_real_frame())
        start = owner.submit_command({"command_id": "start-audit-e2", "kind": "trading_start"})
        assert start.status == "applied", start.detail
        _submit_pending_buy(owner, order_id="entry-audit-e2")
        cutoff = gated_real_frame().request.cutoff_ns
        wrong = gated_book(instrument_id=OTHER_CONTRACT_ID, available_ns=cutoff, bid="0.50", ask="0.60")

        def _probe():
            assert owner.loop is not None
            owner.books_by_instrument.pop(GATED_CONTRACT_ID, None)
            owner._underlying_by_instrument.pop(GATED_CONTRACT_ID, None)
            owner.loop.last_book = wrong
            clock = owner.sample_clock()
            return owner.health_for_sample(clock), owner._current_books(clock)

        health, books = owner.call_on_owner(_probe)
        assert health.ready is False
        assert "held or pending instrument book is unavailable" in health.reasons
        assert books == {}
    finally:
        owner.close()


# E3 — flat cycles do not poison retained entry evidence


def _candidate_result(instrument_id: str, *, published_ns: int) -> SimpleNamespace:
    return SimpleNamespace(
        pricing_batch=object(),
        forecasts=(object(),),
        forecast_published_utc_ns=published_ns,
        pricing_published_utc_ns=published_ns,
        decision=SimpleNamespace(kind=DecisionKind.RESEARCH_PAPER_CANDIDATE, horizon_seconds=60, reasons=()),
        contract=SimpleNamespace(instrument_id=instrument_id),
    )


def test_after_score_flat_cycle_does_not_overwrite_entry_score(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True)
    try:
        frame = gated_real_frame()
        owner.enqueue_frame(frame)
        sentinel = {"instrument_id": GATED_CONTRACT_ID, "horizon": 60}

        def _run():
            owner._entry_score = sentinel
            owner._entry_position_seen = False
            owner._last_scored_request = frame.request
            owner._last_scored_frame = frame
            clock = owner.sample_clock()
            other = _candidate_result(OTHER_CONTRACT_ID, published_ns=frame.request.cutoff_ns)
            owner._after_score(other, clock=clock, superseded=False)
            after_score = owner._entry_score
            candidate = owner._candidate_score
            owner._after_submit(other, {"submitted": False, "approved": False})
            after_rejected = owner._entry_score
            owner._entry_score = None
            held = _candidate_result(GATED_CONTRACT_ID, published_ns=frame.request.cutoff_ns)
            owner._after_score(held, clock=clock, superseded=False)
            owner._after_submit(held, {"submitted": True, "approved": True})
            return after_score, candidate, after_rejected, owner._entry_score

        after_score, candidate, after_rejected, promoted = owner.call_on_owner(_run)
        assert after_score is sentinel
        assert candidate is not None and candidate["instrument_id"] == OTHER_CONTRACT_ID
        assert after_rejected is sentinel
        assert promoted is not None and promoted["instrument_id"] == GATED_CONTRACT_ID
    finally:
        owner.close()


# E4 — forecast re-score at the held horizon and an explicit/causal score clock


def test_forecast_still_clears_uses_held_horizon_and_score_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    import optionsbeta.strategy.engine as engine

    captured: dict[str, object] = {}

    def _score(**kwargs):
        captured.update(kwargs)
        return SimpleNamespace(
            kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
            instrument_id=GATED_CONTRACT_ID,
            horizon_seconds=120,
            reasons=(),
        )

    monkeypatch.setattr(engine, "score_bound_research", _score)
    cutoff = gated_real_frame().request.cutoff_ns
    pair = SimpleNamespace(
        book=gated_book(instrument_id=GATED_CONTRACT_ID, available_ns=cutoff, bid="0.01", ask="0.04"),
        under_book=gated_book(instrument_id="AAPL", available_ns=cutoff, bid="100.00", ask="100.05"),
    )
    batch = SimpleNamespace(
        publication_timestamp_ns=cutoff + 200_000_000,
        comparisons=(SimpleNamespace(horizon_seconds=60), SimpleNamespace(horizon_seconds=120)),
    )
    common = dict(
        later_request=SimpleNamespace(cutoff_ns=cutoff),
        later_forecasts=(SimpleNamespace(publication_timestamp_ns=cutoff + 100_000_000),),
        later_pricing_batch=batch,
        later_health=object(),
        later_registry=None,
        research_contract=SimpleNamespace(instrument_id=GATED_CONTRACT_ID),
        pair=pair,
        fees=_fees(),
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        now_mono_ns=0,
        forecasting=None,
        pricing=None,
        research_mode="real",
    )
    assert engine._forecast_still_clears(**common, held_horizon=120, score_now_ns=cutoff + 100_000_000) is None
    assert captured == {}, "scoring before publication must not run"
    assert engine._forecast_still_clears(**common, held_horizon=300, score_now_ns=cutoff + 500_000_000) is None
    assert captured == {}, "a batch without the held horizon is not evidence"
    assert engine._forecast_still_clears(**common, held_horizon=120, score_now_ns=cutoff + 500_000_000) is True
    assert captured["now_ns"] == cutoff + 500_000_000
    assert captured["horizons"] == (120,)
    captured.clear()
    assert engine._forecast_still_clears(**common, held_horizon=120) is True
    assert captured["now_ns"] == cutoff + 200_000_000, "default score clock is the causal publication time"
    captured.clear()
    assert engine._forecast_still_clears(**common, held_horizon=120, score_now_ns=cutoff + 3_000_000_000) is None
    assert captured == {}, "stale held book at the score clock is missing evidence, not a reversal"


# D3 — request mono survives _process_frame


def test_process_frame_preserves_request_mono(tmp_path: Path) -> None:
    owner = _owner(tmp_path)
    try:
        seen: list[int] = []
        original = owner._compute_off_owner

        def _capture(frame, now_ns, now_mono_ns):
            seen.append(frame.request.mono_ns)
            return original(frame, now_ns, now_mono_ns)

        owner._compute_off_owner = _capture  # type: ignore[method-assign]
        cutoff = gated_real_frame().request.cutoff_ns
        frame = gated_real_frame(request_id="mono-1", cutoff_ns=cutoff + 500_000_000, mono_ns=123)
        owner.enqueue_frame(frame)
        assert seen == [123], "owner must not restamp the sample mono with its own clock"
    finally:
        owner.close()


# D4 — stream books: provider-event lag and quote-change lead


def test_source_change_lag_and_quote_lead_mark_book_not_fresh() -> None:
    cutoff = gated_real_frame().request.cutoff_ns
    under = gated_book(instrument_id="AAPL", available_ns=cutoff, bid="100.00", ask="100.05")
    lagged = gated_book(
        instrument_id=GATED_CONTRACT_ID,
        available_ns=cutoff,
        bid="0.01",
        ask="0.04",
        source_ns=cutoff - 2_500_000_000,
        quote_time_ns=cutoff - 2_500_000_000,
    ).model_copy(update={"observation_kind": "source_change"})
    assert source_stamps_ok(lagged, now_ns=cutoff) is False
    assert recompute_books(lagged, under, now_ns=cutoff)[0].observational_fresh is False
    leading = gated_book(
        instrument_id=GATED_CONTRACT_ID,
        available_ns=cutoff,
        bid="0.01",
        ask="0.04",
        quote_time_ns=cutoff + 200_000_000,
    )
    assert source_stamps_ok(leading, now_ns=cutoff) is False
    assert recompute_books(leading, under, now_ns=cutoff)[0].observational_fresh is False
    within = gated_book(
        instrument_id=GATED_CONTRACT_ID,
        available_ns=cutoff,
        bid="0.01",
        ask="0.04",
        source_ns=cutoff - 1_000_000_000,
        quote_time_ns=cutoff - 1_000_000_000,
    ).model_copy(update={"observation_kind": "source_change"})
    assert source_stamps_ok(within, now_ns=cutoff) is True
    assert lagged.source_ns == cutoff - 2_500_000_000, "no as-of is invented"


# F1 — same-session warmup counters


def test_warmup_counts_same_session_contiguous_bars_only() -> None:
    day = date(2026, 12, 17)
    session = regular_session(day)
    assert session is not None
    now = instant(day, 11, 0)
    today = [session.open_ns + (index + 1) * MINUTE for index in range(90)]
    prior = [session.open_ns - 86_400_000_000_000 + (index + 1) * MINUTE for index in range(300)]
    assert same_session_bar_count(prior + today, now_ns=now) == 90
    gapped = today[:40] + today[41:]
    assert same_session_bar_count(gapped, now_ns=now) == 49


def test_warmup_states_and_session_insufficient() -> None:
    day = date(2026, 12, 17)
    session = regular_session(day)
    assert session is not None
    full = {item: 32 for item in SHORTLIST}
    cold = warmup_diagnostics(now_ns=instant(day, 10, 0), underlying_bars=0, option_points={}, shortlist=SHORTLIST)
    assert cold.state is WarmupState.COLD
    ingesting = warmup_diagnostics(
        now_ns=instant(day, 11, 0), underlying_bars=90, option_points=full, shortlist=SHORTLIST
    )
    assert ingesting.state is WarmupState.INGESTING
    assert ingesting.earliest_ready_utc_ns is not None
    assert ingesting.earliest_ready_utc_ns >= session.open_ns + 256 * MINUTE
    partial = warmup_diagnostics(
        now_ns=instant(day, 14, 0),
        underlying_bars=256,
        option_points={item: 31 for item in SHORTLIST},
        shortlist=SHORTLIST,
    )
    assert partial.state is WarmupState.CONTEXT_PARTIAL
    # One individually ready sibling is session READY; cold peers do not block.
    mixed = warmup_diagnostics(
        now_ns=instant(day, 14, 0),
        underlying_bars=256,
        option_points={**full, SHORTLIST[0]: 31},
        shortlist=SHORTLIST,
    )
    assert mixed.state is WarmupState.READY
    ready = warmup_diagnostics(now_ns=instant(day, 14, 0), underlying_bars=256, option_points=full, shortlist=SHORTLIST)
    assert ready.ready
    late = warmup_diagnostics(
        now_ns=instant(day, 14, 30), underlying_bars=100, option_points=full, shortlist=SHORTLIST
    )
    assert late.state is WarmupState.SESSION_INSUFFICIENT
    dumped = late.dump()
    assert dumped["underlying_bars"] == 100
    assert dumped["context_bars_required"] == 256
    assert dumped["option_points"] == full
    after_close = warmup_diagnostics(
        now_ns=instant(day, 16, 30), underlying_bars=256, option_points=full, shortlist=SHORTLIST
    )
    assert after_close.state is WarmupState.SESSION_INSUFFICIENT


# F2 — routing-disabled risk/OMS diagnostic and sustained 5/5 batches


def test_risk_diagnostic_exercises_positive_and_negative_paths() -> None:
    from optionsbeta.activation.risk_diagnostic import run_risk_diagnostic
    from optionsbeta.strategy.costs import VerifiedFeeSchedule

    fees = VerifiedFeeSchedule(
        version="gated-test-fee-not-live-v1", per_contract_open="0.55", per_contract_close="0.55", synthetic=False
    )
    result = run_risk_diagnostic(fees=fees, now_ns=instant(date(2026, 12, 17), 11, 0))
    assert result.exercised and result.positive_approved
    assert result.negatives_rejected == {
        "stale_health_rejected": True,
        "identity_mismatch_rejected": True,
        "trade_cap_rejected": True,
        "second_position_rejected": True,
    }
    assert result.passed and result.live_routing is False
    outside = run_risk_diagnostic(fees=fees, now_ns=instant(date(2026, 12, 17), 17, 0))
    assert outside.exercised is False and outside.passed is False


def test_sustained_preflight_requires_five_batches_independent_of_membership() -> None:
    from optionsbeta.activation.full_preflight import (
        SUSTAINED_BATCHES_REQUIRED,
        FullPreflightResult,
        SustainedPreflight,
    )

    membership = 3  # membership size must not dictate batch count

    def _batch(*, success: bool, latency: int, arrival: str) -> FullPreflightResult:
        return FullPreflightResult(
            load_ok=True,
            health_ok=True,
            pipeline_ok=success,
            routing_disabled=True,
            context_bars=256,
            shortlist_count=membership,
            completed_contracts=membership if success else 1,
            decision_kind="NO_TRADE" if success else "ABSTAIN",
            contract_id=GATED_CONTRACT_ID,
            reasons=() if success else ("forecast publication timestamp is missing",),
            digests={"arrival_digest": arrival} if success else {},
            authorization_basis=None,
            policy_amendment="test",
            measurements={"wall_latency_ns": latency, "arrival_digest": arrival},
            abstention_class="legitimate_no_trade" if success else "missing_evidence",
        )

    assert SUSTAINED_BATCHES_REQUIRED == 5
    passing = SustainedPreflight(
        batches=tuple(
            _batch(success=True, latency=100 * (i + 1), arrival=f"arrival-{i}")
            for i in range(SUSTAINED_BATCHES_REQUIRED)
        )
    )
    assert passing.success
    metrics = passing.metrics()
    assert metrics["sample_size"] == SUSTAINED_BATCHES_REQUIRED
    assert metrics["wall_latency_ns"]["max"] == 100 * SUSTAINED_BATCHES_REQUIRED
    assert metrics["decision_kind_counts"] == {"NO_TRADE": SUSTAINED_BATCHES_REQUIRED}
    incomplete = SustainedPreflight(
        batches=(
            *(_batch(success=True, latency=1, arrival=f"ok-{i}") for i in range(SUSTAINED_BATCHES_REQUIRED - 1)),
            _batch(success=False, latency=1, arrival="fail"),
        )
    )
    assert not incomplete.success
    assert incomplete.metrics()["reason_category_counts"] == {"missing": 1}
    assert not SustainedPreflight(
        batches=tuple(_batch(success=True, latency=1, arrival=f"short-{i}") for i in range(SUSTAINED_BATCHES_REQUIRED - 1))
    ).success
    # Duplicate arrivals among five successful batches are not sustained evidence.
    assert not SustainedPreflight(
        batches=tuple(_batch(success=True, latency=1, arrival="same") for _ in range(SUSTAINED_BATCHES_REQUIRED))
    ).success


# F3 — marker and readiness require pipeline evidence


def _report_fields(**overrides: object) -> dict[str, object]:
    fields: dict[str, object] = {
        "git_head": current_git_head(),
        "scope": "aapl_rule_v1_0_14_dte",
        "session_id": "preflight-audit",
        "load_ok": True,
        "health_ok": True,
        "executed_utc": "2026-12-21T18:00:00Z",
        "shortlist_digest": "abc",
        "inputs_digest": "def",
        "attestation_digest": "ghi",
        "tree_clean": True,
        "config_digest": "jkl",
        **_PASSING_PREFLIGHT_OUTCOME,
    }
    fields.update(overrides)
    return fields


@pytest.mark.parametrize(
    "overrides",
    [
        {"pipeline_ok": False},
        {"completed_contracts": 0},
        {"abstention_class": "missing_evidence", "decision_kind": "ABSTAIN"},
        {"abstention_class": "legitimate_no_trade", "decision_kind": "RESEARCH_PAPER_CANDIDATE"},
        {"sustained_valid_batches": 3},
        {"risk_exercised": False},
        {"session_date": "2026-12-16"},
    ],
)
def test_preflight_report_refuses_without_pipeline_evidence(tmp_path: Path, overrides: dict[str, object]) -> None:
    with pytest.raises(ReviewRejected):
        write_preflight_report(tmp_path / "preflight.txt", _report_fields(**overrides))
    assert write_preflight_report(tmp_path / "ok.txt", _report_fields()).pipeline_ok is True


def test_legacy_marker_without_pipeline_ok_is_no_go(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.activation.readiness import build_readiness_packet

    head = current_git_head()
    path = tmp_path / "legacy.txt"
    path.write_text(
        "\n".join(
            [
                "OPTIONSBETA_PREFLIGHT_REPORT",
                f"git_head: {head}",
                "scope: aapl_rule_v1_0_14_dte",
                "session_id: preflight-legacy",
                "load_ok: true",
                "health_ok: true",
                "executed_utc: 2026-12-17T18:00:00Z",
                "shortlist_digest: abc",
                "inputs_digest: def",
                "tree_clean: true",
                "config_digest: jkl",
                "attestation_digest: ghi",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ReviewRejected, match="pipeline_ok"):
        parse_preflight_report(path, git_head=head, scope="aapl_rule_v1_0_14_dte")
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(path))
    packet = build_readiness_packet(git_head=head, now_ns=instant(date(2026, 12, 17), 14, 0))
    assert packet.go is False
    assert any("pipeline_ok" in item for item in packet.blockers)


def test_readiness_refuses_stale_success_artifact(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.activation.readiness import build_readiness_packet

    path = tmp_path / "stale.txt"
    write_preflight_report(
        path, _report_fields(executed_utc="2026-12-16T18:00:00Z", session_date="2026-12-16")
    )
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(path))
    packet = build_readiness_packet(git_head=current_git_head(), now_ns=instant(date(2026, 12, 17), 14, 0))
    assert packet.go is False
    assert any("different market session" in item for item in packet.blockers)
