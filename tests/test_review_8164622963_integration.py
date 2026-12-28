"""HOLD 8164622963 integration corrections.

Controlled fixtures and labeled gated doubles only. These are not genuine Webull
observations, and a passing fixture preflight is not paper GO.
"""

from __future__ import annotations

import inspect
import os
import time
from dataclasses import replace
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_phase8_real_runtime import _owner
from test_review_7876059189_evidence import _attestation, _fees, _inputs, _pricing
from test_review_7926666770_compute_budget import ControlledClock, _owner as _weighted_owner, _start
from test_review_8040517915_discovery_search import NOW_NS, _contract, _fees as _screen_fees
from test_review_8041164522_discovery_correction import _bind_universe, _runtime
from test_review_8045626433_epoch_diagnostics import _put_option, _put_stock
from test_review_8162370313_membership_stabilization import _context_bars, _quote

from optionsbeta.activation.full_preflight import SUSTAINED_BATCHES_REQUIRED, SustainedPreflight
from optionsbeta.activation.retention import RETENTION_NO_MARKET_DATA
from test_review_7876059189_evidence import _auth_file
from optionsbeta.activation.monitoring import (
    MonitoringState,
    note_valid_pair,
    observation_available_ns,
    remaining_warmup_headroom_ok,
    select_monitored_membership,
)
from optionsbeta.activation.review import current_git_head
from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.schemas import DataQuality, OptionQuote, UnderlyingQuote
from optionsbeta.execution.owner import FixtureRuntimeOwner
from optionsbeta.execution.real_owner import RealRuntimeOwner
from optionsbeta.execution.real_pipeline import BookUpdate, RealFrame
from optionsbeta.execution.real_source import (
    GATED_CONTRACT_ID,
    REAL_SOURCE,
    WebullReadOnlySource,
    gated_aapl_contract,
    gated_book,
    gated_real_frame,
)
from optionsbeta.market_data.runtime import DualCoverage, SampleView
from optionsbeta.market_data.sessions import MINUTE, last_rth_minute_end, regular_session
from optionsbeta.market_data.state import CandleObservation, Observation
from optionsbeta.strategy.types import DecisionKind, ResearchDecision

WEIGHTS = os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1"


def _health(ready: tuple[str, ...]):
    return lambda **kwargs: SimpleNamespace(ready_ids=ready)


def _epoch_view(*, membership: tuple[str, ...] = ("WARM",), bid: str = "0.20", ask: str = "0.22", iv: str = "0.25"):
    contract = gated_aapl_contract()
    snap = SimpleNamespace(
        contract=SimpleNamespace(instrument_id=membership[0]),
        option=SimpleNamespace(
            quote=SimpleNamespace(bid=Decimal(bid), ask=Decimal(ask), implied_volatility=Decimal(iv)),
            available_ns=NOW_NS,
        ),
    )
    return SimpleNamespace(
        stream_generation=1,
        stock_generation=1,
        clock_generation=0,
        membership_ids=membership,
        membership_generation=1,
        member_admission=tuple((item, 1) for item in membership),
        dynamic_membership=True,
        monitor_error=None,
        coverage=SimpleNamespace(cutoff_ns=NOW_NS, observational=(snap,), clock_ok=True),
        contract=contract,
    )


def _real_frame(*, request_id: str = "hold-real-1", bid: str = "0.01", ask: str = "0.04", iv: str = "0.05") -> RealFrame:
    base = gated_real_frame(request_id=request_id, bid=bid, ask=ask, observed_iv=iv)
    return RealFrame(
        request=base.request,
        contract=base.contract,
        option_book=base.option_book,
        underlying_book=base.underlying_book,
        observed_iv=base.observed_iv,
        source_kind=REAL_SOURCE,
        synthetic=False,
    )


def test_auto_submit_does_not_recapture_after_the_final_tick() -> None:
    submit = inspect.getsource(RealRuntimeOwner._auto_submit)
    prepared = inspect.getsource(RealRuntimeOwner._auto_submit_prepared)
    prepare = inspect.getsource(RealRuntimeOwner._prepare_final_entry_submission)
    loop = inspect.getsource(FixtureRuntimeOwner._process_frame)
    assert "_capture_view" not in submit
    assert "_capture_view" not in prepared
    assert "_capture_view" in prepare
    assert "_prepare_final_entry_submission" in loop
    assert loop.index("_prepare_final_entry_submission") < loop.index("_drain_book_updates")
    assert loop.index("_drain_book_updates") < loop.index("submission_clock = self.sample_clock()")
    assert loop.index("submission_clock = self.sample_clock()") < loop.index("_auto_submit")


def test_empty_admitted_ready_set_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    reached = {"called": False}

    def _parent(self, tick, decision):
        reached["called"] = True
        return {"submitted": True, "order_id": tick.order_id, "approved": True, "reasons": [], "order_state": None}

    monkeypatch.setattr(FixtureRuntimeOwner, "_auto_submit", _parent)
    owner = _owner(tmp_path, name="empty-ready.sqlite")
    try:
        owner.provenance_mode = REAL_SOURCE
        owner.source = SimpleNamespace(
            last_view=_epoch_view(),
            shortlist=("WARM",),
            membership_health=_health(("WARM",)),
        )
        owner._scored_source_epoch = (1, 1, 0, ("WARM",), 1, (("WARM", 1),))
        owner._scored_ready_ids = ()
        decision = ResearchDecision(
            kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
            instrument_id="WARM",
            horizon_seconds=60,
            buy_limit="0.22",
            valid_until_ns=NOW_NS + 1_000_000_000,
            quantity=1,
        )
        from test_review_8045626433_epoch_diagnostics import _tick

        result = owner._auto_submit(_tick(), decision)
        assert reached["called"] is False
        assert result["submitted"] is False
        assert result["reasons"] == ["admitted entry-eligible set is unavailable; abstain"]
    finally:
        owner.close()


def test_stale_prior_minute_repeat_does_not_invent_a_new_pair_minute() -> None:
    member = _contract("HOLD", "100")
    state = MonitoringState()
    selected, state, _ = select_monitored_membership(
        (member,),
        {member.instrument_id: _quote()},
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_screen_fees(),
        prior_ids=(),
        state=state,
    )
    boundary = last_rth_minute_end(NOW_NS)
    assert boundary is not None
    now = boundary + 500_000_000
    stale = _quote(age_ns=600_000_000)
    assert observation_available_ns(stale, now) is not None
    assert observation_available_ns(stale, now) < boundary
    retained, state, _ = select_monitored_membership(
        (member,),
        {member.instrument_id: stale},
        now_ns=now,
        cash=Decimal("50"),
        fees=_screen_fees(),
        prior_ids=tuple(item.instrument_id for item in selected),
        state=state,
    )
    later = boundary + MINUTE
    retained, state, _ = select_monitored_membership(
        (member,),
        {},
        now_ns=later,
        cash=Decimal("50"),
        fees=_screen_fees(),
        prior_ids=tuple(item.instrument_id for item in retained),
        state=state,
    )
    assert state.members[member.instrument_id].missing_pair_minutes >= 1
    assert state.members[member.instrument_id].pair_seen_minute_end_ns != later


def test_note_valid_pair_binds_to_observation_minute() -> None:
    state = MonitoringState()
    state.members["HOLD"] = __import__("optionsbeta.activation.monitoring", fromlist=["MemberMonitor"]).MemberMonitor(
        instrument_id="HOLD",
        admitted_ns=NOW_NS,
    )
    now = NOW_NS + MINUTE + 400_000_000
    note_valid_pair(state, "HOLD", now, available_ns=NOW_NS + MINUTE - 200_000_000)
    assert state.members["HOLD"].pair_seen_minute_end_ns == ((NOW_NS + MINUTE - 200_000_000) // MINUTE + 1) * MINUTE
    note_valid_pair(state, "HOLD", now + 100_000_000, available_ns=NOW_NS + MINUTE - 200_000_000)
    assert state.members["HOLD"].pair_seen_minute_end_ns == ((NOW_NS + MINUTE - 200_000_000) // MINUTE + 1) * MINUTE


def test_late_session_does_not_force_replacement_without_warmup_headroom() -> None:
    session = regular_session(date(2026, 12, 24))
    assert session is not None
    late = session.close_ns - 20 * MINUTE
    held = _contract("HOLD", "100")
    challenger = _contract("NEW", "101")
    assert remaining_warmup_headroom_ok(late, contract=challenger) is False
    authorized = NOW_NS + 20 * MINUTE
    assert remaining_warmup_headroom_ok(NOW_NS, contract=challenger, authorized_deadline_ns=authorized) is False
    assert remaining_warmup_headroom_ok(
        NOW_NS,
        contract=challenger,
        authorized_deadline_ns=NOW_NS + 40 * MINUTE,
    ) is True
    state = MonitoringState()
    selected, state, _ = select_monitored_membership(
        (held, challenger),
        {held.instrument_id: _quote(), challenger.instrument_id: _quote()},
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_screen_fees(),
        prior_ids=(),
        capacity=1,
        state=state,
    )
    retained = selected
    now = NOW_NS
    while now + MINUTE <= late - 6 * MINUTE:
        now += MINUTE
        retained, state, _ = select_monitored_membership(
            (held, challenger),
            {held.instrument_id: _quote(), challenger.instrument_id: _quote()},
            now_ns=now,
            cash=Decimal("50"),
            fees=_screen_fees(),
            prior_ids=tuple(item.instrument_id for item in retained),
            capacity=1,
            state=state,
        )
    for _ in range(6):
        now += MINUTE
        retained, state, _ = select_monitored_membership(
            (held, challenger),
            {challenger.instrument_id: _quote()},
            now_ns=now,
            cash=Decimal("50"),
            fees=_screen_fees(),
            prior_ids=tuple(item.instrument_id for item in retained),
            capacity=1,
            state=state,
        )
    assert tuple(item.instrument_id for item in retained) == ("HOLD",)
    assert state.missing_pair_replacements == 0


def test_spread_persistence_requires_the_same_challenger() -> None:
    held = _contract("OLD", "100")
    first = _contract("NEW1", "101")
    second = _contract("NEW2", "102")
    state = MonitoringState()
    selected, state, _ = select_monitored_membership(
        (held, first, second),
        {
            held.instrument_id: _quote(),
            first.instrument_id: _quote(bid="0.20", ask="0.28"),
            second.instrument_id: _quote(bid="0.30", ask="0.33"),
        },
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_screen_fees(),
        prior_ids=(),
        capacity=1,
        state=state,
    )
    assert tuple(item.instrument_id for item in selected) == ("OLD",)
    retained = selected
    now = NOW_NS
    for _ in range(32):
        now += MINUTE
        retained, state, _ = select_monitored_membership(
            (held, first, second),
            {
                held.instrument_id: _quote(),
                first.instrument_id: _quote(bid="0.20", ask="0.28"),
                second.instrument_id: _quote(bid="0.30", ask="0.33"),
            },
            now_ns=now,
            cash=Decimal("50"),
            fees=_screen_fees(),
            prior_ids=("OLD",),
            capacity=1,
            state=state,
        )
    retained, state, _ = select_monitored_membership(
        (held, first, second),
        {
            held.instrument_id: _quote(bid="0.20", ask="0.28"),
            first.instrument_id: _quote(),
            second.instrument_id: _quote(bid="0.30", ask="0.33"),
        },
        now_ns=now,
        cash=Decimal("50"),
        fees=_screen_fees(),
        prior_ids=("OLD",),
        capacity=1,
        state=state,
    )
    assert tuple(item.instrument_id for item in retained) == ("OLD",)
    now += 3 * MINUTE
    retained, state, _ = select_monitored_membership(
        (held, first, second),
        {
            held.instrument_id: _quote(bid="0.20", ask="0.28"),
            first.instrument_id: _quote(bid="0.20", ask="0.24"),
            second.instrument_id: _quote(bid="0.20", ask="0.21"),
        },
        now_ns=now,
        cash=Decimal("50"),
        fees=_screen_fees(),
        prior_ids=("OLD",),
        capacity=1,
        state=state,
    )
    now += 3 * MINUTE
    retained, state, _ = select_monitored_membership(
        (held, first, second),
        {
            held.instrument_id: _quote(bid="0.20", ask="0.28"),
            first.instrument_id: _quote(bid="0.20", ask="0.24"),
            second.instrument_id: _quote(bid="0.20", ask="0.21"),
        },
        now_ns=now,
        cash=Decimal("50"),
        fees=_screen_fees(),
        prior_ids=tuple(item.instrument_id for item in retained),
        capacity=1,
        state=state,
    )
    assert tuple(item.instrument_id for item in retained) == ("OLD",)
    now += 5 * MINUTE
    retained, state, _ = select_monitored_membership(
        (held, first, second),
        {
            held.instrument_id: _quote(bid="0.20", ask="0.28"),
            first.instrument_id: _quote(bid="0.20", ask="0.24"),
            second.instrument_id: _quote(bid="0.20", ask="0.21"),
        },
        now_ns=now,
        cash=Decimal("50"),
        fees=_screen_fees(),
        prior_ids=("OLD",),
        capacity=1,
        state=state,
    )
    assert tuple(item.instrument_id for item in retained) == ("NEW2",)
    assert state.spread_replacements >= 1


def test_deferred_selection_does_not_commit_monitoring_state() -> None:
    contracts = (_contract("HOLD", "100"), _contract("NEW", "101"))
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    runtime.state.replace(("AAPL",), contracts)
    runtime.admission = SimpleNamespace(limit=5)
    _put_stock(runtime)
    for contract in contracts:
        _put_option(runtime, contract, bid="0.20", ask="0.22")
    first = runtime._screened_or_nearest(
        {"AAPL": Decimal("250")},
        {"AAPL": NOW_NS},
        now=NOW_NS,
        mono=0,
    )
    assert runtime._apply_membership(first, NOW_NS) is True
    before = runtime.monitoring_state.copy()
    before_ids = runtime.membership_ids
    runtime.poller._busy = True
    _put_option(runtime, contracts[0], now_ns=NOW_NS + MINUTE, bid="0.10", ask="0.40")
    later = runtime._screened_or_nearest(
        {"AAPL": Decimal("250")},
        {"AAPL": NOW_NS + MINUTE},
        now=NOW_NS + MINUTE,
        mono=MINUTE,
    )
    assert runtime._apply_membership(later, NOW_NS + MINUTE) is False
    assert runtime.membership_ids == before_ids
    assert runtime.monitoring_state.last_complete_minute_end_ns == before.last_complete_minute_end_ns
    assert set(runtime.monitoring_state.members) == set(before.members)
    runtime.poller._busy = False
    assert runtime._apply_membership(later, NOW_NS + MINUTE) is True
    assert runtime.membership_ids


def _stock_obs(now_ns: int) -> Observation:
    return Observation(
        UnderlyingQuote(
            symbol="AAPL",
            timestamp_ns=now_ns,
            bid="250.00",
            ask="250.10",
            bid_size=10,
            ask_size=10,
            data_quality=DataQuality.COMPLETE_FIELDS,
        ),
        now_ns,
        "webull.mqtt",
        available_ns=now_ns,
        provider_id="aapl-fixture",
        received_mono_ns=0,
    )


def _option_obs(contract, *, now_ns: int, bid: str, ask: str) -> Observation:
    return Observation(
        OptionQuote(
            instrument_id=contract.instrument_id,
            symbol=contract.option_symbol,
            timestamp_ns=now_ns,
            bid=bid,
            ask=ask,
            bid_size=10,
            ask_size=10,
            implied_volatility="0.25",
            data_quality=DataQuality.COMPLETE_FIELDS,
        ),
        now_ns,
        "webull.http",
        available_ns=now_ns,
        requested_ns=now_ns,
        requested_mono_ns=0,
        received_mono_ns=0,
    )


def _runtime_sample(contract, *, cutoff: int, bars, bid: str, ask: str, generation: int = 1, mono_ns: int = 0):
    snap = SimpleNamespace(
        cutoff_ns=cutoff,
        generation=generation,
        stream_generation=1,
        revision=1,
        contract=contract,
        stock=_stock_obs(cutoff),
        option=_option_obs(contract, now_ns=cutoff, bid=bid, ask=ask),
        synthetic=False,
        event_time_baseline=False,
    )
    coverage = DualCoverage(cutoff, mono_ns, (snap,), (snap,), True)
    runtime = SimpleNamespace(
        measure=lambda: coverage,
        candles=lambda symbol: bars if symbol == "AAPL" else (),
        state=SimpleNamespace(synthetic=False, generation=generation, stock_generation=1),
        stream=SimpleNamespace(generation=1),
        poller=SimpleNamespace(revision=1, continuity=SimpleNamespace(breaks=0)),
        config=SimpleNamespace(tickers=("AAPL",)),
        membership_ids=(contract.instrument_id,),
        dynamic_membership=True,
        member_admission={contract.instrument_id: 1},
        membership_generation=1,
        position=None,
        pending_ids=(),
        _probe_ids=(),
        unresolved_exposure=(),
        entry_verdicts={
            contract.instrument_id: SimpleNamespace(eligible=True, reasons=()),
        },
    )
    return runtime, coverage


def test_production_sample_path_keeps_identity_through_intermittent_failures() -> None:
    contract = _contract("AAPL261231C00100000", "100", expiry=date(2026, 12, 31))
    runtime, _ = _runtime_sample(contract, cutoff=NOW_NS, bars=_context_bars(NOW_NS), bid="0.20", ask="0.22")
    source = WebullReadOnlySource(runtime=runtime, shortlist=(contract.instrument_id,))
    source._connected = True
    retained = (contract,)
    state = MonitoringState()
    for index in range(33):
        now = NOW_NS + index * MINUTE
        wide = index % 3 == 1
        bid, ask = ("0.10", "0.40") if wide else ("0.20", "0.22")
        quotes = {contract.instrument_id: _quote(bid=bid, ask=ask)}
        retained, state, _ = select_monitored_membership(
            (contract,),
            quotes,
            now_ns=now,
            cash=Decimal("50"),
            fees=_screen_fees(),
            prior_ids=tuple(item.instrument_id for item in retained),
            state=state,
        )
        bars = _context_bars(now)
        runtime, _ = _runtime_sample(contract, cutoff=now, bars=bars, bid=bid, ask=ask)
        source._runtime = runtime
        source._ingest_snapshot(SimpleNamespace(contract=contract, option=_option_obs(contract, now_ns=now, bid=bid, ask=ask), cutoff_ns=now))
        source._series_admission[contract.instrument_id] = 1
        source._maybe_clear_series_on_generation(source._capture_view())
    cutoff = NOW_NS + 32 * MINUTE
    runtime, _ = _runtime_sample(contract, cutoff=cutoff, bars=_context_bars(cutoff), bid="0.20", ask="0.22")
    source._runtime = runtime
    view = source._capture_view()
    source.last_view = view
    assert view.synthetic is False
    health = source.membership_health(now_ns=cutoff, min_option_points=32, view=view)
    assert contract.instrument_id in health.ready_ids
    frames = []
    sample_clock = ReplayClock(cutoff + 1_000_000_000)
    for step in range(SUSTAINED_BATCHES_REQUIRED):
        cycle_cut = cutoff + (step + 1) * 1_000_000_000
        sample_clock.advance_to(cycle_cut)
        runtime, _ = _runtime_sample(
            contract,
            cutoff=cycle_cut,
            bars=_context_bars(cycle_cut),
            bid="0.20",
            ask="0.22",
            generation=step + 2,
            mono_ns=sample_clock.monotonic_ns(),
        )
        source._runtime = runtime
        cycle = source.sample_cycle(now_ns=cycle_cut, now_mono_ns=sample_clock.monotonic_ns())
        assert cycle.frame is not None, "production sample_cycle did not freeze a decision frame"
        assert cycle.frame.contract.instrument_id == contract.instrument_id
        assert cycle.frame.source_kind == REAL_SOURCE
        assert cycle.frame.synthetic is False
        frames.append(cycle.frame)
    assert len({item.request.cutoff_ns for item in frames}) == SUSTAINED_BATCHES_REQUIRED
    assert {item.contract.instrument_id for item in frames} == {contract.instrument_id}


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_five_production_preflight_batches_use_matching_instrument_identity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.activation import full_preflight as full_preflight_module
    from optionsbeta.activation.full_preflight import warm_models

    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(_attestation(tmp_path / "attestation.txt")))
    contract = _contract("AAPL261231C00100000", "100", expiry=date(2026, 12, 31))
    source = WebullReadOnlySource(shortlist=(contract.instrument_id,))
    source._connected = True
    cutoff = NOW_NS + 32 * MINUTE
    for index in range(33):
        now = NOW_NS + index * MINUTE
        wide = index % 3 == 1
        bid, ask = ("0.10", "0.40") if wide else ("0.20", "0.22")
        source._ingest_snapshot(
            SimpleNamespace(
                contract=contract,
                option=_option_obs(contract, now_ns=now, bid=bid, ask=ask),
                cutoff_ns=now,
            )
        )
        source._series_admission[contract.instrument_id] = 1
    frames = []
    sample_clock = ReplayClock(cutoff + 1_000_000_000)
    for step in range(SUSTAINED_BATCHES_REQUIRED):
        cycle_cut = cutoff + (step + 1) * 1_000_000_000
        sample_clock.advance_to(cycle_cut)
        runtime, _ = _runtime_sample(
            contract,
            cutoff=cycle_cut,
            bars=_context_bars(cycle_cut),
            bid="0.20",
            ask="0.22",
            generation=step + 2,
            mono_ns=sample_clock.monotonic_ns(),
        )
        source._runtime = runtime
        cycle = source.sample_cycle(now_ns=cycle_cut, now_mono_ns=sample_clock.monotonic_ns())
        assert cycle.frame is not None
        assert cycle.frame.contract.instrument_id == contract.instrument_id
        frames.append(cycle.frame)
    config = load_config("config/system.yaml")
    forecasting = config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frames[0].request.candles)})
    kronos, chronos, reasons = warm_models(forecasting, models_root=Path(__file__).resolve().parents[1])
    assert not reasons and kronos is not None and chronos is not None
    clock = ReplayClock(frames[0].request.cutoff_ns)
    batches = []
    for frame in frames:
        clock.advance_to(frame.request.cutoff_ns)
        assert frame.request.mono_ns == clock.monotonic_ns()
        batches.append(
            full_preflight_module.run_full_load_preflight(
                frame,
                forecasting=forecasting,
                pricing=_pricing(),
                fees=_fees(),
                clock=clock,
                config=config,
                shortlist=(contract.instrument_id,),
                membership_shortlist=(contract.instrument_id,),
                inputs_path=str(_inputs(tmp_path / "inputs.txt")),
                git_head=current_git_head(),
                kronos=kronos,
                chronos=chronos,
                models_already_warm=True,
                refresh_frame=lambda frame=frame: frame,
            )
        )
    for batch in batches:
        assert batch.health_ok and batch.load_ok and batch.live_routing is False
        assert batch.completed_contracts == 1, batch.reasons
        assert batch.contract_id == contract.instrument_id
        assert batch.success, (batch.abstention_class, batch.reasons)
    sustained = SustainedPreflight(batches=tuple(batches))
    assert sustained.success
    assert len(sustained.distinct_arrival_digests) == SUSTAINED_BATCHES_REQUIRED


def _real_update(clock: ControlledClock, *, bid: str = "0.01", ask: str = "0.04", iv: str = "0.05") -> BookUpdate:
    now = clock.utc_now_ns()
    return BookUpdate(
        contract=gated_aapl_contract(),
        option_book=gated_book(instrument_id=GATED_CONTRACT_ID, available_ns=now, bid=bid, ask=ask),
        underlying_book=gated_book(instrument_id="AAPL", available_ns=now, bid="100.00", ask="100.05"),
        source_kind=REAL_SOURCE,
        observed_iv=Decimal(iv),
        observed_iv_known=True,
    )


def _enable_genuine_loop(owner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    attestation = _attestation(tmp_path / "attestation.txt")
    authorization = _auth_file(tmp_path / "session.txt", session_id="hold-8164622963", mode="paper_session")
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(attestation))
    monkeypatch.setenv("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", str(authorization))
    owner.retention_mode = RETENTION_NO_MARKET_DATA
    owner._auth_checked_mono = None


def _attach_ready_source(owner, frame: RealFrame, *, capture=None) -> None:
    view = _epoch_view(membership=(frame.contract.instrument_id,), bid=format(frame.option_book.bid, "f"), ask=format(frame.option_book.ask, "f"), iv=format(frame.observed_iv or Decimal("0.05"), "f"))
    source = SimpleNamespace(
        last_view=view,
        shortlist=(frame.contract.instrument_id,),
        membership_health=_health((frame.contract.instrument_id,)),
        _runtime=None if capture is None else SimpleNamespace(unresolved_exposure=()),
        _capture_view=capture,
        _frame_epochs={},
    )
    owner.source = source
    owner.provenance_mode = REAL_SOURCE
    owner._epoch_explicitly_missing = False
    owner._scored_source_epoch = (
        1,
        1,
        0,
        (frame.contract.instrument_id,),
        1,
        ((frame.contract.instrument_id, 1),),
    )


def _install_real_compute(owner, clock: ControlledClock, *, duration_ns: int) -> None:
    original = owner._compute_off_owner

    def compute(frame, now_ns, now_mono_ns):
        result = original(frame, now_ns, now_mono_ns)
        clock.advance(duration_ns)
        owner.observe_books((_real_update(clock),))
        return result

    owner._compute_off_owner = compute  # type: ignore[method-assign]


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_actual_owner_submits_when_capture_and_screen_are_unchanged(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    frame = _real_frame(request_id="submit-ok")
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _weighted_owner(tmp_path, clock, name="submit-ok.sqlite")
    try:
        owner.enqueue_frame(gated_real_frame())
        _start(owner, "start-submit-ok")
        _enable_genuine_loop(owner, tmp_path, monkeypatch)
        _attach_ready_source(owner, frame)
        _install_real_compute(owner, clock, duration_ns=1_000_000_000)
        result = owner.enqueue_frame(frame)
        assert result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE, result.decision.reasons
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders
    finally:
        owner.close()


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_actual_owner_abstains_when_clock_advances_during_capture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    frame = _real_frame(request_id="capture-clock")
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _weighted_owner(tmp_path, clock, name="capture-clock.sqlite")
    seen = {"captured": False}

    def capture():
        seen["captured"] = True
        clock.advance(2_500_000_000)
        return owner.source.last_view

    try:
        owner.enqueue_frame(gated_real_frame())
        _start(owner, "start-capture-clock")
        _enable_genuine_loop(owner, tmp_path, monkeypatch)
        _attach_ready_source(owner, frame, capture=capture)
        _install_real_compute(owner, clock, duration_ns=1_000_000_000)
        result = owner.enqueue_frame(frame)
        assert seen["captured"] is True
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
        assert result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE or result.decision.reasons
    finally:
        owner.close()


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_actual_owner_abstains_when_capture_bbo_or_iv_changes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    frame = _real_frame(request_id="capture-bbo")
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _weighted_owner(tmp_path, clock, name="capture-bbo.sqlite")

    def capture():
        owner.source.last_view = _epoch_view(
            membership=(frame.contract.instrument_id,),
            bid="0.02",
            ask="0.05",
            iv="0.06",
        )
        return owner.source.last_view

    try:
        owner.enqueue_frame(gated_real_frame())
        _start(owner, "start-capture-bbo")
        _enable_genuine_loop(owner, tmp_path, monkeypatch)
        _attach_ready_source(owner, frame, capture=capture)
        _install_real_compute(owner, clock, duration_ns=1_000_000_000)
        owner.enqueue_frame(frame)
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_actual_owner_abstains_when_compute_or_decision_expires_after_capture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    frame = _real_frame(request_id="capture-expire")
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _weighted_owner(tmp_path, clock, name="capture-expire.sqlite")

    def capture():
        clock.advance(5_100_000_000)
        return owner.source.last_view

    try:
        owner.enqueue_frame(gated_real_frame())
        _start(owner, "start-capture-expire")
        _enable_genuine_loop(owner, tmp_path, monkeypatch)
        _attach_ready_source(owner, frame, capture=capture)
        _install_real_compute(owner, clock, duration_ns=1_000_000_000)
        owner.enqueue_frame(frame)
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()

    deadline_frame = _real_frame(request_id="decision-expire")
    deadline_clock = ControlledClock(deadline_frame.request.cutoff_ns)
    deadline_owner = _weighted_owner(tmp_path, deadline_clock, name="decision-expire.sqlite")
    try:
        deadline_owner.enqueue_frame(gated_real_frame())
        _start(deadline_owner, "start-decision-expire")
        _enable_genuine_loop(deadline_owner, tmp_path, monkeypatch)
        _attach_ready_source(deadline_owner, deadline_frame)
        _install_real_compute(deadline_owner, deadline_clock, duration_ns=1_000_000_000)
        original_persist = deadline_owner._persist_admit

        def persist(frame_arg, result, *args, **kwargs):
            if result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE:
                object.__setattr__(result.decision, "valid_until_ns", deadline_clock.utc_now_ns())
            return original_persist(frame_arg, result, *args, **kwargs)

        deadline_owner._persist_admit = persist  # type: ignore[method-assign]
        deadline_owner.enqueue_frame(deadline_frame)
        assert deadline_owner.loop is not None
        assert deadline_owner.loop.runtime.orders.orders == {}
    finally:
        deadline_owner.close()


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_actual_owner_reruns_checks_when_queued_books_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    frame = _real_frame(request_id="queued-books")
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _weighted_owner(tmp_path, clock, name="queued-books.sqlite")
    seen = {"changed": False}

    try:
        owner.enqueue_frame(gated_real_frame())
        _start(owner, "start-queued-books")
        _enable_genuine_loop(owner, tmp_path, monkeypatch)
        _attach_ready_source(owner, frame)
        _install_real_compute(owner, clock, duration_ns=1_000_000_000)
        original_prepare = owner._prepare_final_entry_submission

        def prepare(item, result):
            veto = original_prepare(item, result)
            seen["changed"] = True
            clock.advance(50_000_000)
            owner.observe_books((_real_update(clock, bid="0.02", ask="0.05", iv="0.06"),))
            return veto

        owner._prepare_final_entry_submission = prepare  # type: ignore[method-assign]
        owner.enqueue_frame(frame)
        assert seen["changed"] is True
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_actual_owner_exit_path_stays_independent_of_entry_screen(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.strategy.engine import LATENCY_V1_NS
    from test_phase8_real_runtime import _health_sample

    frame = _real_frame(request_id="exit-ok")
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _weighted_owner(tmp_path, clock, name="exit-ok.sqlite")
    try:
        owner.enqueue_frame(gated_real_frame())
        _start(owner, "start-exit-ok")
        _enable_genuine_loop(owner, tmp_path, monkeypatch)
        _attach_ready_source(owner, frame)
        _install_real_compute(owner, clock, duration_ns=1_000_000_000)
        owner.enqueue_frame(frame)
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders
        order_id = next(iter(owner.loop.runtime.orders.orders))
        clock.advance(LATENCY_V1_NS + 3)
        fill_book = gated_book(
            instrument_id=GATED_CONTRACT_ID,
            available_ns=clock.utc_now_ns(),
            bid="0.01",
            ask="0.04",
        )

        def fill() -> None:
            assert owner.loop is not None
            sample = owner.sample_clock()
            owner.loop.runtime.on_book(
                order_id,
                fill_book,
                clock=sample,
                health=_health_sample(sample),
            )

        owner.call_on_owner(fill)
        assert owner.loop.runtime.positions.open_quantity() > 0
        owner.source.membership_health = _health(())
        owner.halt_new_entries("entry veto for independent sell")
        emergency = owner.submit_command({"command_id": "em-exit-screen", "kind": "emergency_stop"})
        assert emergency.status == "applied"
        clock.advance(LATENCY_V1_NS + 10)
        assert owner.observe_books((_real_update(clock, bid="0.03", ask="0.05"),))
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and owner.loop.runtime.positions.open_quantity() > 0:
            owner.call_on_owner(lambda: owner._drain_book_updates(limit=32))
            owner.call_on_owner(owner._continue_risk_after_fault)
            time.sleep(0.01)
        assert owner.loop.runtime.positions.open_quantity() == 0
        sells = [order for order in owner.loop.runtime.orders.orders.values() if order.intent.side.value == "SELL"]
        assert sells and any(order.fills for order in sells)
        source = inspect.getsource(FixtureRuntimeOwner._auto_submit)
        assert "membership_health" not in source
        assert "missing genuine capture epoch" not in source
    finally:
        owner.close()
