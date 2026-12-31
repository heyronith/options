"""HOLD/corrective membership stabilization for comment 8162370313.

Synthetic fixtures only. No authentication, paper activation, or live orders.
"""

from __future__ import annotations

from concurrent.futures import Future
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from test_phase8_real_runtime import _owner
from test_review_7876059189_evidence import SESSION, _bar
from test_review_8040517915_discovery_search import NOW_NS, _chain, _contract, _fees
from test_review_8041164522_discovery_correction import _bind_universe, _runtime
from test_review_8045626433_epoch_diagnostics import _put_option, _put_stock, _tick

from optionsbeta.activation.full_preflight import SUSTAINED_BATCHES_REQUIRED, filter_frame_to_ready
from optionsbeta.activation.monitoring import (
    MONITORING_POLICY_VERSION,
    MonitoringState,
    monitoring_policy_payload,
    select_monitored_membership,
    usable_warmup_pair,
)
from optionsbeta.activation.review import content_digest
from optionsbeta.activation.screening import ScreenQuote, ScreeningThresholds
from optionsbeta.config import load_config
from optionsbeta.core.schemas import Candle, DataQuality, OptionQuote
from optionsbeta.execution.owner import FixtureRuntimeOwner
from optionsbeta.execution.real_source import REAL_SOURCE, WebullReadOnlySource, gated_real_frame
from optionsbeta.market_data.polling import DEFAULT_POLICY
from optionsbeta.market_data.runtime import SampleView, capture_sample_view
from optionsbeta.market_data.sessions import MINUTE, last_rth_minute_end, previous_regular_session, regular_session
from optionsbeta.market_data.state import CandleObservation, Observation, Update
from optionsbeta.strategy.types import DecisionKind, ResearchDecision


def _quote(
    *,
    bid: str = "0.20",
    ask: str = "0.22",
    iv: str | None = "0.25",
    age_ns: int = 0,
    skew_ns: int = 50_000_000,
) -> ScreenQuote:
    return ScreenQuote(
        bid=Decimal(bid),
        ask=Decimal(ask),
        bid_size=10,
        ask_size=10,
        iv=None if iv is None else Decimal(iv),
        quote_age_ns=age_ns,
        skew_ns=skew_ns,
        spot=Decimal("100"),
    )


def _screen_runtime_quotes(runtime, contracts, *, now_ns: int = NOW_NS, ask: str = "0.22") -> None:
    runtime.admission = SimpleNamespace(limit=5)
    _put_stock(runtime, now_ns=now_ns)
    for contract in contracts:
        _put_option(runtime, contract, now_ns=now_ns, bid="0.20", ask=ask)


def test_policy_version_is_explicit_and_config_bound() -> None:
    config = load_config("config/system.yaml")
    payload = monitoring_policy_payload()
    assert MONITORING_POLICY_VERSION == "monitoring_retention_v1_20261228"
    assert config.membership.policy_version == MONITORING_POLICY_VERSION
    assert config.membership.initial_retention_minutes == 32
    assert payload["spread_improvement"] == "0.05"
    digest = content_digest(config.model_dump(mode="json"))
    assert digest != "c5e9c81e3f959b311b669d7fdfac36c1778578eb81ed48617489bbad682d6047"
    assert ScreeningThresholds().max_relative_spread == Decimal("0.35")


def test_temporary_wide_spread_and_stale_quote_retain_monitored_members() -> None:
    members = tuple(_contract(f"M{i}", str(100 + i)) for i in range(3))
    quotes = {item.instrument_id: _quote() for item in members}
    selected, state, verdicts = select_monitored_membership(
        members,
        quotes,
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=(),
    )
    assert tuple(item.instrument_id for item in selected) == tuple(item.instrument_id for item in members)
    assert all(verdicts[item.instrument_id].eligible for item in members)

    later = NOW_NS + 30_000_000_000
    wide = {
        members[0].instrument_id: _quote(bid="0.10", ask="0.40"),
        members[1].instrument_id: _quote(age_ns=5_000_000_000),
        members[2].instrument_id: _quote(),
    }
    retained, state, verdicts = select_monitored_membership(
        members,
        wide,
        now_ns=later,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=tuple(item.instrument_id for item in selected),
        state=state,
    )
    assert tuple(item.instrument_id for item in retained) == tuple(item.instrument_id for item in members)
    assert verdicts[members[0].instrument_id].eligible is False
    assert "relative_spread_above_threshold" in verdicts[members[0].instrument_id].reasons
    assert verdicts[members[1].instrument_id].eligible is False
    assert verdicts[members[2].instrument_id].eligible is True
    assert state.members[members[0].instrument_id].admitted_ns == NOW_NS


def test_hard_headroom_removes_member_but_missing_quote_does_not() -> None:
    live = _contract("LIVE", "100")
    missing = _contract("MISS", "101")
    quotes = {live.instrument_id: _quote(), missing.instrument_id: _quote()}
    selected, state, _ = select_monitored_membership(
        (live, missing),
        quotes,
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=(),
    )
    retained, state, verdicts = select_monitored_membership(
        (live, missing),
        {live.instrument_id: _quote()},
        now_ns=NOW_NS + MINUTE,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=tuple(item.instrument_id for item in selected),
        state=state,
    )
    assert {item.instrument_id for item in retained} == {"LIVE", "MISS"}
    assert verdicts["MISS"].eligible is False

    expired_now = live.decision_end_ns - 60_000_000_000
    kept, _, _ = select_monitored_membership(
        (live, missing),
        {live.instrument_id: _quote(), missing.instrument_id: _quote()},
        now_ns=expired_now,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=("LIVE", "MISS"),
        state=state,
    )
    assert kept == ()


def test_missing_pair_for_five_minutes_replaces_only_with_screened_challenger() -> None:
    held = _contract("HOLD", "100")
    challenger = _contract("NEW", "101")
    state = MonitoringState()
    selected, state, _ = select_monitored_membership(
        (held, challenger),
        {held.instrument_id: _quote(), challenger.instrument_id: _quote(bid="0.30", ask="0.33")},
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=(),
        capacity=1,
        state=state,
    )
    assert tuple(item.instrument_id for item in selected) == ("HOLD",)
    now = NOW_NS
    retained = selected
    for _ in range(6):
        now += MINUTE
        retained, state, _ = select_monitored_membership(
            (held, challenger),
            {challenger.instrument_id: _quote()},
            now_ns=now,
            cash=Decimal("50"),
            fees=_fees(),
            prior_ids=tuple(item.instrument_id for item in retained),
            state=state,
            capacity=1,
        )
    assert tuple(item.instrument_id for item in retained) == ("NEW",)
    assert state.missing_pair_replacements >= 1


def test_runtime_temporary_screen_failure_does_not_drop_membership() -> None:
    contracts = _chain(8)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    members = contracts[:3]
    runtime.state.replace(("AAPL",), members)
    _screen_runtime_quotes(runtime, members)
    first = runtime._screened_or_nearest(
        {"AAPL": Decimal("250")},
        {"AAPL": NOW_NS},
        now=NOW_NS,
        mono=0,
    )
    runtime._apply_membership(first, NOW_NS)
    assert set(runtime.membership_ids) == {item.instrument_id for item in members}
    before = runtime.membership_ids
    _put_option(runtime, members[0], now_ns=NOW_NS + 1, bid="0.10", ask="0.40")
    later = runtime._screened_or_nearest(
        {"AAPL": Decimal("250")},
        {"AAPL": NOW_NS},
        now=NOW_NS + 1,
        mono=1,
    )
    assert set(item.instrument_id for item in later) == set(before)
    runtime._apply_membership(later, NOW_NS + 1)
    assert members[0].instrument_id in runtime.membership_ids
    assert runtime.entry_verdicts[members[0].instrument_id].eligible is False


def test_retained_ineligible_member_keeps_warmup_series() -> None:
    contracts = _chain(8)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    members = contracts[:2]
    runtime.state.replace(("AAPL",), members)
    runtime._apply_membership(members, NOW_NS)
    source = WebullReadOnlySource(runtime=runtime, shortlist=tuple(item.instrument_id for item in members))
    view = capture_sample_view(runtime, None, symbols=("AAPL",))
    source._last_stream_generation = int(view.stream_generation)
    source._last_stock_generation = int(view.stock_generation)
    source._last_series_generation = int(view.state_generation)
    source._last_clock_generation = int(getattr(view, "clock_generation", 0) or 0)
    admission = runtime.member_admission[members[0].instrument_id]
    with source._series_lock:
        rows = [(NOW_NS - (8 - i) * MINUTE, NOW_NS, NOW_NS, Decimal("0.22")) for i in range(8)]
        source._iv[members[0].instrument_id] = list(rows)
        source._premium[members[0].instrument_id] = list(rows)
        source._series_admission[members[0].instrument_id] = admission
    _screen_runtime_quotes(runtime, members)
    _put_option(runtime, members[0], now_ns=NOW_NS + 2, bid="0.10", ask="0.40")
    selected = runtime._screened_or_nearest(
        {"AAPL": Decimal("250")},
        {"AAPL": NOW_NS},
        now=NOW_NS + 2,
        mono=2,
    )
    runtime._apply_membership(selected, NOW_NS + 2)
    after = capture_sample_view(runtime, None, symbols=("AAPL",))
    source._maybe_clear_series_on_generation(after)
    assert members[0].instrument_id in source._iv
    assert runtime.member_admission[members[0].instrument_id] == admission


def test_entry_ready_requires_current_full_screen_even_when_warm() -> None:
    member = _contract("WARM", "100")
    source = WebullReadOnlySource(runtime=None, shortlist=(member.instrument_id,))
    source._connected = True
    today_open = NOW_NS - 40 * MINUTE
    bars = tuple(_bar(today_open + i * MINUTE) for i in range(40))
    cutoff = bars[-1].candle.end_ns
    quote = Observation(
        OptionQuote(
            instrument_id=member.instrument_id,
            symbol=member.option_symbol,
            timestamp_ns=cutoff,
            bid="0.10",
            ask="0.40",
            bid_size=10,
            ask_size=10,
            implied_volatility="0.25",
            data_quality=DataQuality.SYNTHETIC,
        ),
        cutoff,
        "synthetic",
        available_ns=cutoff,
        requested_ns=cutoff,
    )
    snap = SimpleNamespace(contract=member, option=quote)
    view = SimpleNamespace(
        coverage=SimpleNamespace(cutoff_ns=cutoff, observational=(snap,), clock_ok=True),
        candles=lambda symbol: bars if symbol == "AAPL" else (),
        state_generation=1,
        stream_generation=1,
        stock_generation=1,
        clock_generation=0,
        membership_ids=(member.instrument_id,),
        dynamic_membership=True,
        synthetic=False,
        entry_verdicts=((member.instrument_id, False, ("relative_spread_above_threshold",)),),
        pinned_ids=(),
        member_admission=((member.instrument_id, 1),),
        membership_generation=1,
    )
    with source._series_lock:
        rows = [(cutoff - (32 - i) * MINUTE, cutoff, cutoff, Decimal("0.25")) for i in range(32)]
        source._iv[member.instrument_id] = list(rows)
        source._premium[member.instrument_id] = list(rows)
        source._series_admission[member.instrument_id] = 1
    source.last_view = view
    health = source.membership_health(now_ns=cutoff, view=view)
    assert member.instrument_id not in health.ready_ids
    assert member.instrument_id in health.ineligible_ids

    tight = Observation(
        OptionQuote(
            instrument_id=member.instrument_id,
            symbol=member.option_symbol,
            timestamp_ns=cutoff,
            bid="0.20",
            ask="0.22",
            bid_size=10,
            ask_size=10,
            implied_volatility="0.25",
            data_quality=DataQuality.SYNTHETIC,
        ),
        cutoff,
        "synthetic",
        available_ns=cutoff,
        requested_ns=cutoff,
    )
    view.entry_verdicts = ((member.instrument_id, True, ()),)
    view.coverage = SimpleNamespace(
        cutoff_ns=cutoff,
        observational=(SimpleNamespace(contract=member, option=tight),),
        clock_ok=True,
    )
    ready = source.membership_health(now_ns=cutoff, view=view)
    # Underlying bars may still be short of 256; entry screen pass is necessary but not sufficient.
    assert member.instrument_id not in ready.ineligible_ids


def test_genuine_submit_abstains_when_retained_member_is_not_entry_eligible(tmp_path: Path, monkeypatch) -> None:
    reached = {"called": False}

    def _parent(self, tick, decision):
        reached["called"] = True
        return {"submitted": True, "order_id": tick.order_id, "approved": True, "reasons": [], "order_state": None}

    monkeypatch.setattr("optionsbeta.execution.owner.FixtureRuntimeOwner._auto_submit", _parent)
    owner = _owner(tmp_path, name="entry-screen.sqlite")
    try:
        owner.provenance_mode = REAL_SOURCE
        owner.source = SimpleNamespace(
            last_view=SimpleNamespace(
                stream_generation=1,
                stock_generation=1,
                clock_generation=0,
                membership_ids=("WARM",),
                membership_generation=1,
                member_admission=(("WARM", 1),),
                dynamic_membership=True,
            ),
            shortlist=("WARM",),
            membership_health=lambda **kwargs: SimpleNamespace(ready_ids=()),
        )
        owner._scored_source_epoch = (
            1,
            1,
            0,
            ("WARM",),
            1,
            (("WARM", 1),),
        )
        owner._scored_ready_ids = ("WARM",)
        decision = ResearchDecision(
            kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
            instrument_id="WARM",
            horizon_seconds=60,
            buy_limit="0.22",
            valid_until_ns=NOW_NS + 1_000_000_000,
            quantity=1,
        )
        result = owner._auto_submit(_tick(), decision)
        assert reached["called"] is False
        assert result["submitted"] is False
        assert result["reasons"] in (
            ["retained member is not currently entry-eligible"],
            ["entry-eligible set changed after scoring; abstain"],
        )
    finally:
        owner.close()


def _session_bar(start: int, session) -> CandleObservation:
    candle = Candle(
        instrument_id="AAPL",
        start_ns=start,
        end_ns=start + MINUTE,
        open=Decimal("250"),
        high=Decimal("250"),
        low=Decimal("250"),
        close=Decimal("250"),
        volume=Decimal("1"),
        is_complete=True,
        data_quality=DataQuality.COMPLETE_FIELDS,
    )
    return CandleObservation(candle, start + MINUTE, start + MINUTE, "synthetic", "aapl", session, 1)


def _context_bars(cutoff: int) -> tuple[CandleObservation, ...]:
    from datetime import date

    today = regular_session(date(2026, 12, 24))
    prior = previous_regular_session(date(2026, 12, 24))
    assert today is not None and prior is not None
    last_end = last_rth_minute_end(cutoff)
    assert last_end is not None
    live = []
    end = last_end
    while end - MINUTE >= today.open_ns and len(live) < 256:
        live.append(end - MINUTE)
        end -= MINUTE
    live.reverse()
    need_prior = max(0, 256 - len(live))
    prior_starts = [prior.close_ns - (need_prior - i) * MINUTE for i in range(need_prior)]
    return tuple(_session_bar(start, prior.day) for start in prior_starts) + tuple(
        _session_bar(start, today.day) for start in live
    )


def _option_obs(contract, *, now_ns: int, bid: str = "0.20", ask: str = "0.22") -> Observation:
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
            data_quality=DataQuality.SYNTHETIC,
        ),
        now_ns,
        "synthetic",
        available_ns=now_ns,
        requested_ns=now_ns,
    )


def _health_view(member, *, cutoff: int, bars, bid: str = "0.20", ask: str = "0.22", eligible: bool = True, stream_generation: int = 1):
    quote = _option_obs(member, now_ns=cutoff, bid=bid, ask=ask)
    snap = SimpleNamespace(contract=member, option=quote, cutoff_ns=cutoff)
    return SimpleNamespace(
        coverage=SimpleNamespace(cutoff_ns=cutoff, observational=(snap,), clock_ok=True),
        candles=lambda symbol: bars if symbol == "AAPL" else (),
        state_generation=1,
        stream_generation=stream_generation,
        stock_generation=1,
        clock_generation=0,
        membership_ids=(member.instrument_id,),
        dynamic_membership=True,
        synthetic=False,
        entry_verdicts=((member.instrument_id, eligible, () if eligible else ("relative_spread_above_threshold",)),),
        pinned_ids=(),
        member_admission=((member.instrument_id, 1),),
        membership_generation=1,
    )


def test_stale_quote_is_not_a_usable_warmup_pair() -> None:
    assert usable_warmup_pair(_quote()) is True
    assert usable_warmup_pair(_quote(age_ns=5_000_000_000)) is False
    assert usable_warmup_pair(_quote(bid="0.10", ask="0.40")) is True


def test_capture_recomputes_current_entry_verdicts_without_reselection() -> None:
    contracts = _chain(8)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    members = contracts[:2]
    runtime.state.replace(("AAPL",), members)
    _screen_runtime_quotes(runtime, members)
    selected = runtime._screened_or_nearest(
        {"AAPL": Decimal("250")},
        {"AAPL": NOW_NS},
        now=NOW_NS,
        mono=0,
    )
    runtime._apply_membership(selected, NOW_NS)
    assert runtime.entry_verdicts[members[0].instrument_id].eligible is True
    runtime.clock.advance(1)
    later = runtime.clock.utc_now_ns()
    _put_stock(runtime, now_ns=later)
    _put_option(runtime, members[0], now_ns=later, bid="0.10", ask="0.40")
    view = capture_sample_view(runtime, None, symbols=("AAPL",))
    verdicts = {instrument_id: eligible for instrument_id, eligible, _ in view.entry_verdicts}
    assert members[0].instrument_id in runtime.membership_ids
    assert verdicts[members[0].instrument_id] is False


def test_accelerated_warmup_survives_intermittent_screen_failures_without_preflight() -> None:
    """Policy-level warmup fixture. Does not execute production preflight or submission."""
    member = _contract("WARM", "100")
    runtime = _runtime()
    _bind_universe(runtime, (member,))
    runtime.state.replace(("AAPL",), (member,))
    runtime._apply_membership((member,), NOW_NS)
    source = WebullReadOnlySource(runtime=runtime, shortlist=(member.instrument_id,))
    source._connected = True
    retained = (member,)
    state = MonitoringState()
    for index in range(33):
        now = NOW_NS + index * MINUTE - 1_000_000_000 if index else NOW_NS
        wide = index % 3 == 1
        quotes = {member.instrument_id: _quote(bid="0.10", ask="0.40") if wide else _quote()}
        retained, state, verdicts = select_monitored_membership(
            (member,),
            quotes,
            now_ns=now,
            cash=Decimal("50"),
            fees=_fees(),
            prior_ids=tuple(item.instrument_id for item in retained),
            state=state,
        )
        assert tuple(item.instrument_id for item in retained) == (member.instrument_id,)
        snap = SimpleNamespace(
            contract=member,
            option=_option_obs(member, now_ns=now, bid="0.10" if wide else "0.20", ask="0.40" if wide else "0.22"),
            cutoff_ns=now,
        )
        source._ingest_snapshot(snap)
        source._series_admission[member.instrument_id] = 1
    cutoff = NOW_NS + 32 * MINUTE
    bars = _context_bars(cutoff)
    view = _health_view(member, cutoff=cutoff, bars=bars, eligible=True)
    source.last_view = view
    source._maybe_clear_series_on_generation(view)
    health = source.membership_health(now_ns=cutoff, min_option_points=32, view=view)
    assert dict(source.warmup_status(now_ns=cutoff, min_option_points=32, view=view).option_points)[member.instrument_id] >= 32
    assert member.instrument_id in health.ready_ids

    cycles = []
    for step in range(SUSTAINED_BATCHES_REQUIRED):
        cycle_cut = cutoff + (step + 1) * 1_000_000_000
        cycle_view = _health_view(member, cutoff=cycle_cut, bars=_context_bars(cycle_cut), eligible=True)
        source.last_view = cycle_view
        cycle_health = source.membership_health(now_ns=cycle_cut, min_option_points=32, view=cycle_view)
        assert member.instrument_id in cycle_health.ready_ids
        frame = gated_real_frame()
        filtered = filter_frame_to_ready(
            frame,
            tuple(item for item in cycle_health.ready_ids if item == frame.contract.instrument_id) or (frame.contract.instrument_id,),
        )
        cycles.append((cycle_cut, filtered.contract.instrument_id, tuple(cycle_health.ready_ids)))
    assert len({item[0] for item in cycles}) == SUSTAINED_BATCHES_REQUIRED


def test_true_missing_minute_cannot_fake_readiness() -> None:
    member = _contract("GAP", "100")
    source = WebullReadOnlySource(runtime=None, shortlist=(member.instrument_id,))
    source._connected = True
    for index in range(33):
        if index == 10:
            continue
        now = NOW_NS + index * MINUTE - 1_000_000_000 if index else NOW_NS
        source._ingest_snapshot(
            SimpleNamespace(contract=member, option=_option_obs(member, now_ns=now), cutoff_ns=now)
        )
        source._series_admission[member.instrument_id] = 1
    cutoff = NOW_NS + 32 * MINUTE
    view = _health_view(member, cutoff=cutoff, bars=_context_bars(cutoff), eligible=True)
    source.last_view = view
    health = source.membership_health(now_ns=cutoff, min_option_points=32, view=view)
    points = dict(source.warmup_status(now_ns=cutoff, min_option_points=32, view=view).option_points)[member.instrument_id]
    assert points < 32
    assert member.instrument_id not in health.ready_ids


def test_reconnect_and_admission_reset_clear_warmup() -> None:
    member = _contract("RESET", "100")
    source = WebullReadOnlySource(runtime=None, shortlist=(member.instrument_id,))
    source._connected = True
    cutoff = NOW_NS + 32 * MINUTE
    bars = _context_bars(cutoff)
    view = _health_view(member, cutoff=cutoff, bars=bars)
    source._maybe_clear_series_on_generation(view)
    for index in range(33):
        now = NOW_NS + index * MINUTE - 1_000_000_000 if index else NOW_NS
        source._ingest_snapshot(
            SimpleNamespace(contract=member, option=_option_obs(member, now_ns=now), cutoff_ns=now)
        )
        source._series_admission[member.instrument_id] = 1
    warmed = source.membership_health(now_ns=cutoff, min_option_points=32, view=view)
    assert member.instrument_id in warmed.ready_ids
    broken = _health_view(member, cutoff=cutoff, bars=bars, stream_generation=2)
    source._maybe_clear_series_on_generation(broken)
    reset = source.membership_health(now_ns=cutoff, min_option_points=32, view=broken)
    assert member.instrument_id not in reset.ready_ids
    source._series_admission[member.instrument_id] = 1
    for index in range(33):
        now = NOW_NS + index * MINUTE - 1_000_000_000 if index else NOW_NS
        source._ingest_snapshot(
            SimpleNamespace(contract=member, option=_option_obs(member, now_ns=now), cutoff_ns=now)
        )
    readmit = SimpleNamespace(**{**broken.__dict__, "member_admission": ((member.instrument_id, 2),), "stream_generation": 2})
    source._maybe_clear_series_on_generation(readmit)
    after = source.membership_health(now_ns=cutoff, min_option_points=32, view=readmit)
    assert member.instrument_id not in after.ready_ids


def test_missing_pair_without_challenger_keeps_degraded_member() -> None:
    held = _contract("HOLD", "100")
    state = MonitoringState()
    selected, state, _ = select_monitored_membership(
        (held,),
        {held.instrument_id: _quote()},
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=(),
        state=state,
    )
    retained = selected
    now = NOW_NS
    for _ in range(6):
        now += MINUTE
        retained, state, verdicts = select_monitored_membership(
            (held,),
            {},
            now_ns=now,
            cash=Decimal("50"),
            fees=_fees(),
            prior_ids=tuple(item.instrument_id for item in retained),
            state=state,
        )
    assert tuple(item.instrument_id for item in retained) == ("HOLD",)
    assert verdicts["HOLD"].eligible is False


def test_persistent_screen_failure_replaces_after_initial_retention() -> None:
    held = _contract("OLD", "100")
    challenger = _contract("NEW", "101")
    state = MonitoringState()
    selected, state, _ = select_monitored_membership(
        (held, challenger),
        {held.instrument_id: _quote(), challenger.instrument_id: _quote(bid="0.30", ask="0.33")},
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=(),
        capacity=1,
        state=state,
    )
    assert tuple(item.instrument_id for item in selected) == ("OLD",)
    now = NOW_NS + 32 * MINUTE
    retained, state, _ = select_monitored_membership(
        (held, challenger),
        {held.instrument_id: _quote(), challenger.instrument_id: _quote()},
        now_ns=now,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=("OLD",),
        capacity=1,
        state=state,
    )
    now += 5 * MINUTE
    retained, state, _ = select_monitored_membership(
        (held, challenger),
        {held.instrument_id: _quote(bid="0.10", ask="0.40"), challenger.instrument_id: _quote()},
        now_ns=now,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=tuple(item.instrument_id for item in retained),
        capacity=1,
        state=state,
    )
    now += 5 * MINUTE
    retained, state, _ = select_monitored_membership(
        (held, challenger),
        {held.instrument_id: _quote(bid="0.10", ask="0.40"), challenger.instrument_id: _quote()},
        now_ns=now,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=tuple(item.instrument_id for item in retained),
        capacity=1,
        state=state,
    )
    assert tuple(item.instrument_id for item in retained) == ("NEW",)
    assert state.screen_fail_replacements >= 1


def test_held_member_stays_pinned_when_entry_ineligible() -> None:
    held = _contract("HELD", "100")
    other = _contract("OTHER", "101")
    selected, state, _ = select_monitored_membership(
        (held, other),
        {held.instrument_id: _quote(), other.instrument_id: _quote()},
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=(),
        held_ids=("HELD",),
    )
    retained, _, verdicts = select_monitored_membership(
        (held, other),
        {held.instrument_id: _quote(bid="0.10", ask="0.40"), other.instrument_id: _quote()},
        now_ns=NOW_NS + MINUTE,
        cash=Decimal("50"),
        fees=_fees(),
        prior_ids=tuple(item.instrument_id for item in selected),
        held_ids=("HELD",),
        state=state,
    )
    assert "HELD" in {item.instrument_id for item in retained}
    assert verdicts["HELD"].eligible is False


def test_genuine_submit_allows_currently_ready_member(tmp_path: Path, monkeypatch) -> None:
    reached = {"called": False}

    def _parent(self, tick, decision):
        reached["called"] = True
        return {"submitted": True, "order_id": tick.order_id, "approved": True, "reasons": [], "order_state": None}

    monkeypatch.setattr("optionsbeta.execution.owner.FixtureRuntimeOwner._auto_submit", _parent)
    owner = _owner(tmp_path, name="entry-ready.sqlite")
    try:
        owner.provenance_mode = REAL_SOURCE
        owner.source = SimpleNamespace(
            last_view=SimpleNamespace(
                stream_generation=1,
                stock_generation=1,
                clock_generation=0,
                membership_ids=("WARM",),
                membership_generation=1,
                member_admission=(("WARM", 1),),
                dynamic_membership=True,
            ),
            shortlist=("WARM",),
            membership_health=lambda **kwargs: SimpleNamespace(ready_ids=("WARM",)),
        )
        owner._scored_source_epoch = (1, 1, 0, ("WARM",), 1, (("WARM", 1),))
        owner._scored_ready_ids = ("WARM",)
        decision = ResearchDecision(
            kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
            instrument_id="WARM",
            horizon_seconds=60,
            buy_limit="0.22",
            valid_until_ns=NOW_NS + 1_000_000_000,
            quantity=1,
        )
        result = owner._auto_submit(_tick(), decision)
        assert reached["called"] is True
        assert result["submitted"] is True
    finally:
        owner.close()


def test_exit_path_is_not_gated_by_entry_screen() -> None:
    import inspect

    fixture = inspect.getsource(FixtureRuntimeOwner._auto_submit)
    real = inspect.getsource(
        __import__("optionsbeta.execution.real_owner", fromlist=["RealRuntimeOwner"])
    )
    submit = inspect.getsource(
        __import__("optionsbeta.execution.real_owner", fromlist=["RealRuntimeOwner"]).RealRuntimeOwner._auto_submit
    )
    assert "membership_health" not in fixture
    assert "membership_health" in real
    assert "_capture_view" not in submit
    assert "RESEARCH_PAPER_CANDIDATE" in real


def test_probe_rotation_and_readmit_fence_still_hold() -> None:
    contracts = _chain(12)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    original = contracts[:4]
    runtime._apply_membership(original, NOW_NS)
    before = capture_sample_view(runtime, None, symbols=("AAPL",))
    runtime._apply_membership(original[1:], NOW_NS)
    runtime._apply_membership(original, NOW_NS)
    after = capture_sample_view(runtime, None, symbols=("AAPL",))
    assert after.membership_ids == before.membership_ids
    assert after.membership_generation != before.membership_generation
    assert after.member_admission != before.member_admission
