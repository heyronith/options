"""HOLD 8045626433 corrections. Synthetic fixtures only; no authentication."""

from __future__ import annotations

import json
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace

from test_phase8_real_runtime import _owner

from test_review_8040517915_discovery_search import NOW_NS, _chain
from test_review_8041164522_discovery_correction import _bind_universe, _runtime

from optionsbeta.core.schemas import DataQuality, OptionQuote, UnderlyingQuote
from optionsbeta.execution.owner import FixtureRuntimeOwner
from optionsbeta.execution.paper_loop import LoopTick
from optionsbeta.execution.real_pipeline import SampleCycle
from optionsbeta.execution.real_source import (
    CAPTURE_EPOCH_FIELDS,
    REAL_SOURCE,
    canonical_capture_epoch,
    gated_real_frame,
)
from optionsbeta.market_data.polling import DEFAULT_POLICY
from optionsbeta.market_data.runtime import capture_sample_view
from optionsbeta.market_data.state import Observation, Update
from optionsbeta.operator import __main__ as operator_module
from optionsbeta.risk.types import ClockSample, HealthSample
from optionsbeta.strategy.types import DecisionKind, ResearchDecision


def _put_stock(runtime, *, now_ns: int = NOW_NS) -> None:
    outcome = runtime.state.put_quote(
        "AAPL",
        Observation(
            UnderlyingQuote(
                symbol="AAPL",
                timestamp_ns=now_ns,
                bid="250.00",
                ask="250.10",
                bid_size=10,
                ask_size=10,
                data_quality=DataQuality.SYNTHETIC,
            ),
            now_ns,
            "synthetic",
            available_ns=now_ns,
        ),
        max_provider_event_lag_ns=DEFAULT_POLICY.max_provider_event_lag_ns,
    )
    assert outcome is Update.ACCEPTED


def _put_option(runtime, contract, *, now_ns: int = NOW_NS, bid: str = "0.40", ask: str = "0.45") -> None:
    outcome = runtime.state.put_quote(
        contract.instrument_id,
        Observation(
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
        ),
        max_provider_event_lag_ns=DEFAULT_POLICY.max_provider_event_lag_ns,
    )
    assert outcome is Update.ACCEPTED


def _seed_screen(runtime, contracts) -> None:
    runtime._apply_membership(contracts, NOW_NS)
    _put_stock(runtime)
    for contract in contracts:
        _put_option(runtime, contract)


def _tick() -> LoopTick:
    return LoopTick(
        clock=ClockSample(utc_ns=NOW_NS, mono_ns=0, clock_domain_id="real-operator"),
        health=HealthSample(
            utc_ns=NOW_NS,
            mono_ns=0,
            clock_domain_id="real-operator",
            ready=True,
            reasons=(),
        ),
        book=None,
        order_id="epoch-gate",
    )


def _decision() -> ResearchDecision:
    return ResearchDecision(kind=DecisionKind.NO_TRADE, reasons=("epoch-gate",))


class _CycleSource:
    def __init__(self, cycles: list[SampleCycle], *, view, shortlist: tuple[str, ...] = ()):
        self._cycles = list(cycles)
        self.last_view = view
        self.shortlist = shortlist
        self._frame_epochs: dict[int, tuple[object, tuple[object, ...]]] = {}

    def record(self, frame, epoch: tuple[object, ...]) -> None:
        self._frame_epochs[id(frame)] = (frame, epoch)

    def sample_cycle(self, *, now_ns: int, now_mono_ns: int) -> SampleCycle:
        _ = now_ns, now_mono_ns
        if not self._cycles:
            return SampleCycle(frame=None, books=())
        return self._cycles.pop(0)


def _permit_parent_submit(monkeypatch) -> dict[str, bool]:
    reached = {"called": False}

    def _parent(self, tick, decision):
        reached["called"] = True
        return {
            "submitted": True,
            "order_id": tick.order_id,
            "approved": True,
            "reasons": [],
            "order_state": None,
        }

    monkeypatch.setattr(FixtureRuntimeOwner, "_auto_submit", _parent)
    return reached


def test_canonical_epoch_is_six_fields_and_shared_with_owner(tmp_path: Path) -> None:
    contracts = _chain(8)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    runtime._apply_membership(contracts[:4], NOW_NS)
    view = capture_sample_view(runtime, None, symbols=("AAPL",))
    epoch = canonical_capture_epoch(view)
    assert len(epoch) == CAPTURE_EPOCH_FIELDS
    owner = _owner(tmp_path, name="epoch-share.sqlite")
    try:
        owner.provenance_mode = REAL_SOURCE
        owner.source = SimpleNamespace(last_view=view, shortlist=())
        assert owner._source_epoch() == epoch
        assert owner._source_epoch()[:4] != epoch
    finally:
        owner.close()


def test_unchanged_six_field_epoch_permits_otherwise_valid_submission(
    tmp_path: Path, monkeypatch
) -> None:
    contracts = _chain(8)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    runtime._apply_membership(contracts[:4], NOW_NS)
    view = capture_sample_view(runtime, None, symbols=("AAPL",))
    epoch = canonical_capture_epoch(view)
    frame = gated_real_frame(request_id="epoch-ok")
    source = _CycleSource([SampleCycle(frame, ())], view=view)
    source.record(frame, epoch)
    reached = _permit_parent_submit(monkeypatch)
    owner = _owner(tmp_path, name="epoch-ok.sqlite")
    try:
        owner.provenance_mode = REAL_SOURCE
        owner.source = source
        owner.submit_frame = lambda submitted: Future()  # type: ignore[method-assign]
        owner._pump_once(source)  # type: ignore[arg-type]
        assert owner._submitted_source_epoch == epoch
        assert len(owner._submitted_source_epoch) == 6
        owner._scored_source_epoch = owner._submitted_source_epoch
        result = owner._auto_submit(_tick(), _decision())
        assert reached["called"] is True
        assert result["submitted"] is True
        assert "stale in-flight decision after generation or membership change" not in result["reasons"]
    finally:
        owner.close()


def test_same_tuple_readmit_and_changed_epoch_reject(tmp_path: Path, monkeypatch) -> None:
    contracts = _chain(8)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    original = contracts[:4]
    runtime._apply_membership(original, NOW_NS)
    before = capture_sample_view(runtime, None, symbols=("AAPL",))
    scored = canonical_capture_epoch(before)
    runtime._apply_membership(original[1:], NOW_NS)
    runtime._apply_membership(original, NOW_NS)
    after = capture_sample_view(runtime, None, symbols=("AAPL",))
    assert after.membership_ids == before.membership_ids
    assert canonical_capture_epoch(after) != scored
    reached = _permit_parent_submit(monkeypatch)
    owner = _owner(tmp_path, name="epoch-readmit.sqlite")
    try:
        owner.provenance_mode = REAL_SOURCE
        owner.source = SimpleNamespace(last_view=after, shortlist=())
        owner._scored_source_epoch = scored
        result = owner._auto_submit(_tick(), _decision())
        assert reached["called"] is False
        assert result["submitted"] is False
        assert "stale in-flight decision after generation or membership change" in result["reasons"]
        runtime.stream.generation += 1
        changed = capture_sample_view(runtime, None, symbols=("AAPL",))
        owner.source = SimpleNamespace(last_view=changed, shortlist=())
        owner._scored_source_epoch = canonical_capture_epoch(after)
        changed_result = owner._auto_submit(_tick(), _decision())
        assert changed_result["submitted"] is False
        assert "stale in-flight decision after generation or membership change" in changed_result["reasons"]
    finally:
        owner.close()


def test_coalesced_frame_keeps_its_own_epoch_and_missing_epoch_fails_closed(
    tmp_path: Path, monkeypatch
) -> None:
    contracts = _chain(8)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    runtime._apply_membership(contracts[:4], NOW_NS)
    view = capture_sample_view(runtime, None, symbols=("AAPL",))
    first_epoch = canonical_capture_epoch(view)
    runtime.stream.generation += 1
    later_view = capture_sample_view(runtime, None, symbols=("AAPL",))
    later_epoch = canonical_capture_epoch(later_view)
    assert later_epoch != first_epoch
    first = gated_real_frame(request_id="coalesce-1")
    second = gated_real_frame(request_id="coalesce-2", ask="0.05")
    source = _CycleSource(
        [
            SampleCycle(first, ()),
            SampleCycle(second, ()),
            SampleCycle(None, ()),
        ],
        view=view,
    )
    source.record(first, first_epoch)
    source.record(second, later_epoch)
    owner = _owner(tmp_path, name="epoch-coalesce.sqlite")
    futures: list[Future] = []
    try:
        owner.provenance_mode = REAL_SOURCE
        owner.source = source

        def _submit(frame):
            future: Future = Future()
            futures.append(future)
            return future

        owner.submit_frame = _submit  # type: ignore[method-assign]
        owner._pump_once(source)  # type: ignore[arg-type]
        assert owner._submitted_source_epoch == first_epoch
        source.last_view = later_view
        owner._pump_once(source)  # type: ignore[arg-type]
        assert owner.frames_coalesced == 1
        futures[0].set_result(None)
        owner._pump_once(source)  # type: ignore[arg-type]
        assert owner._submitted_source_epoch == later_epoch
        missing = gated_real_frame(request_id="missing-epoch")
        missing_source = _CycleSource([SampleCycle(missing, ())], view=later_view)
        owner._decision_future = None
        owner._last_arrival = None
        owner._pump_once(missing_source)  # type: ignore[arg-type]
        assert owner._submitted_source_epoch is None
        owner._scored_source_epoch = owner._submitted_source_epoch
        reached = _permit_parent_submit(monkeypatch)
        result = owner._auto_submit(_tick(), _decision())
        assert reached["called"] is False
        assert result["submitted"] is False
        assert "missing genuine capture epoch; entries halted" in result["reasons"]
    finally:
        owner.close()


def test_probe_only_change_does_not_veto_entry(tmp_path: Path, monkeypatch) -> None:
    contracts = _chain(40)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    members = contracts[:5]
    runtime._apply_membership(members, NOW_NS)
    before = capture_sample_view(runtime, None, symbols=("AAPL",))
    scored = canonical_capture_epoch(before)
    runtime.search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in runtime.poller.contracts.values()),
        received_symbols=tuple(item.option_symbol for item in runtime.poller.contracts.values()),
        usable_symbols=tuple(item.option_symbol for item in runtime.poller.contracts.values()),
        now_ns=NOW_NS,
    )
    runtime._apply_membership(members, NOW_NS)
    after = capture_sample_view(runtime, None, symbols=("AAPL",))
    assert canonical_capture_epoch(after) == scored
    reached = _permit_parent_submit(monkeypatch)
    owner = _owner(tmp_path, name="epoch-probe.sqlite")
    try:
        owner.provenance_mode = REAL_SOURCE
        owner.source = SimpleNamespace(last_view=after, shortlist=())
        owner._scored_source_epoch = scored
        result = owner._auto_submit(_tick(), _decision())
        assert reached["called"] is True
        assert result["submitted"] is True
    finally:
        owner.close()


def test_entry_epoch_gate_does_not_apply_to_exit_path() -> None:
    import inspect

    from optionsbeta.execution import owner as owner_module
    from optionsbeta.execution import real_owner as real_owner_module

    source = inspect.getsource(owner_module.FixtureRuntimeOwner)
    assert "missing genuine capture epoch" not in source
    assert "stale in-flight decision after generation or membership change" not in source
    real_source = inspect.getsource(real_owner_module.RealRuntimeOwner)
    assert "missing genuine capture epoch" in real_source
    assert "def _auto_submit" in real_source
    assert "_capture_view" not in inspect.getsource(real_owner_module.RealRuntimeOwner._auto_submit)


def test_same_epoch_newer_poll_recomputes_current_and_keeps_history() -> None:
    runtime = _runtime()
    contracts = _chain(4)
    _bind_universe(runtime, contracts)
    _seed_screen(runtime, contracts[:2])
    runtime.search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in contracts[:2]),
        received_symbols=tuple(item.option_symbol for item in contracts[:2]),
        usable_symbols=tuple(item.option_symbol for item in contracts[:2]),
        now_ns=NOW_NS,
        rows_received=2,
    )
    runtime.last_search_diagnostics = {
        "search_version": "stale-screen",
        "chain_epoch": runtime.search.epoch_id,
        "unique_attempted": 1,
        "current_snapshot": {"fresh_observations": 99},
        "current_screen_quotes": 99,
        "capture_ns": NOW_NS - 1,
        "historical": True,
    }
    runtime.search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in contracts[2:]),
        received_symbols=tuple(item.option_symbol for item in contracts[2:]),
        usable_symbols=(),
        now_ns=NOW_NS,
        rows_received=2,
    )
    snapshot = runtime.discovery_aggregates()
    assert snapshot["chain_epoch"] == runtime.search.epoch_id
    assert snapshot["search"]["unique_attempted"] == runtime.search.unique_attempted
    assert snapshot["search"]["unique_attempted"] != 1
    assert snapshot["search"]["current_screen_quotes"] == 2
    assert snapshot["current"]["current_screen_quotes"] == 2
    assert snapshot["historical_screen"]["current_screen_quotes"] == 99
    assert snapshot["historical_screen"]["capture_ns"] == NOW_NS - 1
    assert snapshot["capture_ns"] == NOW_NS


def test_clock_advance_beyond_freshness_clears_current_counts() -> None:
    runtime = _runtime()
    contracts = _chain(4)
    _bind_universe(runtime, contracts)
    _seed_screen(runtime, contracts[:2])
    runtime.search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in contracts[:2]),
        received_symbols=tuple(item.option_symbol for item in contracts[:2]),
        usable_symbols=tuple(item.option_symbol for item in contracts[:2]),
        now_ns=NOW_NS,
        rows_received=2,
    )
    before = runtime.discovery_aggregates()
    assert before["current"]["current_screen_quotes"] == 2
    runtime.clock.advance(3_000_000_000)
    after = runtime.discovery_aggregates()
    assert after["search"]["unique_returned"] == before["search"]["unique_returned"]
    assert after["current"]["status"] in {"empty", "unknown"}
    assert after["current"]["current_screen_quotes"] == 0
    assert after["search"]["current_screen_quotes"] == 0
    assert after["capture_ns"] == NOW_NS + 3_000_000_000


def test_missing_underlying_and_failed_owner_capture_are_explicit() -> None:
    runtime = _runtime()
    contracts = _chain(4)
    _bind_universe(runtime, contracts)
    runtime._apply_membership(contracts[:2], NOW_NS)
    for contract in contracts[:2]:
        _put_option(runtime, contract)
    snapshot = runtime.discovery_aggregates()
    assert snapshot["current"]["status"] == "empty"
    assert snapshot["current"]["reason"] == "missing_underlying_observation"
    assert snapshot["current"]["current_screen_quotes"] == 0
    unavailable = operator_module._discovery_aggregates(
        runtime,
        attempts=1,
        elapsed_s=1.0,
        last={"outcome": "waiting"},
        owner_snapshot=None,
    )
    assert unavailable["aggregates_status"] == "unavailable"
    assert unavailable["capture_ns"] is None
    assert unavailable["chain_epoch"] is None
    assert unavailable["probe_polls"] is None
    assert unavailable["current"]["status"] == "unknown"
    assert unavailable["search"] == {}


def test_public_diagnostics_emit_opaque_epoch_counts_and_actual_probe_polls() -> None:
    runtime = _runtime()
    contracts = _chain(40)
    _bind_universe(runtime, contracts)
    members = contracts[:5]
    runtime._apply_membership(members, NOW_NS)
    _put_stock(runtime)
    for contract in members:
        _put_option(runtime, contract)
    probe_ids = tuple(runtime._probe_ids)
    assert probe_ids
    probe_symbol = next(
        contract.option_symbol
        for contract in runtime.poller.contracts.values()
        if contract.instrument_id in runtime._probe_ids
    )
    runtime.poller.history.append(
        SimpleNamespace(
            requested=(probe_symbol,),
            received=(probe_symbol,),
            returned=1,
            attempts=1,
            service_ns=1,
        )
    )
    runtime.poller.history.append(
        SimpleNamespace(
            requested=(members[0].option_symbol,),
            received=(members[0].option_symbol,),
            returned=1,
            attempts=1,
            service_ns=1,
        )
    )
    snapshot = runtime.discovery_aggregates()
    assert snapshot["probe_count"] == len(probe_ids)
    assert snapshot["probe_polls"] == 1
    assert snapshot["probe_polls"] != snapshot["probe_count"]
    aggregates = operator_module._discovery_aggregates(
        runtime,
        attempts=2,
        elapsed_s=2.0,
        last={"outcome": "waiting"},
        owner_snapshot=snapshot,
    )
    encoded = json.dumps(aggregates, sort_keys=True)
    assert aggregates["chain_epoch"] == runtime.search.epoch_id
    assert isinstance(aggregates["chain_epoch"], int)
    assert aggregates["probe_polls"] == 1
    assert "membership_ids" not in encoded
    for contract in contracts:
        assert contract.instrument_id not in encoded
        assert contract.option_symbol not in encoded
    for instrument_id in runtime.membership_ids:
        assert instrument_id not in encoded
