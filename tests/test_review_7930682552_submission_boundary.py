"""Paper-only submission boundary regressions for independent review 7930682552.

All observations are labeled gated test doubles. They are synthetic engineering
evidence and are not genuine Webull observations.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from optionsbeta.execution.real_source import gated_real_frame
from optionsbeta.strategy.types import DecisionKind
from test_review_7926666770_compute_budget import ControlledClock, _install_compute, _owner, _start, _update

pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 to run local model weights",
)


def _events(owner, kinds: set[str]) -> list[dict[str, object]]:
    return owner.call_on_owner(
        lambda: [
            {"kind": event["kind"], **json.loads(event["payload_json"])}
            for event in owner._store.list_events()
            if event["kind"] in kinds
        ]
    )


def test_clock_advance_during_final_queue_drain_is_checked_before_submission(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock, name="drain-clock.sqlite")
    seen: dict[str, object] = {}
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-drain-clock")
        _install_compute(owner, clock, duration_ns=1_000_000_000)
        original_persist = owner._persist_admit
        original_drain = owner._drain_book_updates
        state = {"admission_persisted": False}

        def persist(*args, **kwargs):
            value = original_persist(*args, **kwargs)
            state["admission_persisted"] = True
            return value

        def drain(*, limit: int) -> None:
            original_drain(limit=limit)
            if state["admission_persisted"] and not seen.get("advanced"):
                seen["advanced"] = True
                # The quote becomes older than 2 s while the final queue drain runs.
                clock.advance(2_500_000_000)
                owner.observe_books((_update(clock, bid="0.02", ask="0.05"),))

        owner._persist_admit = persist  # type: ignore[method-assign]
        owner._drain_book_updates = drain  # type: ignore[method-assign]
        original_submit = owner._auto_submit

        def submit(tick, decision):
            seen["submitted_tick_utc_ns"] = tick.clock.utc_ns
            return original_submit(tick, decision)

        owner._auto_submit = submit  # type: ignore[method-assign]
        owner.enqueue_frame(gated_real_frame(request_id="drain-clock"))
        assert seen.get("advanced") is True
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
        effects = _events(owner, {"phase8_admit_effect"})
        assert any(
            "changed after post-compute validation" in " ".join(event.get("reasons") or [])
            or "older than 2 s" in " ".join(event.get("reasons") or [])
            or "book updates arrived" in " ".join(event.get("reasons") or [])
            or "decision validity expired before submission" in " ".join(event.get("reasons") or [])
            for event in effects
        ), effects
    finally:
        owner.close()


def test_submission_tick_uses_clock_sampled_after_final_drain(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock, name="final-tick.sqlite")
    seen: dict[str, object] = {}
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-final-tick")
        _install_compute(owner, clock, duration_ns=1_000_000_000)
        original_persist = owner._persist_admit
        original_drain = owner._drain_book_updates
        state = {"admission_persisted": False}

        def persist(*args, **kwargs):
            value = original_persist(*args, **kwargs)
            state["admission_persisted"] = True
            return value

        def drain(*, limit: int) -> None:
            original_drain(limit=limit)
            if state["admission_persisted"] and not seen.get("advanced"):
                seen["advanced"] = True
                clock.advance(100_000_000)
                seen["drain_clock_utc_ns"] = clock.utc_now_ns()

        owner._persist_admit = persist  # type: ignore[method-assign]
        owner._drain_book_updates = drain  # type: ignore[method-assign]
        original_submit = owner.loop.submit_candidate

        def submit(tick, decision, *, order_id):
            seen["tick_utc_ns"] = tick.clock.utc_ns
            seen["submit_clock_utc_ns"] = clock.utc_now_ns()
            return original_submit(tick, decision, order_id=order_id)

        owner.loop.submit_candidate = submit  # type: ignore[method-assign]
        result = owner.enqueue_frame(gated_real_frame(request_id="final-tick"))
        assert result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE, result.decision.reasons
        assert seen.get("advanced") is True
        assert seen["tick_utc_ns"] >= seen["drain_clock_utc_ns"]
        assert seen["tick_utc_ns"] == seen["submit_clock_utc_ns"]
        assert owner.loop.runtime.orders.orders
    finally:
        owner.close()


def test_post_submit_publication_delay_keeps_submitted_candidate_outcome(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock, name="post-submit.sqlite")
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-post-submit")
        _install_compute(owner, clock, duration_ns=1_000_000_000)
        original_effect = owner._persist_admit_effect

        def effect(*args, **kwargs):
            value = original_effect(*args, **kwargs)
            clock.advance(5_100_000_000)
            return value

        owner._persist_admit_effect = effect  # type: ignore[method-assign]
        result = owner.enqueue_frame(gated_real_frame(request_id="post-submit"))
        assert result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE, result.decision.reasons
        assert owner.last_pipeline is not None
        assert owner.last_pipeline.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE
        assert owner.loop is not None
        orders = list(owner.loop.runtime.orders.orders.values())
        assert orders, "simulated submission was not recorded"
        effects = _events(owner, {"phase8_admit", "phase8_admit_effect", "phase8_publication_budget"})
        admitted = [event for event in effects if event["kind"] == "phase8_admit"]
        outcomes = [event for event in effects if event["kind"] == "phase8_admit_effect"]
        latency = [event for event in effects if event["kind"] == "phase8_publication_budget"]
        assert admitted[-1]["decision_kind"] == "RESEARCH_PAPER_CANDIDATE"
        assert outcomes[-1]["decision_kind"] == "RESEARCH_PAPER_CANDIDATE"
        assert outcomes[-1]["submitted"] is True
        assert latency
        assert latency[-1]["classification"] == "post_submit_reporting_latency"
        assert latency[-1]["decision_kind"] == "RESEARCH_PAPER_CANDIDATE"
        assert latency[-1]["submitted"] is True
        assert any("5000 ms" in reason for reason in latency[-1]["reasons"])
        snapshot = owner.copy_snapshot()
        identities = snapshot.get("identities", {}) if isinstance(snapshot, dict) else {}
        if "decision_kind" in identities:
            assert identities["decision_kind"] == "RESEARCH_PAPER_CANDIDATE"
    finally:
        owner.close()
