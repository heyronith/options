"""Durable exact replay for permitted capture mode. No-retention reports unavailable."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.schemas import OptionContract
from optionsbeta.execution.fixture_replay import (
    _assert_dest_trace_matches_source,
    _compare_admission_outcome,
    _load_admit_effect,
    _load_all_admit_effects,
    _wait_until,
    load_recorded_events,
)
from optionsbeta.execution.owner import frame_content_digest
from optionsbeta.execution.real_owner import RealRuntimeOwner
from optionsbeta.execution.real_pipeline import RealFrame
from optionsbeta.intelligence.forecast_types import ForecastRequest
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import ResearchBook


def reconstruct_real_frame(capture_dir: Path, ref: dict[str, object]) -> RealFrame:
    path = capture_dir / str(ref["file"])
    body = json.loads(path.read_text(encoding="utf-8"))
    digest = frame_content_digest(body)
    if digest != str(body.get("digest") or "") or digest != str(ref.get("digest") or ""):
        raise ValueError("captured frame content hash does not match durable ref")
    if "option_book" not in body or "request" not in body:
        raise ValueError("no-retention sidecar cannot reconstruct a market frame")
    observed = body.get("observed_iv")
    return RealFrame(
        request=ForecastRequest.model_validate(body["request"]),
        contract=OptionContract.model_validate(body["contract"]),
        option_book=ResearchBook.model_validate(body["option_book"]),
        underlying_book=ResearchBook.model_validate(body["underlying_book"]),
        observed_iv=None if observed in {None, ""} else Decimal(str(observed)),
        source_kind=str(body.get("source_kind") or "gated_test_double"),
        synthetic=False,
    )


def replay_recorded_real_session(
    sqlite_path: Path,
    *,
    fees: VerifiedFeeSchedule,
    dest_sqlite: Path,
    load_models: bool = False,
    paper_submission_enabled: bool = True,
    pricing=None,
    forecasting=None,
    provenance_mode: str = "gated_test_double",
) -> dict[str, object]:
    events = load_recorded_events(sqlite_path)
    capture_dir = sqlite_path.with_suffix(".frames")
    frames: dict[str, RealFrame] = {}
    quotes: dict[str, RealFrame] = {}
    applied_quotes: dict[str, dict[str, object]] = {}
    admitted_refs: set[str] = set()
    admit_effects: dict[str, dict[str, object]] = {}
    applied_clocks: set[int] = set()
    for item in events:
        kind = str(item["kind"])
        body = json.loads(str(item["payload_json"]))
        if not isinstance(body, dict):
            continue
        if kind == "phase8_frame_ref":
            frames[str(item["event_key"])] = reconstruct_real_frame(capture_dir, body)
        elif kind == "phase8_quote" and body.get("file"):
            quotes[str(item["event_key"])] = reconstruct_real_frame(capture_dir, body)
        elif kind == "phase8_quote_applied":
            frame_ref = str(body.get("frame_ref") or "")
            if frame_ref:
                applied_quotes[frame_ref] = body
        elif kind == "phase8_admit":
            frame_ref = str(body.get("frame_ref") or "")
            if frame_ref:
                admitted_refs.add(frame_ref)
        elif kind == "phase8_admit_effect":
            frame_ref = str(body.get("frame_ref") or "")
            if frame_ref:
                admit_effects[frame_ref] = body
        elif kind == "phase8_clock_applied" and body.get("event_seq") is not None:
            applied_clocks.add(int(body["event_seq"]))
    if not frames:
        raise ValueError("recorded session has no durable admitted frames")
    missing_effects = [key for key in admitted_refs if key not in admit_effects]
    if missing_effects:
        raise ValueError("recorded session has admission intent without a completed execution acknowledgement")
    first = next(iter(frames.values()))
    owner = RealRuntimeOwner(
        dest_sqlite,
        fees=fees,
        paper_submission_enabled=paper_submission_enabled,
        shadow=not paper_submission_enabled,
        clock=ReplayClock(first.request.cutoff_ns),
        clock_domain_id=first.request.clock_domain,
        load_models=load_models,
        pricing=pricing,
        forecasting=forecasting,
        provenance_mode=provenance_mode,
        hold_publication=True,
    )
    owner.start()
    pending: dict[str, object] = {}
    try:
        for item in events:
            kind = str(item["kind"])
            body = json.loads(str(item["payload_json"]))
            if not isinstance(body, dict):
                continue
            if kind == "phase8_quote" and body.get("file"):
                quote_ref = str(item["event_key"])
                ack = applied_quotes.get(quote_ref)
                if ack is None:
                    raise ValueError("recorded quote is missing an applied acknowledgement")
                frame = quotes[quote_ref]
                digest = str(ack.get("digest") or owner.frame_digest(frame))
                generation = int(ack.get("generation") or 0)
                if not owner.admit_quote(frame):
                    raise RuntimeError("replay quote admission overflowed")
                _wait_until(
                    lambda digest=digest, generation=generation: owner.last_applied_quote_digest == digest
                    and (generation <= 0 or owner.last_applied_quote_generation == generation),
                    timeout_s=2.0,
                    detail="replay quote was dequeued without an applied acknowledgement",
                )
            elif kind == "phase8_frame_ref":
                pending[str(item["event_key"])] = owner.submit_frame(frames[str(item["event_key"])])
            elif kind == "phase8_clock":
                event_seq = body.get("event_seq")
                if event_seq is not None and int(event_seq) not in applied_clocks:
                    raise ValueError("recorded clock is missing a committed acknowledgement")
                owner.advance_replay(int(body["utc_ns"]))
            elif kind == "phase8_admit":
                frame_ref = str(body.get("frame_ref") or "")
                future = pending.pop(frame_ref, None)
                if future is None:
                    raise RuntimeError("recorded admission has no pending frame ref")
                recorded_utc = int(body.get("utc_ns") or 0)
                if recorded_utc > 0:
                    owner.advance_replay(recorded_utc)
                owner.release_publication()
                result = future.result(timeout=30)
                recorded_kind = str(body.get("decision_kind") or "")
                if result.decision.kind.value != recorded_kind:
                    raise RuntimeError("replay decision does not match recorded admission")
                effect = admit_effects.get(frame_ref)
                if effect is None:
                    raise ValueError("recorded admission is missing a completed execution acknowledgement")
                dest_effect = owner.call_on_owner(lambda frame_ref=frame_ref: _load_admit_effect(owner, frame_ref))  # type: ignore[arg-type]
                _compare_admission_outcome(
                    recorded_admit=body,
                    recorded_effect=effect,
                    dest_result=result,
                    dest_effect=dest_effect,
                    dest_owner=owner,  # type: ignore[arg-type]
                )
        dest_effects = owner.call_on_owner(lambda: _load_all_admit_effects(owner))  # type: ignore[arg-type]
        if owner.loop is None:
            raise RuntimeError("replay destination runtime is unavailable")
        snapshot = owner.call_on_owner(
            lambda: _assert_dest_trace_matches_source(owner.loop.runtime, dest_effects, events)  # type: ignore[union-attr]
        )
        _ = snapshot
        runtime = owner.loop.runtime
        return {
            "status": "replayed",
            "frames": len(frames),
            "orders": len(runtime.orders.orders),
            "fills": sum(len(order.fills) for order in runtime.orders.orders.values()),
            "cash": format(runtime.ledger.cash, "f"),
        }
    finally:
        owner.close()
