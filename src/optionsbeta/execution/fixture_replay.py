"""Independent fixture replay from durable synthetic frame refs and journal events."""

from __future__ import annotations

import json
import time
from decimal import Decimal
from pathlib import Path

from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.schemas import OptionContract
from optionsbeta.execution.fixture_pipeline import FixtureFrame
from optionsbeta.execution.owner import (
    FixtureRuntimeOwner,
    frame_content_digest,
    production_storage_budgets,
)
from optionsbeta.intelligence.forecast_types import ForecastRequest
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.sqlite_store import SqliteOperationalStore
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import ResearchBook


def load_recorded_events(sqlite_path: Path) -> tuple[dict[str, object], ...]:
    store = SqliteOperationalStore(
        sqlite_path,
        fence=make_fence(sqlite_path.with_suffix(".catalog.json")),
        budgets=production_storage_budgets(load_config("config/system.yaml")),
    )
    store.open()
    try:
        return tuple(store.list_events())
    finally:
        store.close()


def reconstruct_frame(capture_dir: Path, ref: dict[str, object]) -> FixtureFrame:
    path = capture_dir / str(ref["file"])
    body = json.loads(path.read_text(encoding="utf-8"))
    digest = frame_content_digest(body)
    if digest != str(body.get("digest") or "") or digest != str(ref.get("digest") or ""):
        raise ValueError("captured frame content hash does not match durable ref")
    if str(body.get("fee_version") or "") != str(ref.get("fee_version") or ""):
        raise ValueError("captured frame fee identity does not match durable ref")
    if str(body.get("policy_id") or "") != str(ref.get("policy_id") or ""):
        raise ValueError("captured frame policy identity does not match durable ref")
    if str(ref.get("fee_version") or "") and str(body.get("fee_version") or "") != str(ref.get("fee_version")):
        raise ValueError("captured fee version mismatch")
    return FixtureFrame(
        request=ForecastRequest.model_validate(body["request"]),
        contract=OptionContract.model_validate(body["contract"]),
        option_book=ResearchBook.model_validate(body["option_book"]),
        underlying_book=ResearchBook.model_validate(body["underlying_book"]),
        observed_iv=Decimal(str(body["observed_iv"])),
        synthetic=True,
    )


def _wait_until(predicate, *, timeout_s: float, detail: str) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        if predicate():
            return
        if time.monotonic() > deadline:
            raise RuntimeError(detail)
        time.sleep(0.005)


def replay_recorded_session(
    sqlite_path: Path,
    *,
    fees: VerifiedFeeSchedule,
    dest_sqlite: Path,
    load_models: bool = False,
    paper_submission_enabled: bool = True,
) -> dict[str, object]:
    events = load_recorded_events(sqlite_path)
    capture_dir = sqlite_path.with_suffix(".frames")
    captured_fee = None
    captured_policy = None
    frames: dict[str, FixtureFrame] = {}
    quotes: dict[str, FixtureFrame] = {}
    applied_quotes: dict[str, dict[str, object]] = {}
    admitted_refs: set[str] = set()
    admit_effects: dict[str, dict[str, object]] = {}
    applied_clocks: set[int] = set()
    recorded_clocks: set[int] = set()
    command_status: dict[str, str] = {}
    for item in events:
        kind = str(item["kind"])
        body = json.loads(str(item["payload_json"]))
        if kind == "phase8_frame_ref":
            frame = reconstruct_frame(capture_dir, body)
            if captured_fee is None:
                captured_fee = str(body.get("fee_version") or "")
                captured_policy = str(body.get("policy_id") or "")
            elif str(body.get("fee_version") or "") != captured_fee or str(body.get("policy_id") or "") != captured_policy:
                raise ValueError("recorded session fee or policy identity is inconsistent")
            frames[str(item["event_key"])] = frame
        elif kind == "phase8_quote" and body.get("file"):
            quotes[str(item["event_key"])] = reconstruct_frame(capture_dir, body)
            if captured_fee is None:
                captured_fee = str(body.get("fee_version") or "")
                captured_policy = str(body.get("policy_id") or "")
        elif kind == "phase8_quote_applied":
            frame_ref = str(body.get("frame_ref") or "")
            if not frame_ref:
                raise ValueError("recorded quote acknowledgement is missing a frame ref")
            applied_quotes[frame_ref] = body
        elif kind == "phase8_admit":
            frame_ref = str(body.get("frame_ref") or "")
            if not frame_ref:
                raise ValueError("recorded admission is missing a frame ref")
            admitted_refs.add(frame_ref)
        elif kind == "phase8_admit_effect":
            frame_ref = str(body.get("frame_ref") or "")
            if not frame_ref:
                raise ValueError("recorded admission effect is missing a frame ref")
            admit_effects[frame_ref] = body
        elif kind == "phase8_clock" and body.get("event_seq") is not None:
            recorded_clocks.add(int(body["event_seq"]))
        elif kind == "phase8_clock_applied" and body.get("event_seq") is not None:
            applied_clocks.add(int(body["event_seq"]))
        elif kind == "phase8_command":
            command_id = str(body.get("command_id") or "")
            result = body.get("result")
            if command_id and isinstance(result, dict):
                command_status[command_id] = str(result.get("status") or "")
    if not frames:
        raise ValueError("recorded session has no durable admitted frames")
    missing_quotes = [key for key in quotes if key not in applied_quotes]
    if missing_quotes:
        raise ValueError("recorded session has captured quotes without applied acknowledgements")
    missing_admits = [key for key in frames if key not in admitted_refs]
    if missing_admits:
        raise ValueError("recorded session has captured frames without durable admission")
    missing_effects = [key for key in admitted_refs if key not in admit_effects]
    if missing_effects:
        raise ValueError("recorded session has admission intent without a completed execution acknowledgement")
    missing_clocks = [seq for seq in recorded_clocks if seq not in applied_clocks]
    if missing_clocks:
        raise ValueError("recorded session has clock intent without a committed acknowledgement")
    if captured_fee and fees.version != captured_fee:
        raise ValueError("supplied fee version does not match captured fee version")
    if captured_policy and captured_policy != "research_paper_v1":
        raise ValueError("captured policy identity is not the fixed research_paper_v1 assumption")
    first_frame = next(iter(frames.values()))
    owner = FixtureRuntimeOwner(
        dest_sqlite,
        fees=fees,
        paper_submission_enabled=paper_submission_enabled,
        shadow=not paper_submission_enabled,
        clock=ReplayClock(first_frame.request.cutoff_ns),
        load_models=load_models,
        models_root=Path(__file__).resolve().parents[3],
        hold_publication=True,
    )
    owner.start()
    try:
        decisions: list[dict[str, object]] = []
        pending: dict[str, object] = {}
        applied_quote_count = 0
        for item in events:
            kind = str(item["kind"])
            body = json.loads(str(item["payload_json"]))
            if kind == "phase8_quote" and body.get("file"):
                quote_ref = str(item["event_key"])
                ack = applied_quotes.get(quote_ref)
                if ack is None:
                    raise ValueError("recorded quote is missing an applied acknowledgement")
                frame = quotes[quote_ref]
                digest = str(ack.get("digest") or owner.frame_digest(frame))
                generation = int(ack.get("generation") or 0)
                admitted = owner.admit_quote(frame)
                if not admitted:
                    raise RuntimeError("replay quote admission overflowed")
                _wait_until(
                    lambda digest=digest, generation=generation: owner.last_applied_quote_digest == digest
                    and (generation <= 0 or owner.last_applied_quote_generation == generation),
                    timeout_s=2.0,
                    detail="replay quote was dequeued without an applied acknowledgement",
                )
                applied_quote_count += 1
            elif kind == "phase8_frame_ref":
                frame_ref = str(item["event_key"])
                pending[frame_ref] = owner.submit_frame(frames[frame_ref])
            elif kind == "phase8_command":
                payload = body.get("payload")
                recorded = body.get("result")
                status = ""
                if isinstance(recorded, dict):
                    status = str(recorded.get("status") or "")
                command_id = str(body.get("command_id") or "")
                if not status and command_id:
                    status = command_status.get(command_id, "")
                if status == "indeterminate":
                    raise ValueError("recorded command is indeterminate and cannot be replayed")
                if isinstance(payload, dict):
                    replayed = owner.submit_command(payload)
                    if status == "applied" and replayed.status != "applied":
                        raise RuntimeError("replay did not reproduce the recorded applied command")
                    if status == "rejected" and replayed.status == "applied":
                        raise RuntimeError("replay applied a command recorded as rejected")
            elif kind == "phase8_clock":
                event_seq = body.get("event_seq")
                if event_seq is not None and int(event_seq) not in applied_clocks:
                    raise ValueError("recorded clock is missing a committed acknowledgement")
                owner.advance_replay(int(body["utc_ns"]))
            elif kind == "phase8_overflow":
                owner.call_on_owner(owner._mark_overflow)
                _wait_until(
                    lambda: owner.entry_invalid,
                    timeout_s=2.0,
                    detail="replay overflow did not invalidate entry",
                )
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
                if str(effect.get("decision_kind") or "") != recorded_kind:
                    raise RuntimeError("replay admission effect does not match recorded decision")
                recorded_submitted = bool(effect.get("submitted"))
                recorded_order = effect.get("order_id")
                recorded_approved = bool(effect.get("approved"))
                if recorded_submitted and recorded_approved:
                    assert owner.loop is not None
                    if not isinstance(recorded_order, str) or recorded_order not in owner.loop.runtime.orders.orders:
                        raise RuntimeError("replay did not reproduce the recorded submitted order")
                decisions.append(
                    {
                        "kind": result.decision.kind.value,
                        "computed_kind": str(body.get("computed_kind") or recorded_kind),
                        "instrument_id": result.decision.instrument_id,
                        "quantity": result.decision.quantity,
                        "request_id": str(body.get("request_id") or ""),
                        "superseded": bool(body.get("superseded")),
                        "frame_ref": frame_ref,
                        "utc_ns": recorded_utc,
                        "submitted": recorded_submitted,
                        "order_id": recorded_order,
                        "approved": recorded_approved,
                        "order_state": effect.get("order_state"),
                    }
                )
        if pending:
            raise RuntimeError("recorded session ended with unpublished frames")
        assert owner.loop is not None
        runtime = owner.loop.runtime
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
        fills.sort(key=lambda item: str(item["fill_id"]))
        return {
            "decisions": decisions,
            "cash": format(runtime.ledger.cash, "f"),
            "settled_cash": format(runtime.ledger.settled_cash, "f"),
            "open_qty": runtime.positions.open_quantity(),
            "orders": sorted(runtime.orders.orders),
            "fills": fills,
            "fee_version": fees.version,
            "policy_id": "research_paper_v1",
            "frame_count": len(frames),
            "quote_count": applied_quote_count,
            "used_sidecar_frames": True,
            "reserved": format(runtime.ledger.reserved, "f"),
        }
    finally:
        owner.release_publication()
        owner.close()
