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


def _load_admit_effect(owner: FixtureRuntimeOwner, frame_ref: str) -> dict[str, object]:
    store = owner._store
    if store is None:
        raise ValueError("replay destination journal is unavailable")
    event = store.get_event(f"phase8-admit-effect-{frame_ref}")
    if event is None:
        raise ValueError("replay destination is missing an admission-effect acknowledgement")
    body = json.loads(str(event["payload_json"]))
    if not isinstance(body, dict):
        raise ValueError("replay destination admission-effect acknowledgement is malformed")
    return body


def _load_all_admit_effects(owner: FixtureRuntimeOwner) -> dict[str, dict[str, object]]:
    store = owner._store
    if store is None:
        raise ValueError("replay destination journal is unavailable")
    effects: dict[str, dict[str, object]] = {}
    for item in store.list_events():
        if item["kind"] != "phase8_admit_effect":
            continue
        body = json.loads(str(item["payload_json"]))
        if isinstance(body, dict) and body.get("frame_ref"):
            effects[str(body["frame_ref"])] = body
    return effects


def _compare_admission_outcome(
    *,
    recorded_admit: dict[str, object],
    recorded_effect: dict[str, object],
    dest_result,
    dest_effect: dict[str, object],
    dest_owner: FixtureRuntimeOwner,
) -> None:
    if str(recorded_effect.get("decision_kind") or "") != str(recorded_admit.get("decision_kind") or ""):
        raise RuntimeError("recorded admission effect does not match recorded decision")
    if dest_result.decision.kind.value != str(recorded_admit.get("decision_kind") or ""):
        raise RuntimeError("replay decision does not match recorded admission")
    if dest_result.decision.instrument_id != recorded_admit.get("instrument_id"):
        raise RuntimeError("replay decision instrument does not match recorded admission")
    if dest_result.decision.quantity != recorded_admit.get("quantity"):
        raise RuntimeError("replay decision quantity does not match recorded admission")
    if str(dest_effect.get("decision_kind") or "") != str(recorded_effect.get("decision_kind") or ""):
        raise RuntimeError("replay admission effect decision does not match the recorded effect")
    if bool(dest_effect.get("submitted")) != bool(recorded_effect.get("submitted")):
        raise RuntimeError("replay submitted outcome does not match the recorded admission effect")
    if bool(dest_effect.get("approved")) != bool(recorded_effect.get("approved")):
        raise RuntimeError("replay approval outcome does not match the recorded admission effect")
    if dest_effect.get("order_id") != recorded_effect.get("order_id"):
        raise RuntimeError("replay order identity does not match the recorded admission effect")
    if dest_effect.get("order_state") != recorded_effect.get("order_state"):
        raise RuntimeError("replay order state does not match the recorded admission effect")
    if list(dest_effect.get("reasons") or []) != list(recorded_effect.get("reasons") or []):
        raise RuntimeError("replay rejection reasons do not match the recorded admission effect")
    if str(dest_effect.get("fee_version") or "") != str(recorded_effect.get("fee_version") or ""):
        raise RuntimeError("replay fee identity does not match the recorded admission effect")
    if dest_owner.loop is None:
        raise RuntimeError("replay destination runtime is unavailable")
    order_id = dest_effect.get("order_id")
    if bool(dest_effect.get("submitted")) and bool(dest_effect.get("approved")):
        if not isinstance(order_id, str) or order_id not in dest_owner.loop.runtime.orders.orders:
            raise RuntimeError("replay did not reproduce the recorded submitted order")
    elif isinstance(order_id, str) and order_id in dest_owner.loop.runtime.orders.orders and bool(dest_effect.get("submitted")):
        order = dest_owner.loop.runtime.orders.orders[order_id]
        if dest_effect.get("order_state") not in {None, order.machine.state.value}:
            raise RuntimeError("replay order state does not match the destination order")
    elif not bool(dest_effect.get("submitted")) and isinstance(order_id, str) and order_id in dest_owner.loop.runtime.orders.orders:
        raise RuntimeError("replay created an unexpected order for a non-submitted admission")


def _source_order_fill_trace(events: tuple[dict[str, object], ...]) -> tuple[set[str], list[dict[str, object]], dict[str, object] | None]:
    order_ids: set[str] = set()
    fills: list[dict[str, object]] = []
    snapshot: dict[str, object] | None = None
    for item in events:
        kind = str(item["kind"])
        body = json.loads(str(item["payload_json"]))
        if not isinstance(body, dict):
            continue
        if kind == "phase7_submit" and body.get("order_id"):
            order_ids.add(str(body["order_id"]))
        elif kind == "phase7_fill":
            fills.append(
                {
                    "fill_id": body.get("fill_id"),
                    "order_id": body.get("order_id"),
                    "quantity": body.get("quantity"),
                    "price": body.get("price"),
                }
            )
        elif kind == "phase7_snapshot":
            snapshot = body
    fills.sort(key=lambda item: str(item["fill_id"]))
    return order_ids, fills, snapshot


def _assert_dest_trace_matches_source(
    runtime,
    dest_effects: dict[str, dict[str, object]],
    source_events: tuple[dict[str, object], ...],
) -> None:
    source_orders, source_fills, snapshot = _source_order_fill_trace(source_events)
    dest_orders = set(runtime.orders.orders)
    if dest_orders != source_orders:
        raise RuntimeError("replay order identities do not match the recorded source trace")
    dest_fills = []
    for order in runtime.orders.orders.values():
        for fill in order.fills:
            dest_fills.append(
                {
                    "fill_id": fill.fill_id,
                    "order_id": fill.order_id,
                    "quantity": fill.quantity,
                    "price": format(fill.price, "f"),
                }
            )
    dest_fills.sort(key=lambda item: str(item["fill_id"]))
    normalized_source_fills = [
        {
            "fill_id": item.get("fill_id"),
            "order_id": item.get("order_id"),
            "quantity": item.get("quantity"),
            "price": item.get("price") if isinstance(item.get("price"), str) else format(Decimal(str(item.get("price"))), "f")
            if item.get("price") is not None
            else None,
        }
        for item in source_fills
    ]
    if dest_fills != normalized_source_fills:
        raise RuntimeError("replay fill identities do not match the recorded source trace")
    if snapshot is not None:
        ledger = snapshot.get("ledger") if isinstance(snapshot.get("ledger"), dict) else snapshot
        if isinstance(ledger, dict):
            if "cash" in ledger and format(runtime.ledger.cash, "f") != str(ledger.get("cash")):
                raise RuntimeError("replay cash does not match the recorded source snapshot")
            if "settled_cash" in ledger and format(runtime.ledger.settled_cash, "f") != str(ledger.get("settled_cash")):
                raise RuntimeError("replay settled cash does not match the recorded source snapshot")
            if "reserved" in ledger and format(runtime.ledger.reserved, "f") != str(ledger.get("reserved")):
                raise RuntimeError("replay reserved cash does not match the recorded source snapshot")
    submitted_ids = {
        str(effect.get("order_id"))
        for effect in dest_effects.values()
        if bool(effect.get("submitted")) and bool(effect.get("approved")) and effect.get("order_id")
    }
    missing = [order_id for order_id in submitted_ids if order_id not in dest_orders]
    if missing:
        raise RuntimeError("replay is missing a submitted admission-effect order")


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
                if str(effect.get("order_state") or "") == "indeterminate":
                    raise ValueError("recorded admission effect is indeterminate")
                dest_effect = owner.call_on_owner(lambda frame_ref=frame_ref: _load_admit_effect(owner, frame_ref))
                _compare_admission_outcome(
                    recorded_admit=body,
                    recorded_effect=effect,
                    dest_result=result,
                    dest_effect=dest_effect,
                    dest_owner=owner,
                )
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
                        "submitted": bool(dest_effect.get("submitted")),
                        "order_id": dest_effect.get("order_id"),
                        "approved": bool(dest_effect.get("approved")),
                        "order_state": dest_effect.get("order_state"),
                        "reasons": list(dest_effect.get("reasons") or []),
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
        dest_effects = owner.call_on_owner(lambda: _load_all_admit_effects(owner))
        _assert_dest_trace_matches_source(runtime, dest_effects, events)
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
