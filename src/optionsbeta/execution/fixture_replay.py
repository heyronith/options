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
    if str(body.get("fee_version") or "") != str(ref.get("fee_version") or body.get("fee_version") or ""):
        raise ValueError("captured frame fee identity does not match durable ref")
    if str(body.get("policy_id") or "") != str(ref.get("policy_id") or body.get("policy_id") or ""):
        raise ValueError("captured frame policy identity does not match durable ref")
    return FixtureFrame(
        request=ForecastRequest.model_validate(body["request"]),
        contract=OptionContract.model_validate(body["contract"]),
        option_book=ResearchBook.model_validate(body["option_book"]),
        underlying_book=ResearchBook.model_validate(body["underlying_book"]),
        observed_iv=Decimal(str(body["observed_iv"])),
        synthetic=True,
    )


def _wait_quote_drain(owner: FixtureRuntimeOwner) -> None:
    deadline = time.monotonic() + 2.0
    while True:
        stats = owner.resource_stats()
        if int(stats.get("quote_queue") or 0) == 0:
            return
        if time.monotonic() > deadline:
            raise RuntimeError("replay quote admission did not drain")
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
    frames: list[FixtureFrame] = []
    quotes: list[FixtureFrame] = []
    for item in events:
        kind = str(item["kind"])
        body = json.loads(str(item["payload_json"]))
        if kind == "phase8_frame_ref":
            frames.append(reconstruct_frame(capture_dir, body))
        elif kind == "phase8_quote" and body.get("file"):
            quotes.append(reconstruct_frame(capture_dir, body))
    if not frames:
        raise ValueError("recorded session has no durable admitted frames")
    owner = FixtureRuntimeOwner(
        dest_sqlite,
        fees=fees,
        paper_submission_enabled=paper_submission_enabled,
        shadow=not paper_submission_enabled,
        clock=ReplayClock(frames[0].request.cutoff_ns),
        load_models=load_models,
        models_root=Path(__file__).resolve().parents[3],
        hold_publication=True,
    )
    owner.start()
    try:
        decisions: list[dict[str, object]] = []
        frame_iter = iter(frames)
        quote_iter = iter(quotes)
        pending: list[object] = []
        applied_quotes = 0
        for item in events:
            kind = str(item["kind"])
            body = json.loads(str(item["payload_json"]))
            if kind == "phase8_quote" and body.get("file"):
                frame = next(quote_iter)
                if not owner.admit_quote(frame):
                    raise RuntimeError("replay quote admission overflowed")
                _wait_quote_drain(owner)
                applied_quotes += 1
            elif kind == "phase8_frame_ref":
                frame = next(frame_iter)
                pending.append(owner.submit_frame(frame))
            elif kind == "phase8_command":
                payload = body.get("payload")
                if isinstance(payload, dict):
                    owner.submit_command(payload)
            elif kind == "phase8_clock":
                owner.advance_replay(int(body["utc_ns"]))
            elif kind == "phase8_admit":
                if not pending:
                    raise RuntimeError("recorded admission has no pending frame")
                owner.release_publication()
                result = pending.pop(0).result(timeout=30)
                recorded_kind = str(body.get("decision_kind") or "")
                recorded_superseded = bool(body.get("superseded"))
                if result.decision.kind.value != recorded_kind and not recorded_superseded:
                    raise RuntimeError("replay decision does not match recorded admission")
                decisions.append(
                    {
                        "kind": result.decision.kind.value,
                        "instrument_id": result.decision.instrument_id,
                        "quantity": result.decision.quantity,
                        "request_id": str(body.get("request_id") or ""),
                        "superseded": recorded_superseded,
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
            "quote_count": applied_quotes,
            "used_sidecar_frames": True,
        }
    finally:
        owner.release_publication()
        owner.close()
