"""Exact replay of admitted real or gated-test frames. Incomplete traces fail closed."""

from __future__ import annotations

from dataclasses import dataclass

from optionsbeta.execution.fixture_pipeline import PipelineResult
from optionsbeta.execution.real_pipeline import RealFrame


@dataclass(frozen=True, slots=True)
class RealReplayTrace:
    frame_digest: str
    decision_kind: str
    decision_reasons: tuple[str, ...]
    submitted: bool
    order_id: str | None
    approved: bool
    order_state: str | None
    cash: str
    settled_cash: str
    reserved: str
    fee_version: str


def compare_real_replay(source: RealReplayTrace, dest: RealReplayTrace) -> None:
    if source.frame_digest != dest.frame_digest:
        raise ValueError("replay frame digest mismatch")
    if source.decision_kind != dest.decision_kind:
        raise ValueError("replay decision identity mismatch")
    if source.submitted != dest.submitted or source.approved != dest.approved:
        raise ValueError("replay admission-effect outcome mismatch")
    if source.order_id != dest.order_id or source.order_state != dest.order_state:
        raise ValueError("replay order identity mismatch")
    if source.fee_version != dest.fee_version:
        raise ValueError("replay fee identity mismatch")
    if (source.cash, source.settled_cash, source.reserved) != (dest.cash, dest.settled_cash, dest.reserved):
        raise ValueError("replay balances mismatch")
    if source.decision_reasons != dest.decision_reasons:
        raise ValueError("replay decision reasons mismatch")


def replay_requires_complete_chain(*, frame: RealFrame, result: PipelineResult, effect: dict[str, object] | None) -> None:
    if effect is None:
        raise ValueError("incomplete admission chain is unreplayable")
    if str(effect.get("decision_kind") or "") != result.decision.kind.value:
        raise ValueError("replay destination effect does not match the recorded decision")
    _ = frame
