"""Independent per-contract lifecycle. One cold sibling cannot block healthy ready peers."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from optionsbeta.activation.warmup import WarmupState


class ContractPhase(StrEnum):
    DISCOVERED = "DISCOVERED"
    INELIGIBLE = "INELIGIBLE"
    WARMING = "WARMING"
    READY = "READY"
    DEGRADED = "DEGRADED"


@dataclass(frozen=True, slots=True)
class ContractLifecycle:
    instrument_id: str
    phase: ContractPhase
    iv_points: int
    mid_points: int
    option_points_required: int
    generation: int
    reasons: tuple[str, ...]

    @property
    def ready(self) -> bool:
        return self.phase is ContractPhase.READY

    def dump(self) -> dict[str, object]:
        return {
            "instrument_id": self.instrument_id,
            "phase": self.phase.value,
            "iv_points": self.iv_points,
            "mid_points": self.mid_points,
            "option_points_required": self.option_points_required,
            "generation": self.generation,
            "reasons": list(self.reasons),
        }


@dataclass(frozen=True, slots=True)
class MembershipHealth:
    underlying_bars: int
    context_bars_required: int
    underlying_known: bool
    contracts: tuple[ContractLifecycle, ...]
    ready_ids: tuple[str, ...]
    warming_ids: tuple[str, ...]
    degraded_ids: tuple[str, ...]
    ineligible_ids: tuple[str, ...]
    global_halt_entries: bool
    reasons: tuple[str, ...]

    @property
    def any_ready(self) -> bool:
        return bool(self.ready_ids)

    def dump(self) -> dict[str, object]:
        return {
            "underlying_bars": self.underlying_bars,
            "context_bars_required": self.context_bars_required,
            "underlying_known": self.underlying_known,
            "ready_ids": list(self.ready_ids),
            "warming_ids": list(self.warming_ids),
            "degraded_ids": list(self.degraded_ids),
            "ineligible_ids": list(self.ineligible_ids),
            "global_halt_entries": self.global_halt_entries,
            "reasons": list(self.reasons),
            "contracts": [item.dump() for item in self.contracts],
        }


def phase_from_counts(
    *,
    instrument_id: str,
    iv_points: int,
    mid_points: int,
    required: int,
    eligible: bool,
    degraded: bool,
    generation: int,
    reasons: tuple[str, ...] = (),
) -> ContractLifecycle:
    if not eligible:
        return ContractLifecycle(
            instrument_id=instrument_id,
            phase=ContractPhase.INELIGIBLE,
            iv_points=iv_points,
            mid_points=mid_points,
            option_points_required=required,
            generation=generation,
            reasons=reasons or ("ineligible",),
        )
    if degraded:
        return ContractLifecycle(
            instrument_id=instrument_id,
            phase=ContractPhase.DEGRADED,
            iv_points=iv_points,
            mid_points=mid_points,
            option_points_required=required,
            generation=generation,
            reasons=reasons or ("degraded",),
        )
    points = min(iv_points, mid_points)
    if points <= 0 and not reasons:
        phase = ContractPhase.DISCOVERED
        why = ("no same-session IV/mid points yet",)
    elif points < required:
        phase = ContractPhase.WARMING
        why = reasons or (f"option IV/mid points {points}/{required}",)
    else:
        phase = ContractPhase.READY
        why = ()
    return ContractLifecycle(
        instrument_id=instrument_id,
        phase=phase,
        iv_points=iv_points,
        mid_points=mid_points,
        option_points_required=required,
        generation=generation,
        reasons=why,
    )


def evaluate_membership(
    *,
    shortlist: tuple[str, ...],
    iv_points: dict[str, int],
    mid_points: dict[str, int],
    underlying_bars: int,
    context_bars_required: int,
    underlying_known: bool,
    ineligible: set[str] | frozenset[str] = frozenset(),
    degraded: set[str] | frozenset[str] = frozenset(),
    generation: int = 0,
    min_option_points: int = 32,
    global_fault: bool = False,
) -> MembershipHealth:
    """Per-contract phases. Underlying shortfall warms globally but does not mark siblings INELIGIBLE."""
    contracts: list[ContractLifecycle] = []
    reasons: list[str] = []
    if not underlying_known:
        reasons.append("underlying context temporarily unavailable; UNKNOWN/WARMING not terminal shortfall")
    elif underlying_bars < context_bars_required:
        reasons.append(f"underlying M1 context {underlying_bars}/{context_bars_required}")
    underlying_ready = underlying_known and underlying_bars >= context_bars_required
    for instrument_id in shortlist:
        item = phase_from_counts(
            instrument_id=instrument_id,
            iv_points=int(iv_points.get(instrument_id, 0)),
            mid_points=int(mid_points.get(instrument_id, 0)),
            required=min_option_points,
            eligible=instrument_id not in ineligible,
            degraded=instrument_id in degraded,
            generation=generation,
        )
        if item.phase is ContractPhase.READY and not underlying_ready:
            # Contract points alone are not trade-ready without underlying context.
            item = ContractLifecycle(
                instrument_id=item.instrument_id,
                phase=ContractPhase.WARMING,
                iv_points=item.iv_points,
                mid_points=item.mid_points,
                option_points_required=item.option_points_required,
                generation=generation,
                reasons=item.reasons + ("awaiting underlying context",),
            )
        contracts.append(item)
    ready = tuple(c.instrument_id for c in contracts if c.phase is ContractPhase.READY)
    warming = tuple(c.instrument_id for c in contracts if c.phase in {ContractPhase.WARMING, ContractPhase.DISCOVERED})
    degraded_ids = tuple(c.instrument_id for c in contracts if c.phase is ContractPhase.DEGRADED)
    ineligible_ids = tuple(c.instrument_id for c in contracts if c.phase is ContractPhase.INELIGIBLE)
    if global_fault:
        reasons.append("global source/clock/model/risk fault; new entries halted")
        contracts = [
            ContractLifecycle(
                instrument_id=item.instrument_id,
                phase=ContractPhase.DEGRADED if item.phase is ContractPhase.READY else item.phase,
                iv_points=item.iv_points,
                mid_points=item.mid_points,
                option_points_required=item.option_points_required,
                generation=item.generation,
                reasons=item.reasons + (("global fault blocks entry readiness",) if item.phase is ContractPhase.READY else ()),
            )
            for item in contracts
        ]
        ready = ()
        degraded_ids = tuple(c.instrument_id for c in contracts if c.phase is ContractPhase.DEGRADED)
    return MembershipHealth(
        underlying_bars=underlying_bars,
        context_bars_required=context_bars_required,
        underlying_known=underlying_known,
        contracts=tuple(contracts),
        ready_ids=ready,
        warming_ids=warming,
        degraded_ids=degraded_ids,
        ineligible_ids=ineligible_ids,
        global_halt_entries=global_fault,
        reasons=tuple(reasons),
    )


def aggregate_warmup_state(health: MembershipHealth) -> WarmupState:
    """Map membership health to the session warmup enum without false SESSION_INSUFFICIENT."""
    if health.global_halt_entries and not health.ready_ids:
        return WarmupState.DEGRADED
    if health.ready_ids and health.underlying_known and health.underlying_bars >= health.context_bars_required:
        return WarmupState.READY
    if not health.underlying_known:
        return WarmupState.WARMING_UP
    if health.underlying_bars == 0 and not any(
        c.iv_points or c.mid_points for c in health.contracts
    ):
        return WarmupState.STARTING
    if health.degraded_ids and not health.ready_ids and not health.warming_ids:
        return WarmupState.DEGRADED
    return WarmupState.WARMING_UP
