"""Integrated fixture paper/shadow loop. Same strategy and OMS as replay."""

from __future__ import annotations

import time
from collections import deque

SHADOW_INTENT_MAX = 256
from dataclasses import dataclass
from decimal import Decimal

from optionsbeta.config import AppConfig, load_config
from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.monitoring.health_monitor import HealthMonitor
from optionsbeta.monitoring.kill_switch import KillSwitch
from optionsbeta.monitoring.latency_monitor import LatencyMonitor
from optionsbeta.risk.types import ClockSample, HealthSample, SupervisorState
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import (
    ComparisonMarks,
    DecisionKind,
    ResearchBook,
    ResearchContract,
    ResearchDecision,
    ResearchGates,
)


@dataclass(frozen=True, slots=True)
class LoopTick:
    clock: ClockSample
    health: HealthSample
    book: ResearchBook | None
    contract: ResearchContract | None = None
    gates: ResearchGates | None = None
    marks: tuple[ComparisonMarks, ...] = ()
    order_id: str | None = None
    synthetic: bool = True
    underlying_book: ResearchBook | None = None


class PaperLoop:
    """Event-driven paper/shadow loop. Dashboard I/O is not on this path."""

    def __init__(
        self,
        runtime: PaperRuntime,
        *,
        fees: VerifiedFeeSchedule,
        config: AppConfig | None = None,
        shadow: bool = False,
    ) -> None:
        self.runtime = runtime
        self.fees = fees
        self.config = config if config is not None else load_config("config/system.yaml")
        self.shadow = shadow
        self.health = HealthMonitor(self.config)
        self.latency = LatencyMonitor()
        self.kill_switch = KillSwitch()
        self.activity: deque[dict[str, object]] = deque(maxlen=256)
        self.last_clock: ClockSample | None = None
        self.last_health: HealthSample | None = None
        self.last_book: ResearchBook | None = None
        self.last_contract: ResearchContract | None = None
        self.last_decision: ResearchDecision | None = None
        self.shadow_intents: deque[dict[str, object]] = deque(maxlen=SHADOW_INTENT_MAX)
        self.health_coverage: dict[str, object] | None = None

    def reconcile(self, clock: ClockSample, health: HealthSample) -> SupervisorState:
        self._observe(clock, health, self.last_book, synthetic=True)
        state = self.runtime.reconcile(clock, health=health)
        self._record("reconcile", clock, {"state": state.value})
        return state

    def start(self, clock: ClockSample) -> SupervisorState:
        state = self.runtime.start(clock)
        self._record("start", clock, {"state": state.value})
        return state

    def evaluate(self, tick: LoopTick, *, decision: ResearchDecision | None = None) -> ResearchDecision:
        started = time.monotonic_ns()
        self._observe_tick(tick)
        if tick.marks or tick.gates is not None:
            raise RuntimeError("caller-supplied gates or marks are not a production scoring path")
        if decision is None:
            decision = ResearchDecision(
                kind=DecisionKind.ABSTAIN,
                reasons=("identity-bound forecast and pricing publications required",),
                clock_domain_id=tick.clock.clock_domain_id,
            )
        self.last_decision = decision
        self.latency.record("decision", start_ns=started, end_ns=time.monotonic_ns())
        self._record(
            "decision",
            tick.clock,
            {
                "kind": decision.kind.value,
                "reasons": list(decision.reasons),
                "shadow": self.shadow,
                "policy_id": decision.policy_id,
                "instrument_id": decision.instrument_id,
                "fee_version": self.fees.version,
                "session_version": self.runtime.config.version,
            },
        )
        return decision

    def submit_candidate(self, tick: LoopTick, decision: ResearchDecision, *, order_id: str):
        started = time.monotonic_ns()
        if self.shadow or not self.runtime.paper_submission_enabled:
            self.shadow_intents.append(
                {
                    "order_id": order_id,
                    "kind": decision.kind.value,
                    "instrument_id": decision.instrument_id,
                    "quantity": decision.quantity,
                    "utc_ns": tick.clock.utc_ns,
                    "fee_version": self.fees.version,
                    "session_version": self.runtime.config.version,
                }
            )
            self._record("shadow_intent", tick.clock, {"order_id": order_id, "submitted": False})
            self.latency.record("submit", start_ns=started, end_ns=time.monotonic_ns())
            return decision, None
        result = self.runtime.try_entry(
            order_id=order_id,
            clock=tick.clock,
            decision=decision,
            contract=tick.contract,
            book=tick.book,
            health=tick.health,
            cost_assumption_version=self.fees.version,
        )
        self.latency.record("submit", start_ns=started, end_ns=time.monotonic_ns())
        self._record(
            "entry",
            tick.clock,
            {
                "order_id": order_id,
                "approved": result[0].approved,
                "reasons": list(result[0].reasons),
                "fee_version": self.fees.version,
                "session_version": self.runtime.config.version,
            },
        )
        return result

    def on_book(self, order_id: str, tick: LoopTick):
        started = time.monotonic_ns()
        self._observe_tick(tick)
        order = self.runtime.on_book(order_id, tick.book, clock=tick.clock, health=tick.health)
        self.latency.record("book", start_ns=started, end_ns=time.monotonic_ns())
        self._record("book", tick.clock, {"order_id": order_id, "state": order.machine.state.value})
        return order

    def on_clock(self, tick: LoopTick, *, event_seq: int | None = None) -> None:
        started = time.monotonic_ns()
        self._observe_tick(tick)
        self.runtime.on_clock(tick.clock, book=tick.book, health=tick.health, event_seq=event_seq)
        self.latency.record("clock", start_ns=started, end_ns=time.monotonic_ns())
        self._record("clock", tick.clock, {"open_quantity": self.runtime.positions.open_quantity()})

    def session_end(self, tick: LoopTick, *, instrument_id: str) -> None:
        self._observe_tick(tick)
        self.runtime.session_end(clock=tick.clock, instrument_id=instrument_id, book=tick.book)
        self._record("session_end", tick.clock, {"instrument_id": instrument_id})

    def apply_session_config(self, proposed, *, clock: ClockSample):
        applied = self.runtime.apply_session_config(proposed, clock=clock)
        self._record("session_config", clock, {"version": applied.version})
        return applied

    def graceful_stop(self, clock: ClockSample, *, reason: str) -> SupervisorState:
        state = self.kill_switch.graceful(self.runtime, clock=clock, reason=reason)
        self._record("graceful_stop", clock, {"state": state.value})
        return state

    def emergency_stop(self, clock: ClockSample, *, reason: str) -> SupervisorState:
        state = self.kill_switch.emergency(
            self.runtime,
            clock=clock,
            reason=reason,
            book=self.last_book,
        )
        self._record("emergency_stop", clock, {"state": state.value})
        return state

    def restart_recover(self) -> None:
        self.runtime.recover()
        self._record(
            "recover",
            self.last_clock or ClockSample(utc_ns=1, mono_ns=0, clock_domain_id="synth-domain"),
            {"reconciled": self.runtime.reconciled},
        )

    def identities(self) -> dict[str, object]:
        decision = self.last_decision
        return {
            "session_version": self.runtime.config.version,
            "fee_version": self.fees.version,
            "policy_id": "research_paper_v1" if decision is None else decision.policy_id,
            "fill_model": "conservative_limit_v1" if decision is None else decision.fill_model,
            "instrument_id": None if decision is None else decision.instrument_id,
            "contract_id": None if self.last_contract is None else self.last_contract.instrument_id,
            "decision_kind": None if decision is None else decision.kind.value,
            "clock_domain_id": None if self.last_clock is None else self.last_clock.clock_domain_id,
            "forecast_reversal": self.runtime.forecast_exit_evidence,
        }

    def _observe_tick(self, tick: LoopTick) -> None:
        if tick.contract is not None:
            self.last_contract = tick.contract
        self._observe(
            tick.clock,
            tick.health,
            tick.book,
            synthetic=tick.synthetic,
            contract=tick.contract,
            gates=tick.gates,
            underlying_book=tick.underlying_book,
        )

    def _observe(
        self,
        clock: ClockSample,
        health: HealthSample,
        book: ResearchBook | None,
        *,
        synthetic: bool,
        contract: ResearchContract | None = None,
        gates: ResearchGates | None = None,
        underlying_book: ResearchBook | None = None,
    ) -> None:
        self.last_clock = clock
        self.last_health = health
        if book is not None:
            self.last_book = book
        self.health.observe(
            clock=clock,
            health=health,
            book=book,
            synthetic=synthetic,
            contract=contract,
            gates=gates,
            underlying_book=underlying_book,
            coverage=None,
            stats=self.health_coverage,
        )

    def _record(self, kind: str, clock: ClockSample, payload: dict[str, object]) -> None:
        self.activity.append({"kind": kind, "utc_ns": clock.utc_ns, **payload})


_ = Decimal
