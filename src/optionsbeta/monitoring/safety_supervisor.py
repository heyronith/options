"""Safety supervisor for paper/mock. Unknown state fails closed."""

from __future__ import annotations

from optionsbeta.risk.types import ControlEvent, ControlEventKind, SupervisorState


class SafetySupervisor:
    def __init__(self, *, committed_runtime: bool = True) -> None:
        self.committed_runtime = committed_runtime
        self.state = SupervisorState.STARTING
        self.reasons: tuple[str, ...] = ()

    def mark_warming(self) -> None:
        if self.state is SupervisorState.STARTING:
            self.state = SupervisorState.WARMING_UP

    def mark_ready(self) -> None:
        if self.state in {SupervisorState.STARTING, SupervisorState.WARMING_UP, SupervisorState.RECONCILING}:
            self.state = SupervisorState.READY

    def mark_reconciling(self, reason: str) -> None:
        if self.state is not SupervisorState.HALTED:
            self.state = SupervisorState.RECONCILING
            self.reasons = (reason,)

    def halt(self, reason: str) -> None:
        self.state = SupervisorState.HALTED
        self.reasons = (reason,)

    def degrade(self, reason: str) -> None:
        if self.state is not SupervisorState.HALTED:
            self.state = SupervisorState.DEGRADED
            self.reasons = (reason,)

    def enter_trading(self) -> None:
        if self.committed_runtime:
            raise RuntimeError("committed runtime stays out of TRADING")
        if self.state is not SupervisorState.READY:
            raise RuntimeError("TRADING requires READY")
        self.state = SupervisorState.TRADING

    def apply(self, event: ControlEvent) -> SupervisorState:
        halt_kinds = {
            ControlEventKind.EMERGENCY_STOP,
            ControlEventKind.RISK_BREACH,
            ControlEventKind.DISCONNECT,
            ControlEventKind.OVERFLOW,
            ControlEventKind.CLOCK_SKEW,
            ControlEventKind.UNKNOWN_ORDER,
            ControlEventKind.UNKNOWN_SETTLEMENT,
            ControlEventKind.MODEL_ERROR,
        }
        if event.kind in halt_kinds:
            self.state = SupervisorState.HALTED
            self.reasons = (event.reason,)
            return self.state
        if event.kind is ControlEventKind.STALE_DATA:
            self.state = SupervisorState.DEGRADED
            self.reasons = (event.reason,)
            return self.state
        if event.kind is ControlEventKind.GRACEFUL_STOP:
            self.state = SupervisorState.READY
            self.reasons = (event.reason,)
            return self.state
        if event.kind is ControlEventKind.SESSION_END:
            self.state = SupervisorState.RECONCILING
            self.reasons = (event.reason,)
            return self.state
        if event.kind is ControlEventKind.TRADING_START and self.state is SupervisorState.READY:
            if self.committed_runtime:
                self.reasons = ("committed runtime stays out of TRADING",)
                return self.state
            self.state = SupervisorState.TRADING
        return self.state
