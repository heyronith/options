"""Operator stop commands. Backend supervisor and risk gates remain authoritative."""

from __future__ import annotations

from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.risk.types import ClockSample, SupervisorState
from optionsbeta.strategy.types import ResearchBook


class KillSwitch:
    def graceful(self, runtime: PaperRuntime, *, clock: ClockSample, reason: str) -> SupervisorState:
        return runtime.graceful_stop(clock=clock, reason=reason)

    def emergency(
        self,
        runtime: PaperRuntime,
        *,
        clock: ClockSample,
        reason: str,
        book: ResearchBook | None,
    ) -> SupervisorState:
        return runtime.emergency_stop(clock=clock, reason=reason, book=book)
