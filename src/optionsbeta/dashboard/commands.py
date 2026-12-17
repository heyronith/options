"""Bounded owner command queue. Backend gates remain authoritative."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from decimal import Decimal

from optionsbeta.execution.paper_loop import PaperLoop
from optionsbeta.risk.session_config import SessionConfigError, SessionTradingConfig, default_session_config
from optionsbeta.risk.types import ClockSample


class CommandRejected(ValueError):
    """Dashboard command failed closed."""


@dataclass(frozen=True, slots=True)
class CommandResult:
    command_id: str
    status: str
    detail: str
    applied: dict[str, object] | None = None

    def dump(self) -> dict[str, object]:
        return {
            "command_id": self.command_id,
            "status": self.status,
            "detail": self.detail,
            "applied": self.applied,
        }


class CommandQueue:
    def __init__(self, *, max_pending: int = 32) -> None:
        self._max_pending = max_pending
        self._pending: deque[str] = deque()
        self._results: dict[str, CommandResult] = {}

    def submit(self, loop: PaperLoop, payload: dict[str, object]) -> CommandResult:
        command_id = str(payload.get("command_id") or "")
        if not command_id:
            raise CommandRejected("command_id is required")
        existing = self._results.get(command_id)
        if existing is not None:
            return existing
        kind = str(payload.get("kind") or "")
        if kind != "emergency_stop" and len(self._pending) >= self._max_pending:
            raise CommandRejected("command queue is full")
        self._pending.append(command_id)
        try:
            result = self._apply(loop, command_id, kind, payload)
        except (CommandRejected, SessionConfigError, ValueError, RuntimeError) as exc:
            result = CommandResult(command_id, "rejected", str(exc))
        finally:
            if self._pending and self._pending[0] == command_id:
                self._pending.popleft()
            elif command_id in self._pending:
                self._pending.remove(command_id)
        self._results[command_id] = result
        return result

    def _apply(
        self,
        loop: PaperLoop,
        command_id: str,
        kind: str,
        payload: dict[str, object],
    ) -> CommandResult:
        clock = loop.last_clock
        if clock is None:
            raise CommandRejected("paired clock is required")
        expected = payload.get("expected_config_version")
        if expected is not None and int(expected) != loop.runtime.config.version:
            raise CommandRejected("config revision mismatch")
        if kind == "emergency_stop":
            state = loop.emergency_stop(clock, reason=str(payload.get("reason") or "operator emergency"))
            return CommandResult(command_id, "applied", "emergency stop latched", {"supervisor": state.value})
        if kind == "graceful_stop":
            state = loop.graceful_stop(clock, reason=str(payload.get("reason") or "operator graceful stop"))
            return CommandResult(command_id, "applied", "graceful stop latched", {"supervisor": state.value})
        if kind == "trading_start":
            state = loop.start(clock)
            if not loop.runtime.started:
                reasons = "; ".join(loop.runtime.supervisor.reasons) or "trading start refused"
                return CommandResult(command_id, "rejected", reasons, {"supervisor": state.value, "started": False})
            return CommandResult(command_id, "applied", "trading start requested", {"supervisor": state.value, "started": True})
        if kind == "session_config":
            proposed = _session_from_payload(loop, payload)
            applied = loop.apply_session_config(proposed, clock=clock)
            return CommandResult(
                command_id,
                "applied",
                "session config applied",
                {"version": applied.version, "allocated_capital": format(applied.allocated_capital, "f")},
            )
        raise CommandRejected("unknown command")


def _session_from_payload(loop: PaperLoop, payload: dict[str, object]) -> SessionTradingConfig:
    current = loop.runtime.config
    body = payload.get("config")
    if not isinstance(body, dict):
        raise CommandRejected("session config payload required")
    allocated = Decimal(str(body.get("allocated_capital", current.allocated_capital)))
    if allocated > Decimal("100.00"):
        raise CommandRejected("bankroll increase requires separate owner authorization")
    target = body.get("daily_net_realized_profit_target", current.daily_net_realized_profit_target)
    return SessionTradingConfig(
        version=current.version + 1,
        allocated_capital=allocated,
        max_risk_per_trade=Decimal(str(body.get("max_risk_per_trade", current.max_risk_per_trade))),
        max_daily_loss=Decimal(str(body.get("max_daily_loss", current.max_daily_loss))),
        daily_net_realized_profit_target=None if target in {None, ""} else Decimal(str(target)),
        trading_start_ns=current.trading_start_ns,
        graceful_stop=current.graceful_stop,
        emergency_stop=current.emergency_stop,
    )


_ = default_session_config
_clock = ClockSample
