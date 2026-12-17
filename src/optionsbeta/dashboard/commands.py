"""Owner-serialized dashboard commands. Backend gates remain authoritative."""

from __future__ import annotations

import json
from collections import deque
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256

from optionsbeta.risk.session_config import SessionConfigError, SessionTradingConfig
from optionsbeta.storage.sqlite_store import SqliteOperationalStore

FRESH_NS = 2_000_000_000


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


def payload_digest(payload: dict[str, object]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return sha256(encoded.encode("utf-8")).hexdigest()


class CommandQueue:
    def __init__(self, *, max_pending: int = 32) -> None:
        self._max_pending = max_pending
        self._pending: deque[str] = deque()
        self._results: dict[str, tuple[str, CommandResult]] = {}

    def restore(self, store: SqliteOperationalStore) -> None:
        for item in store.list_events():
            if item["kind"] != "phase8_command":
                continue
            body = json.loads(str(item["payload_json"]))
            command_id = str(body.get("command_id") or "")
            payload = body.get("payload")
            result_body = body.get("result")
            if not command_id or not isinstance(payload, dict) or not isinstance(result_body, dict):
                continue
            result = CommandResult(
                command_id=command_id,
                status=str(result_body.get("status") or "rejected"),
                detail=str(result_body.get("detail") or ""),
                applied=result_body.get("applied") if isinstance(result_body.get("applied"), dict) else None,
            )
            self._results[command_id] = (payload_digest(payload), result)

    def apply_on_owner(self, owner, payload: dict[str, object]) -> CommandResult:
        command_id = str(payload.get("command_id") or "")
        if not command_id:
            raise CommandRejected("command_id is required")
        digest = payload_digest(payload)
        existing = self._results.get(command_id)
        if existing is not None:
            prior_digest, prior = existing
            if prior_digest != digest:
                raise CommandRejected("command_id reused with a conflicting payload")
            return prior
        kind = str(payload.get("kind") or "")
        if kind != "emergency_stop" and len(self._pending) >= self._max_pending:
            return CommandResult(command_id, "rejected", "command queue is full")
        self._pending.append(command_id)
        try:
            result = self._apply(owner, command_id, kind, payload)
        except (CommandRejected, SessionConfigError, ValueError, RuntimeError) as exc:
            result = CommandResult(command_id, "rejected", str(exc))
        finally:
            if command_id in self._pending:
                self._pending.remove(command_id)
        self._results[command_id] = (digest, result)
        owner.persist_command(result, payload)
        return result

    def _apply(
        self,
        owner,
        command_id: str,
        kind: str,
        payload: dict[str, object],
    ) -> CommandResult:
        loop = owner.loop
        if loop is None:
            raise CommandRejected("owner runtime is unavailable")
        clock = owner.sample_clock()
        health = owner.current_health()
        expected = payload.get("expected_config_version")
        if kind == "session_config":
            if expected is None:
                raise CommandRejected("expected_config_version is required")
            if int(expected) != loop.runtime.config.version:
                raise CommandRejected("config revision mismatch")
        elif kind not in {"emergency_stop", "graceful_stop"} and expected is not None:
            if int(expected) != loop.runtime.config.version:
                raise CommandRejected("config revision mismatch")
        if kind == "emergency_stop":
            state = loop.emergency_stop(clock, reason=str(payload.get("reason") or "operator emergency"))
            return CommandResult(command_id, "applied", "emergency stop latched", {"supervisor": state.value})
        if kind == "graceful_stop":
            state = loop.graceful_stop(clock, reason=str(payload.get("reason") or "operator graceful stop"))
            return CommandResult(command_id, "applied", "graceful stop latched", {"supervisor": state.value})
        if kind == "trading_start":
            if clock.utc_ns <= 0 or health.utc_ns != clock.utc_ns:
                return CommandResult(command_id, "rejected", "paired current clock and health required")
            if loop.last_health is not None and clock.utc_ns - loop.last_health.utc_ns > FRESH_NS:
                return CommandResult(
                    command_id,
                    "rejected",
                    "stale start rejected; current paired health is older than 2 s",
                    {"started": False},
                )
            if not health.ready:
                return CommandResult(
                    command_id,
                    "rejected",
                    "; ".join(health.reasons) or "current health is not ready",
                    {"started": False},
                )
            if loop.runtime.supervisor.state.value == "DEGRADED":
                loop.runtime.supervisor.mark_reconciling("fixture health restored")
            loop.reconcile(clock, health)
            state = loop.start(clock)
            if not loop.runtime.started:
                reasons = "; ".join(loop.runtime.supervisor.reasons) or "trading start refused"
                return CommandResult(command_id, "rejected", reasons, {"supervisor": state.value, "started": False})
            return CommandResult(
                command_id,
                "applied",
                "trading start requested",
                {"supervisor": state.value, "started": True},
            )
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


def _session_from_payload(loop, payload: dict[str, object]) -> SessionTradingConfig:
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
