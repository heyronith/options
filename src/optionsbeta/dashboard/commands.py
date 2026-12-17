"""Owner-serialized dashboard commands. Backend gates remain authoritative.

Timeout and retry:
- HTTP/owner wait is bounded by COMMAND_TIMEOUT_S.
- A timed-out wait does not invent an applied result.
- Retry the same command_id with the identical payload; the owner returns the
  in-flight or durable result. Conflicting payload reuse fail-closes.
- Emergency stop uses a reserved bounded priority channel and is not blocked by
  a full normal command queue or a stale config revision.
"""

from __future__ import annotations

import json
from collections import OrderedDict, deque
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256

from optionsbeta.risk.session_config import SessionConfigError, SessionTradingConfig
from optionsbeta.storage.sqlite_store import SqliteOperationalStore

FRESH_NS = 2_000_000_000
COMMAND_TIMEOUT_S = 8.0
MAX_RESULTS = 256


class CommandRejected(ValueError):
    """Dashboard command failed closed."""


class CommandFault(RuntimeError):
    """Injected fault at the persist/effect boundary."""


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
    def __init__(self, *, max_pending: int = 32, max_results: int = MAX_RESULTS) -> None:
        self._max_pending = max_pending
        self._max_results = max_results
        self._pending: deque[str] = deque()
        self._results: OrderedDict[str, tuple[str, CommandResult]] = OrderedDict()
        self._intents: OrderedDict[str, str] = OrderedDict()

    def restore(self, store: SqliteOperationalStore) -> None:
        for item in store.list_events():
            kind = str(item["kind"])
            if kind not in {"phase8_command_intent", "phase8_command"}:
                continue
            body = json.loads(str(item["payload_json"]))
            command_id = str(body.get("command_id") or "")
            payload = body.get("payload")
            digest = str(body.get("digest") or "")
            if not command_id or not isinstance(payload, dict):
                continue
            digest = digest or payload_digest(payload)
            if kind == "phase8_command_intent":
                self._intents[command_id] = digest
                self._intents.move_to_end(command_id)
                while len(self._intents) > self._max_results:
                    self._intents.popitem(last=False)
                continue
            result_body = body.get("result")
            if not isinstance(result_body, dict):
                continue
            result = CommandResult(
                command_id=command_id,
                status=str(result_body.get("status") or "rejected"),
                detail=str(result_body.get("detail") or ""),
                applied=result_body.get("applied") if isinstance(result_body.get("applied"), dict) else None,
            )
            self._remember(command_id, digest, result)

    def apply_on_owner(self, owner, payload: dict[str, object]) -> CommandResult:
        command_id = str(payload.get("command_id") or "")
        if not command_id:
            raise CommandRejected("command_id is required")
        digest = payload_digest(payload)
        existing = self._results.get(command_id)
        if existing is None:
            durable = owner.load_command_result(command_id)
            if durable is not None:
                existing = durable
                self._remember(command_id, durable[0], durable[1])
        if existing is not None:
            prior_digest, prior = existing
            if prior_digest != digest:
                raise CommandRejected("command_id reused with a conflicting payload")
            return prior
        prior_intent = self._intents.get(command_id)
        if prior_intent is None:
            durable_intent = owner.load_command_intent(command_id)
            if durable_intent is not None:
                prior_intent = str(durable_intent.get("digest") or "")
                if prior_intent:
                    self._intents[command_id] = prior_intent
        if prior_intent is not None and prior_intent != digest:
            raise CommandRejected("command_id reused with a conflicting payload")
        kind = str(payload.get("kind") or "")
        if kind != "emergency_stop" and len(self._pending) >= self._max_pending:
            return CommandResult(command_id, "rejected", "command queue is full")
        self._pending.append(command_id)
        mutated = False
        try:
            existed = prior_intent is not None
            if prior_intent is None:
                owner.persist_command_intent(command_id, digest, payload)
                self._intents[command_id] = digest
                self._intents.move_to_end(command_id)
            if getattr(owner, "command_fault", None) == "after_intent":
                raise CommandFault("fault after command identity persist")
            clock = owner.sample_clock()
            if owner.load_command_plan(command_id) is None:
                owner.persist_command_plan(command_id, digest, clock, kind)
            if getattr(owner, "command_fault", None) == "after_plan":
                raise CommandFault("fault after command plan persist")
            owner.persist_command_attempt(command_id, digest, clock, kind)
            reconciled = owner.reconcile_command(kind, payload)
            if reconciled is not None:
                result = reconciled
            elif existed and owner.command_recovery_ambiguous(kind, payload):
                owner.halt_new_entries("command recovery is indeterminate")
                result = CommandResult(
                    command_id,
                    "indeterminate",
                    "command effect is indeterminate; no reapplication",
                )
            else:
                result = self._apply(owner, command_id, kind, payload, digest)
                mutated = result.status == "applied"
                if getattr(owner, "command_fault", None) == "after_mutation":
                    raise CommandFault("fault after Phase 7 mutation before command binding")
                if result.status == "applied":
                    try:
                        owner.persist_command_effect(
                            command_id,
                            digest,
                            kind=kind,
                            effect_key=_effect_key(kind, payload, result),
                            applied=result.applied,
                        )
                    except Exception as exc:
                        owner.halt_new_entries("command effect durability failed after mutation")
                        result = CommandResult(
                            command_id,
                            "indeterminate",
                            f"command effect was not durably bound: {exc}",
                        )
            if getattr(owner, "command_fault", None) == "after_effect":
                raise CommandFault("fault after command effect before receipt")
        except Exception as exc:
            result = self._fail_closed_command(
                owner,
                command_id,
                exc,
                mutated=mutated,
            )
            if result is None:
                raise
        finally:
            if command_id in self._pending:
                self._pending.remove(command_id)
        if result.status == "rejected" or result.status == "applied" or result.status == "indeterminate":
            try:
                owner.persist_command(result, payload)
            except Exception:
                owner.halt_new_entries("command receipt durability failed")
                if mutated or result.status == "applied":
                    result = CommandResult(
                        command_id,
                        "indeterminate",
                        "command receipt was not durably persisted",
                    )
        self._remember(command_id, digest, result)
        return result

    def _fail_closed_command(
        self,
        owner,
        command_id: str,
        exc: BaseException,
        *,
        mutated: bool,
    ) -> CommandResult | None:
        effect = owner.load_command_effect(command_id)
        prebind = owner.load_command_prebind(command_id)
        if effect is not None:
            owner.halt_new_entries("command receipt incomplete after proven effect")
            if isinstance(exc, CommandFault):
                raise exc
            return CommandResult(
                command_id,
                "indeterminate",
                f"command receipt is incomplete after a proven effect: {exc}",
            )
        if prebind is not None or mutated:
            owner.halt_new_entries("command mutation is unproven")
            return CommandResult(
                command_id,
                "indeterminate",
                f"command effect is indeterminate; no reapplication: {exc}",
            )
        if isinstance(exc, CommandFault):
            return None
        if isinstance(exc, (CommandRejected, SessionConfigError, ValueError, RuntimeError)):
            return CommandResult(command_id, "rejected", str(exc))
        owner.halt_new_entries("command durability failed before a proven outcome")
        return CommandResult(
            command_id,
            "indeterminate",
            f"command outcome is indeterminate after an unproven durability fault: {exc}",
        )

    def _remember(self, command_id: str, digest: str, result: CommandResult) -> None:
        self._results[command_id] = (digest, result)
        self._results.move_to_end(command_id)
        while len(self._results) > self._max_results:
            self._results.popitem(last=False)

    def _apply(
        self,
        owner,
        command_id: str,
        kind: str,
        payload: dict[str, object],
        digest: str,
    ) -> CommandResult:
        _ = digest
        loop = owner.loop
        if loop is None:
            raise CommandRejected("owner runtime is unavailable")
        clock = owner.sample_clock()
        health = owner.health_for_sample(clock)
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
            reason = str(payload.get("reason") or "operator emergency")
            owner.persist_command_prebind(command_id, digest, kind, clock, {"reason": reason})
            state = loop.emergency_stop(clock, reason=reason)
            return CommandResult(
                command_id,
                "applied",
                "emergency stop latched",
                {
                    "supervisor": state.value,
                    "event_key": f"phase7-emergency-{clock.utc_ns}",
                    "utc_ns": clock.utc_ns,
                    "reason": reason,
                },
            )
        if kind == "graceful_stop":
            reason = str(payload.get("reason") or "operator graceful stop")
            owner.persist_command_prebind(command_id, digest, kind, clock, {"reason": reason})
            state = loop.graceful_stop(clock, reason=reason)
            return CommandResult(
                command_id,
                "applied",
                "graceful stop latched",
                {
                    "supervisor": state.value,
                    "event_key": f"phase7-graceful-{clock.utc_ns}",
                    "utc_ns": clock.utc_ns,
                    "reason": reason,
                },
            )
        if kind == "trading_start":
            if loop.runtime.started:
                return CommandResult(
                    command_id,
                    "rejected",
                    "trading already started; this command did not produce a start effect",
                    {"started": True},
                )
            if clock.utc_ns <= 0 or health.utc_ns != clock.utc_ns or health.mono_ns != clock.mono_ns:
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
            owner.persist_command_prebind(command_id, digest, kind, clock, {"started": True})
            state = loop.start(clock)
            if not loop.runtime.started:
                reasons = "; ".join(loop.runtime.supervisor.reasons) or "trading start refused"
                return CommandResult(command_id, "rejected", reasons, {"supervisor": state.value, "started": False})
            return CommandResult(
                command_id,
                "applied",
                "trading start requested",
                {
                    "supervisor": state.value,
                    "started": True,
                    "event_key": f"phase7-start-{clock.utc_ns}",
                    "utc_ns": clock.utc_ns,
                },
            )
        if kind == "session_recover":
            owner.persist_command_prebind(command_id, digest, kind, clock, {"recover": True})
            state = loop.reconcile(clock, health)
            resources = owner.resource_stats()
            return CommandResult(
                command_id,
                "applied",
                "session recover processed",
                {
                    "supervisor": state.value,
                    "reconciled": bool(loop.runtime.reconciled),
                    "recovery_required": bool(resources.get("recovery_required")),
                    "started": loop.runtime.started,
                    "event_key": f"phase7-recover-{clock.utc_ns}",
                    "utc_ns": clock.utc_ns,
                },
            )
        if kind == "session_config":
            proposed = _session_from_payload(loop, payload)
            owner.persist_command_prebind(
                command_id,
                digest,
                kind,
                clock,
                {
                    "allocated_capital": format(proposed.allocated_capital, "f"),
                    "max_risk_per_trade": format(proposed.max_risk_per_trade, "f"),
                    "max_daily_loss": format(proposed.max_daily_loss, "f"),
                    "daily_net_realized_profit_target": None
                    if proposed.daily_net_realized_profit_target is None
                    else format(proposed.daily_net_realized_profit_target, "f"),
                    "version": proposed.version,
                },
            )
            applied = loop.apply_session_config(proposed, clock=clock)
            return CommandResult(
                command_id,
                "applied",
                "session config applied",
                {
                    "version": applied.version,
                    "allocated_capital": format(applied.allocated_capital, "f"),
                    "event_key": f"phase7-config-{applied.version}",
                    "utc_ns": clock.utc_ns,
                },
            )
        raise CommandRejected("unknown command")


def _effect_key(kind: str, payload: dict[str, object], result: CommandResult) -> str:
    _ = (kind, payload)
    applied = result.applied or {}
    event_key = applied.get("event_key")
    if not isinstance(event_key, str) or not event_key:
        raise CommandRejected("command effect is missing an authoritative Phase 7 event key")
    return event_key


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
