"""Dashboard host available from STARTING before auth/models; one owner slot, no second writer."""

from __future__ import annotations

import threading
import time
from typing import Any

import uvicorn

from optionsbeta.config import AppConfig
from optionsbeta.dashboard.api import create_app
from optionsbeta.dashboard.security import LOOPBACK_HOSTS, DashboardSecurity
from optionsbeta.monitoring.latency_monitor import LatencyMonitor
from optionsbeta.risk.types import ClockSample

STARTING_CLOCK_DOMAIN = "session-starting"
STARTUP_STOP: dict[str, str | None] = {"kind": None}


class StartingOwner:
    """Read-only placeholder owner until the authoritative runtime owner attaches."""

    def __init__(self) -> None:
        self.hub_dropped = 0
        # Heartbeat advances only on phase/warmup updates — not on every snapshot read.
        self.heartbeat_mono_ns: int | None = time.monotonic_ns()
        self.owner_epoch = time.time_ns()
        self.latency = LatencyMonitor()
        self._phase = "STARTING"
        self._publish = None
        self._lock = threading.RLock()
        self.stop_requested: str | None = None
        self._extra: dict[str, object] = {
            "auth_pending": True,
            "models_warm": False,
            "preflight_pending": True,
            "paper_authorization_pending": True,
            "entries_enabled": False,
            "live_routing": False,
            "context_bars_required": 256,
            "option_points_required": 32,
            "underlying_bars": 0,
            "underlying_known": False,
            "ready_count": 0,
            "warming_count": 0,
            "option_points": {},
            "warmup_state": "STARTING",
            "warmup_reasons": [],
        }

    def set_publish_hook(self, hook) -> None:
        self._publish = hook

    def sample_clock(self) -> ClockSample:
        """Paired sample in the owner ``sample_clock`` shape the dashboard API reads."""
        from optionsbeta.core.clock import SystemClock

        clock = SystemClock()
        return ClockSample(
            utc_ns=clock.utc_now_ns(),
            mono_ns=clock.monotonic_ns(),
            clock_domain_id=STARTING_CLOCK_DOMAIN,
        )

    def submit_command(self, payload: dict[str, object]) -> dict[str, object]:
        kind = str(payload.get("kind") or "")
        if kind in {"graceful_stop", "emergency_stop"}:
            with self._lock:
                self.stop_requested = kind
                self.heartbeat_mono_ns = time.monotonic_ns()
            STARTUP_STOP["kind"] = kind
            return {
                "status": "applied",
                "reason": f"{kind} requested during startup; session will stop and clean up",
                "live_routing": False,
            }
        if kind in {"trading_start", "session_recover"}:
            return {
                "status": "rejected",
                "reason": "authoritative owner not attached; entries and control remain disabled during STARTING",
                "live_routing": False,
            }
        return {"status": "rejected", "reason": f"unknown or unavailable command during STARTING: {kind}"}

    def touch_heartbeat(self) -> None:
        with self._lock:
            self.heartbeat_mono_ns = time.monotonic_ns()

    def update_phase(self, phase: str, **fields: object) -> None:
        with self._lock:
            self._phase = phase
            self._extra.update(fields)
            self.heartbeat_mono_ns = time.monotonic_ns()
        snap = self.copy_snapshot()
        if self._publish is not None and snap is not None:
            self._publish(snap)

    def apply_warmup(self, warmup: object) -> None:
        """Push actual warmup aggregates into the STARTING dashboard surface."""
        points = dict(getattr(warmup, "option_points", ()) or ())
        if isinstance(getattr(warmup, "option_points", None), tuple):
            points = dict(warmup.option_points)
        ready = sum(1 for count in points.values() if int(count) >= int(getattr(warmup, "option_points_required", 32)))
        warming = sum(1 for count in points.values() if int(count) < int(getattr(warmup, "option_points_required", 32)))
        self.update_phase(
            str(getattr(getattr(warmup, "state", None), "value", self._phase)),
            warmup_state=str(getattr(getattr(warmup, "state", None), "value", "")),
            underlying_bars=int(getattr(warmup, "underlying_bars", 0) or 0),
            underlying_known=bool(getattr(warmup, "underlying_known", True)),
            context_bars_required=int(getattr(warmup, "context_bars_required", 256) or 256),
            option_points_required=int(getattr(warmup, "option_points_required", 32) or 32),
            option_points={str(k): int(v) for k, v in points.items()},
            ready_count=ready,
            warming_count=warming,
            warmup_reasons=list(getattr(warmup, "reasons", ()) or ()),
            contracts=list(getattr(warmup, "contracts", ()) or ()),
            iv_points=dict(getattr(warmup, "iv_points", {}) or {}),
            mid_points=dict(getattr(warmup, "mid_points", {}) or {}),
            minutes_to_close=int(getattr(warmup, "minutes_to_close", 0) or 0),
        )

    def copy_snapshot(self) -> dict[str, object]:
        from optionsbeta.core.clock import SystemClock

        clock = SystemClock()
        with self._lock:
            extra = dict(self._extra)
            phase = self._phase
            heartbeat = self.heartbeat_mono_ns
        return {
            "readiness": "NOT_READY",
            "engine_readiness": phase,
            "paper_readiness": "NOT_READY",
            "source_readiness": phase,
            "blocking_reasons": ["session still starting; entries disabled"],
            "phase": phase,
            "owner_epoch": self.owner_epoch,
            "snapshot_utc_ns": clock.utc_now_ns(),
            "heartbeat_mono_ns": heartbeat,
            "live_routing": False,
            "orders": [],
            "positions": [],
            "ledger": {
                "cash": None,
                "starting_equity": None,
                "max_risk_per_trade": None,
                "max_daily_loss": None,
                "status": "unknown until the authoritative owner attaches",
            },
            "warmup": {
                "state": extra.get("warmup_state") or phase,
                "underlying_bars": int(extra.get("underlying_bars") or 0),
                "underlying_known": bool(extra.get("underlying_known")),
                "context_bars_required": int(extra.get("context_bars_required") or 256),
                "option_points_required": int(extra.get("option_points_required") or 32),
                "option_points": dict(extra.get("option_points") or {}),
                "ready_count": int(extra.get("ready_count") or 0),
                "warming_count": int(extra.get("warming_count") or 0),
                "reasons": list(extra.get("warmup_reasons") or []),
                "contracts": list(extra.get("contracts") or []),
                "iv_points": dict(extra.get("iv_points") or {}),
                "mid_points": dict(extra.get("mid_points") or {}),
            },
            "config": dict(extra.get("config") or {}),
            "source_health": extra.get("source_health"),
            "model_health": {
                "models_warm": bool(extra.get("models_warm", False)),
            },
            "preflight": {
                "pending": bool(extra.get("preflight_pending", True)),
            },
            "authorization": {
                "pending": bool(extra.get("auth_pending", True)),
                "paper_pending": bool(extra.get("paper_authorization_pending", True)),
            },
            "latency": self.latency.snapshot(),
            "session": {
                "phase": phase,
                **extra,
            },
        }

    def close(self) -> None:
        return None


class OwnerSlot:
    """Single authoritative owner reference the dashboard reads; swap without restarting HTTP."""

    def __init__(self, initial: Any | None = None) -> None:
        self._lock = threading.RLock()
        self._owner: Any = initial if initial is not None else StartingOwner()
        self.hub_dropped = 0
        self._publish = None

    @property
    def owner(self) -> Any:
        with self._lock:
            return self._owner

    @property
    def heartbeat_mono_ns(self) -> int | None:
        """Live owner heartbeat; a cached copy would freeze at attach and read as stale."""
        return getattr(self.owner, "heartbeat_mono_ns", None)

    @property
    def owner_epoch(self) -> int:
        return int(getattr(self.owner, "owner_epoch", 0) or 0)

    @property
    def latency(self) -> LatencyMonitor:
        owner = self.owner
        latency = getattr(owner, "latency", None)
        if isinstance(latency, LatencyMonitor):
            return latency
        fallback = LatencyMonitor()
        try:
            owner.latency = fallback
        except Exception:
            pass
        return fallback

    def attach(self, owner: Any) -> None:
        with self._lock:
            previous = self._owner
            if self._publish is not None and hasattr(owner, "set_publish_hook"):
                owner.set_publish_hook(self._publish)
            if previous is not None and previous is not owner and hasattr(previous, "set_publish_hook"):
                previous.set_publish_hook(None)
            self._owner = owner

    def set_publish_hook(self, hook) -> None:
        with self._lock:
            self._publish = hook
            if hasattr(self._owner, "set_publish_hook"):
                self._owner.set_publish_hook(hook)

    def sample_clock(self) -> Any:
        return self.owner.sample_clock()

    def copy_snapshot(self) -> dict[str, object] | None:
        return self.owner.copy_snapshot()

    def submit_command(self, payload: dict[str, object]) -> dict[str, object]:
        owner = self.owner
        submit = getattr(owner, "submit_command", None)
        if submit is None:
            return {"status": "rejected", "reason": "owner cannot accept commands", "live_routing": False}
        return submit(payload)

    def close(self) -> None:
        owner = self.owner
        if hasattr(owner, "close"):
            owner.close()


def start_dashboard_thread(
    slot: OwnerSlot,
    *,
    config: AppConfig,
    token: str | None = None,
) -> tuple[threading.Thread, uvicorn.Server]:
    """Serve loopback dashboard immediately; caller keeps the process alive."""
    import os
    from pathlib import Path

    dashboard = config.dashboard
    if dashboard.bind_host not in LOOPBACK_HOSTS:
        raise ValueError("dashboard bind host must be loopback")
    security = DashboardSecurity(
        bind_host=dashboard.bind_host,
        bind_port=dashboard.bind_port,
        token=token if token is not None else os.environ.get("OPTIONSBETA_DASHBOARD_TOKEN"),
    )
    app = create_app(slot, config=config, security=security, static_dir=Path("dashboard/dist"))
    uvi_config = uvicorn.Config(
        app,
        host=dashboard.bind_host,
        port=dashboard.bind_port,
        log_level="warning",
    )
    server = uvicorn.Server(uvi_config)

    def _run() -> None:
        server.run()

    thread = threading.Thread(target=_run, name="optionsbeta-dashboard", daemon=True)
    thread.start()
    # Bounded wait for bind — surface failure instead of hanging forever.
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if getattr(server, "started", False):
            break
        if not thread.is_alive():
            raise RuntimeError("dashboard server thread exited before bind")
        time.sleep(0.05)
    else:
        if not getattr(server, "started", False):
            server.should_exit = True
            raise RuntimeError("dashboard server failed to bind within 5s")
    return thread, server
