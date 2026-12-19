"""Dashboard host available from STARTING before auth/models; one owner slot, no second writer."""

from __future__ import annotations

import threading
from typing import Any

import uvicorn

from optionsbeta.config import AppConfig
from optionsbeta.dashboard.api import create_app
from optionsbeta.dashboard.security import LOOPBACK_HOSTS, DashboardSecurity


class StartingOwner:
    """Read-only placeholder owner until the authoritative runtime owner attaches."""

    def __init__(self) -> None:
        self.hub_dropped = 0
        self.heartbeat_mono_ns: int | None = None
        self._phase = "STARTING"
        self._publish = None
        self._lock = threading.Lock()
        self._extra: dict[str, object] = {
            "auth_pending": True,
            "models_warm": False,
            "preflight_pending": True,
            "paper_authorization_pending": True,
            "entries_enabled": False,
            "live_routing": False,
        }

    def set_publish_hook(self, hook) -> None:
        self._publish = hook

    def sample_clock(self) -> Any:
        from optionsbeta.core.clock import SystemClock

        return SystemClock()

    def update_phase(self, phase: str, **fields: object) -> None:
        with self._lock:
            self._phase = phase
            self._extra.update(fields)
            snap = self.copy_snapshot()
        if self._publish is not None and snap is not None:
            self._publish(snap)

    def copy_snapshot(self) -> dict[str, object]:
        from optionsbeta.core.clock import SystemClock

        clock = SystemClock()
        with self._lock:
            return {
                "readiness": "NOT_READY",
                "engine_readiness": self._phase,
                "paper_readiness": "NOT_READY",
                "source_readiness": self._phase,
                "blocking_reasons": ["session still starting; entries disabled"],
                "phase": self._phase,
                "snapshot_utc_ns": clock.utc_now_ns(),
                "heartbeat_mono_ns": clock.monotonic_ns(),
                "live_routing": False,
                "orders": [],
                "positions": [],
                "session": {
                    "phase": self._phase,
                    **self._extra,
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
        self.heartbeat_mono_ns: int | None = None
        self._publish = None

    @property
    def owner(self) -> Any:
        with self._lock:
            return self._owner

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

    dashboard = config.dashboard
    if dashboard.bind_host not in LOOPBACK_HOSTS:
        raise ValueError("dashboard bind host must be loopback")
    security = DashboardSecurity(
        bind_host=dashboard.bind_host,
        bind_port=dashboard.bind_port,
        token=token if token is not None else os.environ.get("OPTIONSBETA_DASHBOARD_TOKEN"),
    )
    app = create_app(slot, config=config, security=security, static_dir=__import__("pathlib").Path("dashboard/dist"))
    server = uvicorn.Server(
        uvicorn.Config(app, host=dashboard.bind_host, port=dashboard.bind_port, log_level="info")
    )

    def _run() -> None:
        server.run()

    thread = threading.Thread(target=_run, name="optionsbeta-dashboard", daemon=True)
    thread.start()
    return thread, server
