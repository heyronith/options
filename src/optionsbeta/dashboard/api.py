"""Local FastAPI read model and command adapter. No trading logic."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from optionsbeta.config import AppConfig, load_config
from optionsbeta.dashboard.commands import CommandRejected
from optionsbeta.dashboard.hub import SnapshotHub
from optionsbeta.dashboard.security import DashboardAuthError, DashboardSecurity
from optionsbeta.execution.owner import FixtureRuntimeOwner

STALE_NS = 2_000_000_000


def create_app(
    owner: FixtureRuntimeOwner,
    *,
    config: AppConfig | None = None,
    security: DashboardSecurity | None = None,
    static_dir: Path | None = None,
) -> FastAPI:
    app_config = config if config is not None else load_config("config/system.yaml")
    dashboard = app_config.dashboard
    guard = security or DashboardSecurity(
        bind_host=dashboard.bind_host,
        bind_port=dashboard.bind_port,
        token=None,
    )
    hub = SnapshotHub()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        hub.bind_loop(asyncio.get_running_loop())
        yield

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    app.state.owner = owner
    app.state.hub = hub
    app.state.security = guard
    app.state.config = app_config

    def current_snapshot(*, connected: bool) -> dict[str, object]:
        payload = owner.copy_snapshot()
        if payload is None:
            return {
                "readiness": "NOT_READY",
                "engine_readiness": "NOT_READY",
                "blocking_reasons": ["owner snapshot unavailable"],
                "dashboard_connected": connected,
                "live_routing": False,
            }
        snapshot = dict(payload)
        snapshot["dashboard_connected"] = connected
        snapshot["websocket_connected"] = hub.connected
        age = snapshot.get("snapshot_age_ns")
        stamp = snapshot.get("snapshot_utc_ns")
        clock = owner.sample_clock()
        if isinstance(stamp, int):
            age = max(0, clock.utc_ns - stamp)
            snapshot["snapshot_age_ns"] = age
        if not connected or (isinstance(age, int) and age > STALE_NS):
            snapshot["readiness"] = "NOT_READY"
            reasons = list(snapshot.get("blocking_reasons") or [])
            if not connected:
                reasons.append("dashboard snapshot may be stale or disconnected")
            elif isinstance(age, int) and age > STALE_NS:
                reasons.append("dashboard snapshot is stale")
            snapshot["blocking_reasons"] = reasons
        return snapshot

    def _publish(snapshot: dict[str, object]) -> None:
        owner.hub_dropped = hub.dropped
        hub.publish_threadsafe(snapshot)

    owner.set_publish_hook(_publish)

    @app.middleware("http")
    async def local_only(request: Request, call_next):
        try:
            guard.require_loopback_host(request.headers.get("host"))
            if request.method in {"POST", "PUT", "PATCH", "DELETE"}:
                guard.require_origin(request.headers.get("origin"), required=True)
        except DashboardAuthError as exc:
            return JSONResponse({"detail": str(exc)}, status_code=403)
        return await call_next(request)

    @app.get("/api/session")
    async def session(request: Request) -> dict[str, object]:
        guard.require_origin(request.headers.get("origin"), required=False)
        return {"csrf": guard.issue_csrf(), "bind": "loopback"}

    @app.get("/api/snapshot")
    async def get_snapshot(
        authorization: str | None = Header(default=None),
    ) -> dict[str, object]:
        try:
            guard.require_read(authorization=authorization)
        except DashboardAuthError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        started = time.monotonic_ns()
        payload = current_snapshot(connected=True)
        owner.latency.record("dashboard_snapshot", start_ns=started, end_ns=time.monotonic_ns())
        payload["latency"] = owner.latency.snapshot()
        return payload

    @app.post("/api/commands")
    async def post_command(
        payload: dict[str, object],
        authorization: str | None = Header(default=None),
        x_csrf_token: str | None = Header(default=None, alias="X-CSRF-Token"),
    ) -> dict[str, object]:
        try:
            guard.require_mutation(authorization=authorization, csrf=x_csrf_token)
            result = await asyncio.to_thread(owner.submit_command, payload)
        except DashboardAuthError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except CommandRejected as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return result.dump()

    @app.websocket("/api/ws")
    async def websocket_updates(socket: WebSocket) -> None:
        try:
            guard.require_websocket_transport(
                origin=socket.headers.get("origin"),
                host=socket.headers.get("host"),
            )
        except DashboardAuthError:
            await socket.close(code=4403)
            return
        await socket.accept()
        try:
            auth = await asyncio.wait_for(socket.receive_json(), timeout=2)
            token = None if not isinstance(auth, dict) else auth.get("token")
            guard.require_websocket(
                origin=socket.headers.get("origin"),
                host=socket.headers.get("host"),
                token=None if token is None else str(token),
            )
        except (DashboardAuthError, asyncio.TimeoutError, WebSocketDisconnect, ValueError, TypeError):
            await socket.close(code=4403)
            return
        subscriber_id, queue = hub.subscribe()
        hub.clear_gap()
        try:
            await socket.send_json(current_snapshot(connected=True))
            while True:
                try:
                    update = await asyncio.wait_for(queue.get(), timeout=2)
                except asyncio.TimeoutError:
                    await socket.send_json(
                        {
                            **current_snapshot(connected=True),
                            "heartbeat": True,
                            "resync": True,
                        }
                    )
                    continue
                await socket.send_json(update)
        except WebSocketDisconnect:
            pass
        finally:
            hub.unsubscribe(subscriber_id)

    dist = static_dir if static_dir is not None else Path("dashboard/dist")
    if dist.is_dir():
        assets = dist / "assets"
        if assets.is_dir():
            app.mount("/assets", StaticFiles(directory=assets), name="assets")

        @app.get("/")
        def index() -> FileResponse:
            return FileResponse(dist / "index.html")

    return app
