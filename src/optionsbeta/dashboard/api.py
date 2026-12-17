"""Local FastAPI read model and command adapter. No trading logic."""

from __future__ import annotations

import time
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from optionsbeta.config import AppConfig, load_config
from optionsbeta.dashboard.commands import CommandQueue, CommandRejected
from optionsbeta.dashboard.hub import SnapshotHub
from optionsbeta.dashboard.security import DashboardAuthError, DashboardSecurity
from optionsbeta.dashboard.snapshot import build_snapshot
from optionsbeta.execution.paper_loop import PaperLoop


def create_app(
    loop: PaperLoop,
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
    commands = CommandQueue()
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.state.loop = loop
    app.state.hub = hub
    app.state.commands = commands
    app.state.security = guard
    app.state.config = app_config

    def snapshot(*, connected: bool) -> dict[str, object]:
        return build_snapshot(
            loop,
            config=app_config,
            dashboard_connected=connected,
            websocket_connected=hub.connected,
        )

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
    async def get_snapshot() -> dict[str, object]:
        started = time.monotonic_ns()
        payload = snapshot(connected=True)
        loop.latency.record("dashboard_snapshot", start_ns=started, end_ns=time.monotonic_ns())
        payload["latency"] = loop.latency.snapshot()
        return payload

    @app.post("/api/commands")
    async def post_command(
        payload: dict[str, object],
        authorization: str | None = Header(default=None),
        x_csrf_token: str | None = Header(default=None, alias="X-CSRF-Token"),
    ) -> dict[str, object]:
        try:
            guard.require_mutation(authorization=authorization, csrf=x_csrf_token)
            result = commands.submit(loop, payload)
        except DashboardAuthError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except CommandRejected as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        hub.publish(snapshot(connected=hub.connected))
        return result.dump()

    @app.websocket("/api/ws")
    async def websocket_updates(socket: WebSocket) -> None:
        token = socket.query_params.get("token")
        try:
            guard.require_websocket(
                origin=socket.headers.get("origin"),
                host=socket.headers.get("host"),
                token=token,
            )
        except DashboardAuthError:
            await socket.close(code=4403)
            return
        await socket.accept()
        subscriber_id, queue = hub.subscribe()
        try:
            await socket.send_json(snapshot(connected=True))
            while True:
                update = await queue.get()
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
