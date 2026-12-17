"""Local dashboard API: authority, security, isolation, and fail-closed commands."""

from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from optionsbeta.config import load_config
from optionsbeta.dashboard.api import create_app
from optionsbeta.dashboard.commands import CommandQueue, CommandRejected
from optionsbeta.dashboard.security import DashboardSecurity
from optionsbeta.dashboard.snapshot import build_snapshot
from optionsbeta.execution.paper_loop import PaperLoop
from optionsbeta.execution.paper_runtime import PaperRuntime
from phase7_support import FEES, OPEN, clock, health, store

TOKEN = "local-dashboard-token"
HEADERS = {"Host": "127.0.0.1:8787", "Origin": "http://127.0.0.1:8787"}


def _client(tmp_path: Path) -> tuple[object, PaperLoop, TestClient]:
    opened = store(tmp_path)
    runtime = PaperRuntime(opened, fees=FEES, paper_submission_enabled=True, committed_runtime=True)
    loop = PaperLoop(runtime, fees=FEES)
    sample = clock(OPEN)
    loop.reconcile(sample, health(sample))
    security = DashboardSecurity(bind_host="127.0.0.1", bind_port=8787, token=TOKEN)
    app = create_app(loop, config=load_config("config/system.yaml"), security=security)
    return opened, loop, TestClient(app)


def test_snapshot_is_backend_authoritative_and_fail_closed_on_missing_health(tmp_path: Path) -> None:
    opened, loop, client = _client(tmp_path)
    response = client.get("/api/snapshot", headers={"Host": "127.0.0.1:8787"})
    assert response.status_code == 200
    body = response.json()
    assert body["live_routing"] is False
    assert body["pnl"]["baseline"] is None
    assert body["pnl"]["edge_claimed"] is False
    entitlement = next(item for item in body["health_matrix"] if item["field_id"] == "webull.entitlement")
    assert entitlement["available"] is False
    assert entitlement["value"] == "unknown"
    greeks = next(item for item in body["health_matrix"] if item["field_id"] == "option.observed_greeks")
    assert greeks["required"] is False
    loop.runtime.close()
    opened.close()


def test_mutations_require_token_origin_and_csrf(tmp_path: Path) -> None:
    opened, loop, client = _client(tmp_path)

    async def _run() -> None:
        transport = httpx.ASGITransport(app=client.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8787") as async_client:
            denied = await async_client.post(
                "/api/commands",
                headers={"Host": "evil.example", "Origin": "http://127.0.0.1:8787"},
                json={"command_id": "x", "kind": "trading_start"},
            )
            assert denied.status_code == 403
            session = await async_client.get("/api/session", headers=HEADERS)
            csrf = session.json()["csrf"]
            missing = await async_client.post(
                "/api/commands",
                headers=HEADERS,
                json={"command_id": "start-1", "kind": "trading_start"},
            )
            assert missing.status_code == 403
            started = await async_client.post(
                "/api/commands",
                headers={**HEADERS, "Authorization": f"Bearer {TOKEN}", "X-CSRF-Token": csrf},
                json={"command_id": "start-1", "kind": "trading_start"},
            )
            assert started.status_code == 200
            assert started.json()["status"] == "applied"
            assert started.json()["applied"]["started"] is True
            retry = await async_client.post(
                "/api/commands",
                headers={**HEADERS, "Authorization": f"Bearer {TOKEN}", "X-CSRF-Token": csrf},
                json={"command_id": "start-1", "kind": "trading_start"},
            )
            assert retry.json()["command_id"] == "start-1"

    asyncio.run(_run())
    loop.runtime.close()
    opened.close()


def test_session_command_cannot_raise_caps_or_bankroll(tmp_path: Path) -> None:
    opened, loop, client = _client(tmp_path)

    async def _run() -> None:
        transport = httpx.ASGITransport(app=client.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8787") as async_client:
            csrf = (await async_client.get("/api/session", headers=HEADERS)).json()["csrf"]
            headers = {**HEADERS, "Authorization": f"Bearer {TOKEN}", "X-CSRF-Token": csrf}
            raised = await async_client.post(
                "/api/commands",
                headers=headers,
                json={
                    "command_id": "cfg-1",
                    "kind": "session_config",
                    "expected_config_version": 1,
                    "config": {"max_daily_loss": "5.01"},
                },
            )
            assert raised.status_code == 200
            assert raised.json()["status"] == "rejected"
            bankroll = await async_client.post(
                "/api/commands",
                headers=headers,
                json={
                    "command_id": "cfg-2",
                    "kind": "session_config",
                    "expected_config_version": 1,
                    "config": {"allocated_capital": "150.00"},
                },
            )
            assert bankroll.json()["status"] == "rejected"

    asyncio.run(_run())
    loop.runtime.close()
    opened.close()


def test_dashboard_disconnect_does_not_halt_engine(tmp_path: Path) -> None:
    opened, loop, client = _client(tmp_path)
    loop.start(clock(OPEN))
    before = loop.runtime.supervisor.state
    snapshot = build_snapshot(loop, config=load_config("config/system.yaml"), dashboard_connected=False)
    assert snapshot["readiness"] == "NOT_READY"
    assert snapshot["engine_readiness"] == "READY"
    assert snapshot["supervisor"] != "HALTED"
    assert loop.runtime.supervisor.state is before
    assert snapshot["engine_continues_without_dashboard"] is True
    loop.runtime.close()
    opened.close()


def test_health_matrix_does_not_invent_vendor_quotes_or_entitlement(tmp_path: Path) -> None:
    opened, loop, client = _client(tmp_path)
    response = client.get("/api/snapshot", headers={"Host": "127.0.0.1:8787"})
    body = response.json()
    fields = {item["field_id"]: item for item in body["health_matrix"]}
    assert fields["underlying.bbo"]["available"] is False
    assert fields["option.observed_greeks"]["required"] is False
    assert fields["pricing.risk_free_rate"]["kind"] == "local_assumption"
    assert fields["quote_change.diagnostic"]["required"] is False
    assert fields["webull.rate_limit"]["available"] is False
    assert fields["webull.coverage"]["available"] is False
    assert fields["webull.gaps"]["available"] is False
    assert "Access-Control-Allow-Origin" not in response.headers
    loop.runtime.close()
    opened.close()


def test_host_and_config_revision_fail_closed(tmp_path: Path) -> None:
    opened, loop, client = _client(tmp_path)
    denied = client.get("/api/snapshot", headers={"Host": "evil.example"})
    assert denied.status_code == 403

    async def _run() -> None:
        transport = httpx.ASGITransport(app=client.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8787") as async_client:
            csrf = (await async_client.get("/api/session", headers=HEADERS)).json()["csrf"]
            headers = {**HEADERS, "Authorization": f"Bearer {TOKEN}", "X-CSRF-Token": csrf}
            mismatch = await async_client.post(
                "/api/commands",
                headers=headers,
                json={
                    "command_id": "cfg-rev",
                    "kind": "session_config",
                    "expected_config_version": 99,
                    "config": {"max_daily_loss": "4.00"},
                },
            )
            assert mismatch.json()["status"] == "rejected"

    asyncio.run(_run())
    loop.runtime.close()
    opened.close()


def test_hub_drop_does_not_block_publisher(tmp_path: Path) -> None:
    from optionsbeta.dashboard.hub import SnapshotHub

    hub = SnapshotHub(max_queue=1)
    _id, queue = hub.subscribe()
    hub.publish({"snapshot_utc_ns": 1})
    hub.publish({"snapshot_utc_ns": 2})
    assert hub.dropped >= 1
    assert queue.qsize() == 1
    payload = queue.get_nowait()
    assert payload.get("gap") is True or payload.get("coalesced") is True



def test_websocket_requires_token_and_origin(tmp_path: Path) -> None:
    opened, loop, client = _client(tmp_path)
    try:
        with client.websocket_connect(
            "/api/ws?token=wrong",
            headers={"Host": "127.0.0.1:8787", "Origin": "http://127.0.0.1:8787"},
        ):
            raise AssertionError("unauthenticated websocket must close")
    except WebSocketDisconnect as exc:
        assert exc.code == 4403
    with client.websocket_connect(
        f"/api/ws?token={TOKEN}",
        headers={"Host": "127.0.0.1:8787", "Origin": "http://127.0.0.1:8787"},
    ) as socket:
        payload = socket.receive_json()
        assert payload["mode"] == "offline_replay"
    loop.runtime.close()
    opened.close()


def test_command_queue_bound_and_emergency_priority(tmp_path: Path) -> None:
    opened, loop, _client_unused = _client(tmp_path)
    queue = CommandQueue(max_pending=1)
    queue._pending.append("busy")
    try:
        queue.submit(loop, {"command_id": "cfg-busy", "kind": "session_config", "config": {}})
        raise AssertionError("full command queue must reject")
    except CommandRejected as exc:
        assert "full" in str(exc)
    applied = queue.submit(loop, {"command_id": "em-1", "kind": "emergency_stop"})
    assert applied.status == "applied"
    loop.runtime.close()
    opened.close()
