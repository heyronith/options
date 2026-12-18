"""Local dashboard API: owner authority, security, isolation, and fail-closed commands."""

from __future__ import annotations

import asyncio
import threading
import time
from pathlib import Path

import httpx
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.dashboard.api import create_app
from optionsbeta.dashboard.hub import SnapshotHub
from optionsbeta.dashboard.security import DashboardSecurity
from optionsbeta.dashboard.snapshot import build_snapshot
from optionsbeta.execution.fixture_pipeline import default_fixture_frame
from optionsbeta.execution.owner import FixtureRuntimeOwner
from phase7_support import FEES

TOKEN = "local-dashboard-token"
HEADERS = {"Host": "127.0.0.1:8787", "Origin": "http://127.0.0.1:8787"}
READ = {**HEADERS, "Authorization": f"Bearer {TOKEN}"}


def _owner(tmp_path: Path, *, paper: bool = True) -> FixtureRuntimeOwner:
    frame = default_fixture_frame()
    owner = FixtureRuntimeOwner(
        tmp_path / "ops.sqlite",
        fees=FEES,
        config=load_config("config/system.yaml"),
        paper_submission_enabled=paper,
        shadow=not paper,
        clock=ReplayClock(frame.request.cutoff_ns),
        load_models=False,
    )
    owner.start()
    return owner


def _client(tmp_path: Path, *, paper: bool = True) -> tuple[FixtureRuntimeOwner, TestClient]:
    owner = _owner(tmp_path, paper=paper)
    security = DashboardSecurity(bind_host="127.0.0.1", bind_port=8787, token=TOKEN)
    app = create_app(owner, config=load_config("config/system.yaml"), security=security)
    return owner, TestClient(app)


def test_snapshot_is_backend_authoritative_and_fail_closed_on_missing_health(tmp_path: Path) -> None:
    owner, client = _client(tmp_path, paper=False)
    denied = client.get("/api/snapshot", headers={"Host": "127.0.0.1:8787"})
    assert denied.status_code == 403
    response = client.get("/api/snapshot", headers=READ)
    assert response.status_code == 200
    body = response.json()
    assert body["live_routing"] is False
    assert body["pnl"]["baseline"] is None
    assert body["pnl"]["edge_claimed"] is False
    assert body["paper_readiness"] == "NOT_READY"
    entitlement = next(item for item in body["health_matrix"] if item["field_id"] == "webull.entitlement")
    assert entitlement["available"] is False
    assert entitlement["value"] == "unknown"
    greeks = next(item for item in body["health_matrix"] if item["field_id"] == "option.observed_greeks")
    assert greeks["required"] is False
    remaining = body["ledger"]["remaining_trade_budget"]
    assert remaining == "50.00"
    owner.close()


def test_mutations_require_token_origin_and_csrf(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)
    owner.ingest_default_frame()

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
            conflict = await async_client.post(
                "/api/commands",
                headers={**HEADERS, "Authorization": f"Bearer {TOKEN}", "X-CSRF-Token": csrf},
                json={"command_id": "start-1", "kind": "graceful_stop"},
            )
            assert conflict.status_code == 409

    asyncio.run(_run())
    owner.close()


def test_session_command_cannot_raise_caps_or_bankroll(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)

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
                    "config": {"max_daily_loss": "50.01"},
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
    owner.close()


def test_dashboard_disconnect_does_not_halt_engine(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-iso", "kind": "trading_start"})
    assert start.status == "applied"
    assert owner.loop is not None
    before = owner.loop.runtime.supervisor.state
    snapshot = build_snapshot(
        owner.loop,
        config=load_config("config/system.yaml"),
        dashboard_connected=False,
        owner=owner,
    )
    assert snapshot["readiness"] == "NOT_READY"
    assert snapshot["engine_readiness"] == "READY"
    assert snapshot["supervisor"] != "HALTED"
    assert owner.loop.runtime.supervisor.state is before
    assert snapshot["engine_continues_without_dashboard"] is True
    owner.close()
    _ = client


def test_health_matrix_does_not_invent_vendor_quotes_or_entitlement(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)
    response = client.get("/api/snapshot", headers=READ)
    body = response.json()
    fields = {item["field_id"]: item for item in body["health_matrix"]}
    assert fields["underlying.bbo"]["available"] is False
    assert fields["option.observed_greeks"]["required"] is False
    assert fields["pricing.risk_free_rate"]["kind"] == "local_assumption"
    assert fields["quote_change.diagnostic"]["required"] is False
    assert fields["webull.rate_limit"]["available"] is False
    assert fields["webull.coverage"]["available"] is False
    assert fields["webull.gaps"]["available"] is False
    assert fields["hardware.pressure"]["available"] is True
    assert fields["storage.writer"]["available"] is True
    assert "Access-Control-Allow-Origin" not in response.headers
    owner.close()


def test_host_and_config_revision_fail_closed(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)
    denied = client.get("/api/snapshot", headers={"Host": "evil.example", "Authorization": f"Bearer {TOKEN}"})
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
    owner.close()


def test_hub_drop_does_not_block_publisher(tmp_path: Path) -> None:
    hub = SnapshotHub(max_queue=1)
    _id, queue = hub.subscribe()
    hub.publish({"snapshot_utc_ns": 1, "snapshot_version": 1})
    hub.publish({"snapshot_utc_ns": 2, "snapshot_version": 2})
    assert hub.dropped >= 1
    assert queue.qsize() == 1
    payload = queue.get_nowait()
    assert payload.get("gap") is True or payload.get("coalesced") is True
    _ = tmp_path


def test_websocket_requires_first_message_token_and_origin(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)
    try:
        with client.websocket_connect(
            "/api/ws",
            headers={"Host": "127.0.0.1:8787", "Origin": "http://127.0.0.1:8787"},
        ) as socket:
            socket.send_json({"token": "wrong"})
            socket.receive_json()
            raise AssertionError("unauthenticated websocket must close")
    except WebSocketDisconnect as exc:
        assert exc.code == 4403
    with client.websocket_connect(
        "/api/ws",
        headers={"Host": "127.0.0.1:8787", "Origin": "http://127.0.0.1:8787"},
    ) as socket:
        socket.send_json({"token": TOKEN})
        payload = socket.receive_json()
        assert payload["mode"] == "offline_replay"
        version = payload.get("snapshot_version")
        owner.ingest_default_frame()
        update = socket.receive_json()
        assert update.get("snapshot_version") is None or update.get("snapshot_version") >= (version or 0)
    owner.close()


def test_command_queue_bound_and_emergency_priority(tmp_path: Path) -> None:
    owner, _client_unused = _client(tmp_path)
    owner.commands._pending.append("busy")
    owner.commands._max_pending = 1
    rejected = owner.submit_command(
        {"command_id": "cfg-busy", "kind": "session_config", "expected_config_version": 1, "config": {}}
    )
    assert rejected.status == "rejected"
    applied = owner.submit_command({"command_id": "em-1", "kind": "emergency_stop"})
    assert applied.status == "applied"
    owner.close()


def test_slow_or_disconnected_dashboard_does_not_block_owner(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)
    hub = client.app.state.hub
    _id, queue = hub.subscribe()
    for index in range(8):
        hub.publish({"snapshot_utc_ns": index + 1, "snapshot_version": index + 1})
    before = owner.snapshot_version
    owner.ingest_default_frame()
    assert owner.snapshot_version > before
    assert queue.qsize() <= hub._max_queue
    hub.unsubscribe(_id)
    owner.advance_replay(default_fixture_frame().request.cutoff_ns + 1)
    assert owner.loop is not None
    owner.close()


def test_halt_is_not_paper_ready_and_budget_is_affordable(tmp_path: Path) -> None:
    owner, client = _client(tmp_path, paper=True)
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-halt", "kind": "trading_start"})
    assert start.status == "applied"
    emergency = owner.submit_command({"command_id": "em-halt", "kind": "emergency_stop"})
    assert emergency.status == "applied"
    snapshot = build_snapshot(
        owner.loop,
        config=load_config("config/system.yaml"),
        dashboard_connected=True,
        owner=owner,
    )
    assert snapshot["paper_readiness"] == "NOT_READY"
    assert snapshot["engine_readiness"] == "HALTED"
    remaining = snapshot["ledger"]["remaining_trade_budget"]
    assert remaining == "50.00"
    owner.close()
    _ = client


def test_publication_age_is_not_reset_by_heartbeat(tmp_path: Path) -> None:
    owner, _client_unused = _client(tmp_path)
    owner.ingest_default_frame()
    first = owner.copy_snapshot()
    assert first is not None
    published = first["admission"]["forecast_published_utc_ns"]
    owner.advance_replay(default_fixture_frame().request.cutoff_ns + 3_000_000_000)
    later = owner.copy_snapshot()
    assert later is not None
    assert later["admission"]["forecast_published_utc_ns"] == published
    assert later["admission"]["forecast_publications_age_ns"] >= 3_000_000_000
    fields = {item["field_id"]: item for item in later["health_matrix"]}
    assert fields["forecast.workers"]["available"] is False
    owner.close()


def test_closed_api_loop_does_not_stop_owner(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)
    owner.ingest_default_frame()
    with client:
        snapshot = client.get("/api/snapshot", headers=READ)
        assert snapshot.status_code == 200
    before = owner.snapshot_version
    owner.ingest_default_frame()
    assert owner.snapshot_version > before
    assert owner.writer_terminated() is False
    owner.close()


def test_stale_owner_heartbeat_is_not_engine_ready(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)
    owner.ingest_default_frame()
    start = owner.submit_command({"command_id": "start-stale-hb", "kind": "trading_start"})
    assert start.status in {"applied", "rejected"}
    owner.heartbeat_hold = True
    frozen = owner.heartbeat_mono_ns
    deadline = time.monotonic() + 0.4
    while time.monotonic() < deadline:
        if owner.heartbeat_mono_ns == frozen:
            time.sleep(0.05)
            if owner.heartbeat_mono_ns == frozen:
                break
        frozen = owner.heartbeat_mono_ns
        time.sleep(0.01)
    owner.heartbeat_mono_ns = time.monotonic_ns() - 3_000_000_000
    snapshot = client.get("/api/snapshot", headers=READ).json()
    assert snapshot["readiness"] == "NOT_READY"
    assert snapshot["engine_readiness"] != "READY"
    assert snapshot["heartbeat_age_mono_ns"] > 2_000_000_000
    owner.close()


def test_hub_coalesces_threadsafe_publishes(tmp_path: Path) -> None:
    hub = SnapshotHub(max_queue=2)

    async def _run() -> None:
        hub.bind_loop(asyncio.get_running_loop())
        _id, queue = hub.subscribe()
        for index in range(20):
            hub.publish_threadsafe({"snapshot_utc_ns": index, "snapshot_version": index + 1})
        await asyncio.sleep(0.05)
        assert queue.qsize() <= 2
        hub.unsubscribe(_id)
        hub.bind_loop(None)

    asyncio.run(_run())
    _ = tmp_path


def test_concurrent_dashboard_load_and_slow_client_isolation(tmp_path: Path) -> None:
    owner, client = _client(tmp_path)
    hub = client.app.state.hub
    _id, queue = hub.subscribe()
    stop = threading.Event()

    def _load() -> None:
        while not stop.is_set():
            owner.copy_snapshot()
            time.sleep(0.01)

    threads = [threading.Thread(target=_load) for _ in range(4)]
    for thread in threads:
        thread.start()
    before = owner.snapshot_version
    owner.ingest_default_frame()
    time.sleep(0.2)
    stop.set()
    for thread in threads:
        thread.join(timeout=2)
    assert owner.snapshot_version > before
    assert queue.qsize() <= hub._max_queue
    stats = owner.resource_stats()
    assert stats["pipeline_runs"] >= 1
    assert "hub_dropped" in stats
    assert owner.loop is not None
    assert owner.loop.runtime.supervisor.state.value != "HALTED"
    hub.unsubscribe(_id)
    owner.close()
    _ = client
