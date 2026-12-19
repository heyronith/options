"""A: StartingOwner must not deadlock; dashboard bind must succeed/fail within bounds."""

from __future__ import annotations

import json
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeout

import pytest

from optionsbeta.config import load_config
from optionsbeta.dashboard.session_host import OwnerSlot, StartingOwner, start_dashboard_thread


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_starting_owner_update_phase_does_not_deadlock() -> None:
    owner = StartingOwner()
    errors: list[BaseException] = []

    def _worker(i: int) -> None:
        try:
            owner.update_phase(f"PHASE_{i % 3}", underlying_bars=i, ready_count=i % 2)
            snap = owner.copy_snapshot()
            assert snap["owner_epoch"] == owner.owner_epoch
            assert "warmup" in snap
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(_worker, i) for i in range(64)]
        for future in futures:
            future.result(timeout=5.0)
    assert not errors
    # Heartbeat must not advance merely because copy_snapshot was read.
    before = owner.heartbeat_mono_ns
    time.sleep(0.02)
    owner.copy_snapshot()
    assert owner.heartbeat_mono_ns == before
    owner.update_phase("WARMUP", underlying_bars=1)
    assert owner.heartbeat_mono_ns is not None and owner.heartbeat_mono_ns >= (before or 0)


def test_dashboard_thread_binds_and_shuts_down() -> None:
    config = load_config("config/system.yaml")
    port = _free_port()
    config = config.model_copy(
        update={"dashboard": config.dashboard.model_copy(update={"bind_host": "127.0.0.1", "bind_port": port})}
    )
    slot = OwnerSlot(StartingOwner())
    thread, server = start_dashboard_thread(slot, config=config, token="test-token")
    assert server.started is True
    assert thread.is_alive()
    slot.owner.update_phase("MODELS", models_warm=True)
    server.should_exit = True
    thread.join(timeout=5.0)
    assert not thread.is_alive()


def test_update_phase_under_timeout_budget() -> None:
    owner = StartingOwner()

    def _burst() -> None:
        for i in range(200):
            owner.update_phase("STARTING", underlying_bars=i)

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(_burst)
        try:
            future.result(timeout=3.0)
        except FuturesTimeout:
            pytest.fail("StartingOwner.update_phase deadlocked or exceeded 3s for 200 updates")


def test_dashboard_thread_bind_failure_surfaces_within_bound() -> None:
    config = load_config("config/system.yaml")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as held:
        held.bind(("127.0.0.1", 0))
        held.listen(1)
        port = int(held.getsockname()[1])
        config = config.model_copy(
            update={"dashboard": config.dashboard.model_copy(update={"bind_host": "127.0.0.1", "bind_port": port})}
        )
        started = time.monotonic()
        with pytest.raises(RuntimeError, match="bind"):
            start_dashboard_thread(OwnerSlot(StartingOwner()), config=config, token="test-token")
        assert time.monotonic() - started < 6.0, "bind failure must not hang past the bounded wait"


def test_starting_dashboard_serves_snapshot_while_phase_updates_race() -> None:
    """HTTP reads during rapid update_phase/apply_warmup must not block (no deadlock)."""
    import urllib.request

    from optionsbeta.activation.warmup import warmup_diagnostics

    config = load_config("config/system.yaml")
    port = _free_port()
    config = config.model_copy(
        update={"dashboard": config.dashboard.model_copy(update={"bind_host": "127.0.0.1", "bind_port": port})}
    )
    owner = StartingOwner()
    slot = OwnerSlot(owner)
    thread, server = start_dashboard_thread(slot, config=config, token="test-token")
    stop = threading.Event()
    warm = warmup_diagnostics(now_ns=time.time_ns(), underlying_bars=10, option_points={"C1": 3}, shortlist=("C1",))

    def _writer() -> None:
        i = 0
        while not stop.is_set():
            owner.update_phase("WARMUP", underlying_bars=i)
            owner.apply_warmup(warm)
            i += 1

    writer = threading.Thread(target=_writer, daemon=True)
    writer.start()
    try:
        for _ in range(10):
            request = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/snapshot",
                headers={"Host": f"127.0.0.1:{port}", "Authorization": "Bearer test-token"},
            )
            with urllib.request.urlopen(request, timeout=3.0) as response:
                body = json.loads(response.read())
            assert response.status == 200
            assert body["live_routing"] is False and body["paper_readiness"] == "NOT_READY"
        assert owner.copy_snapshot()["warmup"]["option_points"] == {"C1": 3}
    finally:
        stop.set()
        writer.join(timeout=3.0)
        server.should_exit = True
        thread.join(timeout=5.0)
    assert not writer.is_alive() and not thread.is_alive()


def test_owner_slot_heartbeat_follows_live_owner_after_attach() -> None:
    first = StartingOwner()
    slot = OwnerSlot(first)
    first.update_phase("MODELS")
    assert slot.heartbeat_mono_ns == first.heartbeat_mono_ns
    clock = slot.sample_clock()
    assert clock.utc_ns > 0 and clock.mono_ns >= 0

    class _Owner:
        heartbeat_mono_ns = 1

    attached = _Owner()
    slot.attach(attached)
    attached.heartbeat_mono_ns = 99
    assert slot.heartbeat_mono_ns == 99, "slot must not freeze the heartbeat seen at attach"
