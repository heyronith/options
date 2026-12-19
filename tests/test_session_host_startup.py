"""A: StartingOwner must not deadlock; dashboard bind must succeed/fail within bounds."""

from __future__ import annotations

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
