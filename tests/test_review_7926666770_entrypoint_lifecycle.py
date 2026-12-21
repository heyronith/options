"""Integrated paper lifecycle through the production gated operator entrypoint.

The command is ``python -m optionsbeta.operator paper --gated``. Market
observations are labeled gated test doubles supplied by a controlled source in
the child process. This is synthetic engineering evidence. It is not genuine
Webull evidence and does not authorize paper trading.

The child clock is placed on the gated fixture session date because that
synthetic contract expires on 2026-12-18. Settlement is reached by advancing
that controlled clock to the next regular session.
"""

from __future__ import annotations

import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 to run local model weights",
)

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "local-lifecycle-test"

LAUNCHER = r'''
import json
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

control = Path("control.json")

def state():
    try:
        return json.loads(control.read_text())
    except Exception:
        return {}

target = datetime(2026, 12, 14, 15, 2, 15, tzinfo=timezone.utc).timestamp()
base_real = time.monotonic()
real_monotonic = time.monotonic

def shifted_ns():
    elapsed = real_monotonic() - base_real
    return int((target + elapsed) * 1_000_000_000) + int(state().get("clock_offset_ns", 0))

time.time_ns = shifted_ns
time.time = lambda: shifted_ns() / 1_000_000_000

import optionsbeta.dashboard.__main__ as dashboard
from optionsbeta.execution.real_pipeline import SampleCycle, book_updates_from_frame
from optionsbeta.execution.real_source import (
    GatedTestMarketSource,
    SourceRejected,
    gated_real_frame,
    restamp_gated_frame,
)

class ControlledSource(GatedTestMarketSource):
    """Controlled gated test double for the production entrypoint."""

    def sample(self, *, now_ns, now_mono_ns):
        current = state()
        if current.get("disconnect"):
            self.is_connected = False
            raise SourceRejected("controlled gated source disconnected")
        template = gated_real_frame(
            bid=str(current.get("bid", "0.01")),
            ask=str(current.get("ask", "0.04")),
            option_overrides={
                "bid_size": int(current.get("bid_size", 5)),
                "ask_size": int(current.get("ask_size", 5)),
            },
        )
        self.generation += 1
        frame = restamp_gated_frame(
            template, now_ns=now_ns, now_mono_ns=now_mono_ns, generation=self.generation
        )
        minute = 60_000_000_000
        aligned_end = now_ns - (now_ns % minute)
        shift = aligned_end - frame.request.candles[-1].candle.end_ns
        candles = tuple(
            item.model_copy(
                update={
                    "candle": item.candle.model_copy(
                        update={
                            "start_ns": item.candle.start_ns + shift,
                            "end_ns": item.candle.end_ns + shift,
                        }
                    ),
                    "received_ns": item.received_ns + shift,
                    "available_ns": item.available_ns + shift,
                }
            )
            for item in frame.request.candles
        )

        def shift_series(points):
            return tuple(
                point.model_copy(
                    update={
                        "timestamp_ns": point.timestamp_ns + shift,
                        "available_ns": point.available_ns + shift,
                    }
                )
                for point in points
            )

        request = frame.request.model_copy(
            update={
                "candles": candles,
                "iv_series": shift_series(frame.request.iv_series),
                "premium_series": shift_series(frame.request.premium_series),
            }
        )
        return replace(frame, request=request)

    def sample_cycle(self, *, now_ns, now_mono_ns):
        frame = self.sample(now_ns=now_ns, now_mono_ns=now_mono_ns)
        return SampleCycle(frame=frame, books=book_updates_from_frame(frame))

dashboard.GatedTestMarketSource = ControlledSource

from optionsbeta.operator.__main__ import main

main(["paper", "--gated"])
'''


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class Entrypoint:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.port = _free_port()
        self.process: subprocess.Popen[bytes] | None = None
        self.control = {
            "bid": "0.01",
            "ask": "0.04",
            "bid_size": 5,
            "ask_size": 5,
            "disconnect": False,
            "clock_offset_ns": 0,
        }
        root.mkdir(parents=True, exist_ok=True)
        (root / "config").mkdir(exist_ok=True)
        config = (ROOT / "config/system.yaml").read_text(encoding="utf-8")
        (root / "config/system.yaml").write_text(
            config.replace("bind_port: 8787", f"bind_port: {self.port}"), encoding="utf-8"
        )
        models = root / "models"
        if not models.exists():
            models.symlink_to(ROOT / "models")
        (root / "launch.py").write_text(LAUNCHER, encoding="utf-8")
        self.write_control()

    def write_control(self, **changes: object) -> None:
        self.control.update(changes)
        temporary = self.root / "control.json.tmp"
        temporary.write_text(json.dumps(self.control), encoding="utf-8")
        temporary.replace(self.root / "control.json")

    def start(self) -> None:
        env = os.environ.copy()
        env.update(
            {
                "OPTIONSBETA_FORECAST_WEIGHTS": "1",
                "OPTIONSBETA_DASHBOARD_TOKEN": TOKEN,
                "PYTHONPATH": str(ROOT / "src"),
            }
        )
        log = (self.root / "entrypoint.log").open("ab")
        self.process = subprocess.Popen(
            [sys.executable, "launch.py"],
            cwd=self.root,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise AssertionError((self.root / "entrypoint.log").read_text(errors="replace")[-2000:])
            try:
                self.snapshot()
                return
            except (urllib.error.URLError, OSError, TimeoutError):
                time.sleep(0.2)
        raise AssertionError("production entrypoint did not become available")

    def stop(self) -> None:
        if self.process is None:
            return
        self.process.terminate()
        try:
            self.process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=10)
        self.process = None

    def _request(self, method: str, path: str, body: dict[str, object] | None = None, csrf: str | None = None):
        headers = {
            "Host": f"127.0.0.1:{self.port}",
            "Origin": f"http://127.0.0.1:{self.port}",
            "Authorization": f"Bearer {TOKEN}",
            "Accept": "application/json",
        }
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        if csrf is not None:
            headers["X-CSRF-Token"] = csrf
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, headers=headers, method=method
        )
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.loads(response.read().decode("utf-8"))

    def snapshot(self) -> dict[str, object]:
        return self._request("GET", "/api/snapshot")

    def command(self, payload: dict[str, object]) -> dict[str, object]:
        csrf = self._request("GET", "/api/session")["csrf"]
        return self._request("POST", "/api/commands", payload, csrf=str(csrf))

    def events(self) -> list[tuple[str, dict[str, object]]]:
        path = self.root / ".local/gated-operator/session.sqlite"
        if not path.exists():
            return []
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as conn:
            rows = list(conn.execute("select kind, payload_json from event_journal order by rowid"))
        return [(kind, json.loads(payload)) for kind, payload in rows]

    def kinds(self) -> list[str]:
        return [kind for kind, _ in self.events()]

    def wait_for(self, predicate, *, timeout: float, label: str):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self.snapshot()
            if predicate(last):
                return last
            time.sleep(0.2)
        reasons = [
            payload.get("reasons")
            for kind, payload in self.events()
            if kind in {"phase8_admit_effect", "phase8_halt"}
        ][-8:]
        raise AssertionError(f"timed out waiting for {label}: last={json.dumps(last, default=str)[:1500]} reasons={reasons}")


def _position_quantity(snapshot: dict[str, object]) -> int:
    positions = snapshot.get("positions")
    if not isinstance(positions, dict):
        return 0
    rows = positions.get("positions")
    if not isinstance(rows, dict):
        return 0
    return sum(int(item.get("quantity") or 0) for item in rows.values() if isinstance(item, dict))


def _orders(snapshot: dict[str, object]) -> dict[str, dict[str, object]]:
    orders = snapshot.get("orders")
    return orders if isinstance(orders, dict) else {}


def _prepare(entrypoint: Entrypoint, *, risk: str) -> None:
    entrypoint.wait_for(
        lambda snap: int((snap.get("resources") or {}).get("admit_generation") or 0) > 0,
        timeout=60,
        label="first admitted gated frame",
    )
    configured = entrypoint.command(
        {
            "command_id": "cfg-entrypoint",
            "kind": "session_config",
            "expected_config_version": 1,
            "config": {"max_risk_per_trade": risk, "max_daily_loss": risk},
        }
    )
    assert configured["status"] == "applied", configured
    started = entrypoint.command({"command_id": "start-entrypoint", "kind": "trading_start"})
    assert started["status"] == "applied", started


def test_production_entrypoint_reserve_fill_exit_restart_and_settlement(tmp_path: Path) -> None:
    entrypoint = Entrypoint(tmp_path / "roundtrip")
    try:
        entrypoint.start()
        _prepare(entrypoint, risk="5.00")
        filled = entrypoint.wait_for(lambda snap: _position_quantity(snap) >= 1, timeout=60, label="simulated fill")
        kinds = entrypoint.kinds()
        assert "phase7_reserve" in kinds
        assert "phase7_submit" in kinds
        assert "phase7_fill" in kinds
        buys = [
            order
            for order in _orders(filled).values()
            if isinstance(order.get("intent"), dict) and order["intent"].get("side") == "BUY"
        ]
        assert buys and buys[0].get("reservation_id")
        assert "admission or execution mutation is unproven" not in [
            payload.get("reason") for kind, payload in entrypoint.events() if kind == "phase8_halt"
        ]

        # Restart while the simulated position is open. Recovery must retain it
        # and must not create another entry.
        entrypoint.stop()
        entrypoint.start()
        recovered = entrypoint.wait_for(
            lambda snap: _position_quantity(snap) >= 1 or bool((snap.get("resources") or {}).get("recovery_required")),
            timeout=60,
            label="restart state",
        )
        assert _position_quantity(recovered) == _position_quantity(filled)
        buy_count = sum(
            1
            for order in _orders(recovered).values()
            if isinstance(order.get("intent"), dict) and order["intent"].get("side") == "BUY"
        )
        assert buy_count == len(buys)
        recover = entrypoint.command(
            {"command_id": "recover-entrypoint", "kind": "session_recover", "reason": "controlled restart"}
        )
        assert recover["status"] in {"applied", "rejected"}

        emergency = entrypoint.command(
            {"command_id": "emergency-entrypoint", "kind": "emergency_stop", "reason": "controlled emergency exit"}
        )
        assert emergency["status"] == "applied", emergency
        entrypoint.write_control(bid="0.03", ask="0.05")
        closed = entrypoint.wait_for(lambda snap: _position_quantity(snap) == 0, timeout=60, label="emergency exit")
        sells = [
            order
            for order in _orders(closed).values()
            if isinstance(order.get("intent"), dict) and order["intent"].get("side") == "SELL"
        ]
        assert sells and any(order.get("fills") for order in sells)
        ledger = closed["ledger"]
        assert isinstance(ledger, dict)
        assert ledger.get("unsettled"), ledger

        # Next regular session open settles the simulated sale proceeds.
        entrypoint.write_control(clock_offset_ns=24 * 60 * 60 * 1_000_000_000)
        settled = entrypoint.wait_for(
            lambda snap: isinstance(snap.get("ledger"), dict) and not snap["ledger"].get("unsettled"),
            timeout=60,
            label="T+1 settlement",
        )
        assert isinstance(settled["ledger"], dict)
        assert "phase7_settlement" in entrypoint.kinds()
        assert settled.get("live_routing") is False
    finally:
        entrypoint.stop()


def test_production_entrypoint_partial_fill_and_cancel(tmp_path: Path) -> None:
    entrypoint = Entrypoint(tmp_path / "partial")
    entrypoint.write_control(ask_size=1)
    try:
        entrypoint.start()
        _prepare(entrypoint, risk="50.00")
        entrypoint.wait_for(
            lambda snap: any(
                int(order.get("filled_qty") or 0) > 0 and int(order.get("remaining_qty") or 0) > 0
                for order in _orders(snap).values()
            )
            or "phase7_canceled" in entrypoint.kinds(),
            timeout=60,
            label="partial fill",
        )
        entrypoint.wait_for(lambda snap: "phase7_canceled" in entrypoint.kinds(), timeout=30, label="cancel of remainder")
        fills = [payload for kind, payload in entrypoint.events() if kind == "phase7_fill"]
        assert any(int(payload.get("remaining_qty") or 0) > 0 for payload in fills), fills
        assert "phase7_canceled" in entrypoint.kinds()
        assert "phase7_reserve" in entrypoint.kinds()
    finally:
        entrypoint.stop()


def test_production_entrypoint_source_fault_does_not_submit(tmp_path: Path) -> None:
    entrypoint = Entrypoint(tmp_path / "fault")
    entrypoint.write_control(disconnect=True)
    try:
        entrypoint.start()
        entrypoint.wait_for(
            lambda snap: any(kind == "phase8_halt" for kind in entrypoint.kinds()),
            timeout=60,
            label="source fault halt",
        )
        started = entrypoint.command({"command_id": "start-fault", "kind": "trading_start"})
        time.sleep(2)
        snapshot = entrypoint.snapshot()
        assert _orders(snapshot) == {}
        assert _position_quantity(snapshot) == 0
        assert "phase7_submit" not in entrypoint.kinds()
        assert started["status"] in {"applied", "rejected"}
        assert snapshot.get("live_routing") is False
    finally:
        entrypoint.stop()
