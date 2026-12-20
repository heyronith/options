"""Consolidated integration evidence for PR #25 comment 7891200762.

Controlled SDK and authorization fixtures only. These inputs are synthetic.
No Webull authentication and no live orders.
"""

from __future__ import annotations

import json
import socket
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.activation.scope import DATED_SCOPE_ID
from optionsbeta.dashboard.session_host import STARTUP_STOP, StartingOwner
from optionsbeta.execution.real_source import WebullReadOnlySource
from optionsbeta.market_data.runtime import SampleView, capture_sample_view
from optionsbeta.operator import __main__ as operator_module


def _auth(path: Path, *, mode: str, session_id: str = "monday-integrated", expires: str = "2026-12-21T20:50:00Z") -> Path:
    path.write_text(
        "\n".join(
            [
                "OPTIONSBETA_SESSION_AUTHORIZATION",
                f"session_id: {session_id}",
                f"mode: {mode}",
                f"scope: {DATED_SCOPE_ID}",
                f"expires_utc: {expires}",
                "owner_statement: controlled offline authorization fixture",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def test_screened_marker_binds_date_rule_session_and_membership(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    auth = _auth(tmp_path / "discovery.txt", mode="read_only_discovery")
    monkeypatch.setenv("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", str(auth))
    marker = tmp_path / "shortlist.txt.screened"
    marker.write_text("screened\n", encoding="utf-8")
    assert not operator_module._screened_marker_matches(marker, ("A",))

    operator_module._write_screened_marker(marker, ("A", "B"))
    payload = json.loads(marker.read_text(encoding="utf-8"))
    assert payload["status"] == "screened"
    assert payload["session_id"] == "monday-integrated"
    assert payload["scope"] == DATED_SCOPE_ID
    assert payload["shortlist"] == ["A", "B"]
    assert operator_module._screened_marker_matches(marker, ("A", "B"))
    assert not operator_module._screened_marker_matches(marker, ("A",))

    payload["session_date"] = "2026-12-18"
    marker.write_text(json.dumps(payload), encoding="utf-8")
    assert not operator_module._screened_marker_matches(marker, ("A", "B"))


def test_monday_deadline_caps_authorization_and_later_sessions_use_their_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monday = datetime(2026, 12, 21, 15, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: int(monday.timestamp() * 1_000_000_000))
    later_expiry = datetime(2099, 1, 1, tzinfo=timezone.utc)
    cap = int(datetime(2026, 12, 21, 20, 50, tzinfo=timezone.utc).timestamp() * 1_000_000_000)
    assert operator_module._effective_deadline_ns(later_expiry) == cap
    earlier = datetime(2026, 12, 21, 19, 0, tzinfo=timezone.utc)
    assert operator_module._effective_deadline_ns(later_expiry, earlier) == int(earlier.timestamp() * 1_000_000_000)

    tuesday = datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: int(tuesday.timestamp() * 1_000_000_000))
    own_expiry = datetime(2026, 12, 22, 20, 0, tzinfo=timezone.utc)
    assert operator_module._effective_deadline_ns(own_expiry) == int(own_expiry.timestamp() * 1_000_000_000)


def test_starting_dashboard_does_not_invent_ledger_values() -> None:
    snapshot = StartingOwner().copy_snapshot()
    ledger = snapshot["ledger"]
    assert ledger["cash"] is None
    assert ledger["starting_equity"] is None
    assert ledger["max_risk_per_trade"] is None
    assert "contracts" in snapshot["warmup"]
    assert "iv_points" in snapshot["warmup"]
    assert "mid_points" in snapshot["warmup"]


def test_startup_stop_is_latched_for_graceful_and_emergency() -> None:
    STARTUP_STOP["kind"] = None
    try:
        for kind in ("graceful_stop", "emergency_stop"):
            owner = StartingOwner()
            result = owner.submit_command({"command_id": f"stop-{kind}", "kind": kind})
            assert result["status"] == "applied"
            assert STARTUP_STOP["kind"] == kind
            assert owner.stop_requested == kind
    finally:
        STARTUP_STOP["kind"] = None


def test_sample_view_carries_membership_probes_pins_and_clock_generation() -> None:
    fields = SampleView.__dataclass_fields__
    for name in (
        "membership_ids",
        "probe_ids",
        "dynamic_membership",
        "pinned_ids",
        "clock_generation",
        "state_generation",
        "stream_generation",
        "stock_generation",
    ):
        assert name in fields
    assert callable(capture_sample_view)


def test_screening_cash_uses_durable_ledger_and_unknown_when_unreadable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert str(operator_module._screening_cash_from_ledger()) == "50.00"
    ledger = tmp_path / ".local" / "real-operator"
    ledger.mkdir(parents=True)
    (ledger / "session.sqlite").write_bytes(b"not a database")
    assert operator_module._screening_cash_from_ledger() is None

    import sqlite3

    (ledger / "session.sqlite").unlink()
    connection = sqlite3.connect(ledger / "session.sqlite")
    connection.execute(
        "CREATE TABLE event_journal (id INTEGER PRIMARY KEY, kind TEXT, payload_json TEXT)"
    )
    connection.execute(
        "INSERT INTO event_journal(kind, payload_json) VALUES (?, ?)",
        (
            "phase7_snapshot",
            json.dumps(
                {
                    "ledger": {
                        "settled_cash": "80.00",
                        "reserved": "10.00",
                        "daily_loss": "35.00",
                        "unknown_settlement": False,
                    }
                }
            ),
        ),
    )
    connection.commit()
    connection.close()
    assert str(operator_module._screening_cash_from_ledger()) == "15.00"


def test_exposure_status_reports_open_position_as_unresolved() -> None:
    owner = SimpleNamespace(
        copy_snapshot=lambda: {
            "positions": [{"instrument_id": "held", "quantity": 1}],
            "orders": [],
            "ledger": {"reserved": "20.00", "settled_cash": "80.00"},
        }
    )
    status = operator_module._exposure_status(owner)
    assert status["unresolved"] is True
    assert status["positions"][0]["instrument_id"] == "held"
    flat = SimpleNamespace(copy_snapshot=lambda: {"positions": [], "orders": [], "ledger": {}})
    assert operator_module._exposure_status(flat)["unresolved"] is False


def test_empty_dynamic_membership_does_not_emit_probe_frames() -> None:
    source = WebullReadOnlySource(shortlist=())
    source._connected = True
    contract = SimpleNamespace(instrument_id="PROBE")
    snapshot = SimpleNamespace(contract=contract)
    view = SimpleNamespace(
        coverage=SimpleNamespace(observational=(snapshot,), cutoff_ns=1),
        membership_ids=(),
        probe_ids=("PROBE",),
        dynamic_membership=True,
        pinned_ids=(),
        monitor_error=None,
        state_generation=1,
        stream_generation=1,
        stock_generation=1,
        clock_generation=0,
    )
    source._runtime = SimpleNamespace(dynamic_membership=True, membership_ids=(), _probe_ids={"PROBE"})
    source._capture_view = lambda: view  # type: ignore[method-assign]
    source._maybe_clear_series_on_generation = lambda view: None  # type: ignore[method-assign]
    cycle = source.sample_cycle(now_ns=1, now_mono_ns=1)
    assert cycle.frame is None
    assert source.shortlist == ()


def _monday_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Controlled Monday 2026-12-21 10:00 CT wall clock. Monotonic time stays real."""
    target = int(datetime(2026, 12, 21, 16, 0, tzinfo=timezone.utc).timestamp() * 1_000_000_000)
    offset = target - time.time_ns()
    monkeypatch.setattr(time, "time_ns", lambda offset=offset, real=time.time_ns: real() + offset)
    monkeypatch.setattr(time, "time", lambda offset=offset, real=time.time: real() + offset / 1_000_000_000)


def test_production_source_connects_through_injected_sdk_and_screens(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sdk_fixture_7891200762 as fixture

    _monday_clock(monkeypatch)
    auth = _auth(tmp_path / "discovery.txt", mode="read_only_discovery")
    review = tmp_path / "review.txt"
    from optionsbeta.activation.review import current_git_head

    review.write_text(
        "\n".join(
            [
                "OPTIONSBETA_ACTIVATION_REVIEW",
                f"git_head: {current_git_head()}",
                "status: ACCEPT",
                "reviewer: controlled-fixture",
                "reviewed_utc: 2026-12-20T00:00:00Z",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("OPTIONSBETA_ACTIVATION_REVIEW_PATH", str(review))
    attestation = tmp_path / "attestation.txt"
    attestation.write_text(
        "\n".join(
            [
                "OPTIONSBETA_OWNER_ATTESTATION",
                "owner_statement: synthetic test attestation; no Webull access",
                "policy_amendment: 7818703537",
                "mode: no_market_data_retention",
                f"scope: {DATED_SCOPE_ID}",
                "authorization_basis: owner_confirmed_webull_licensing_processing_retention",
                "expires_utc: 2026-12-21T20:50:00Z",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(attestation))
    inputs = tmp_path / "verified_inputs.txt"
    inputs.write_text(
        "\n".join(
            [
                "# Controlled fixture copy of the verified fee, rate, and dividend inputs.",
                "fee_version: webull-paper-fee-v1",
                "fee_per_contract_open: 0.55",
                "fee_per_contract_close: 0.55",
                "rate_assumption_version: verified-rate-v1",
                "risk_free_rate: 0.05",
                "dividend_assumption_version: verified-dividend-v1",
                "dividend_schedule_kind: continuous_yield",
                "dividend_yield: 0",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("OPTIONSBETA_VERIFIED_INPUTS_PATH", str(inputs))
    monkeypatch.setattr("optionsbeta.market_data.probe._clients", lambda *args, **kwargs: fixture.clients())
    source = WebullReadOnlySource(
        authorization_path=str(auth),
        clock_domain_id="real-operator",
        context_bars=256,
        screening_cash=operator_module._screening_cash_from_ledger(),
    )
    try:
        source.connect(mode="read_only_discovery")
        assert source.connect_mode == "read_only_discovery"
        deadline = time.monotonic() + 20
        view = None
        while time.monotonic() < deadline:
            try:
                view = source._capture_view()
            except Exception:
                view = None
            runtime = source._runtime
            if runtime is not None and runtime.universe is not None and view is not None and view.coverage.observational:
                break
            time.sleep(0.25)
        assert source._runtime is not None and source._runtime.universe is not None
        assert view is not None
        assert view.dynamic_membership is True
        probes = set(view.probe_ids)
        members = set(view.membership_ids)
        assert probes.isdisjoint(members)
        cycle = source.sample_cycle(now_ns=time.time_ns(), now_mono_ns=time.monotonic_ns())
        if cycle.frame is not None:
            ids = {cycle.frame.contract.instrument_id, *(item.contract.instrument_id for item in cycle.frame.cycle_candidates)}
            assert ids.isdisjoint(probes - members)
        assert len(view.membership_ids) <= 5
    finally:
        source.disconnect()


def test_dashboard_port_is_loopback_configuration() -> None:
    from optionsbeta.config import load_config

    config = load_config("config/system.yaml")
    assert config.dashboard.bind_host == "127.0.0.1"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        assert sock.getsockname()[0] == "127.0.0.1"
    _ = threading
    _ = time
