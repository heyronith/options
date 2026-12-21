"""Targeted checks for diagnostic screening-budget wiring and pre-connection gates.

Fixtures are controlled offline inputs. They are not market observations and do
not authenticate to Webull.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.activation.inputs import load_verified_inputs
from optionsbeta.activation.review import current_git_head
from optionsbeta.market_data.runtime import MarketRuntime
from optionsbeta.operator import __main__ as operator_module
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from test_review_7876059189_evidence import _ScreenRuntime, _contract, _observation
from optionsbeta.market_data.sessions import instant
from datetime import date

SESSION_ID = "monday-diagnostic-7919708033"
MONDAY_OPEN = datetime(2026, 12, 21, 15, 0, tzinfo=timezone.utc)


def _write(path: Path, lines: list[str]) -> Path:
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _prepare(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, expiry: str = "2026-12-21T20:50:00Z") -> Path:
    repo = Path(__file__).resolve().parents[1]
    monkeypatch.chdir(tmp_path)
    # The command runs outside the checkout directory. Bind git lookups to this
    # repository so the review SHA check does not depend on ambient GIT_DIR.
    monkeypatch.setenv("GIT_DIR", str(repo / ".git"))
    monkeypatch.setenv("GIT_WORK_TREE", str(repo))
    (tmp_path / "config").symlink_to(repo / "config", target_is_directory=True)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: int(MONDAY_OPEN.timestamp() * 1_000_000_000))
    monkeypatch.setattr("optionsbeta.activation.review.git_tree_clean", lambda: True)

    auth = _write(
        tmp_path / "session_preflight_20261221.txt",
        [
            "OPTIONSBETA_SESSION_AUTHORIZATION",
            f"session_id: {SESSION_ID}",
            "mode: read_only_preflight",
            "scope: aapl_rule_v1_0_14_dte",
            f"expires_utc: {expiry}",
            "owner_statement: controlled offline authorization fixture",
        ],
    )
    review = _write(
        tmp_path / "activation_review_20261221.txt",
        [
            "OPTIONSBETA_ACTIVATION_REVIEW",
            f"git_head: {current_git_head()}",
            "status: ACCEPT",
            "reviewer: controlled-fixture",
            "reviewed_utc: 2026-12-21T00:00:00Z",
        ],
    )
    attestation = _write(
        tmp_path / "owner_attestation_20261221.txt",
        [
            "OPTIONSBETA_OWNER_ATTESTATION",
            "owner_statement: synthetic test attestation; no Webull access",
            "policy_amendment: 7818703537",
            "mode: no_market_data_retention",
            "scope: aapl_rule_v1_0_14_dte",
            "authorization_basis: owner_confirmed_webull_licensing_processing_retention",
            "expires_utc: 2026-12-21T20:50:00Z",
        ],
    )
    inputs = _write(
        tmp_path / "verified_inputs_20261221.txt",
        [
            "# Controlled fixture for diagnostic wiring. Not a provenance claim.",
            "fee_version: webull-paper-fee-v1",
            "fee_per_contract_open: 0.55",
            "fee_per_contract_close: 0.55",
            "rate_assumption_version: verified-rate-v1",
            "risk_free_rate: 0.05",
            "dividend_assumption_version: verified-dividend-v1",
            "dividend_schedule_kind: continuous_yield",
            "dividend_yield: 0",
        ],
    )
    shortlist = _write(tmp_path / "shortlist_20261221.txt", ["contract-a", "contract-b"])
    monkeypatch.setenv("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", str(auth))
    monkeypatch.setenv("OPTIONSBETA_ACTIVATION_REVIEW_PATH", str(review))
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(attestation))
    monkeypatch.setenv("OPTIONSBETA_VERIFIED_INPUTS_PATH", str(inputs))
    monkeypatch.setenv("OPTIONSBETA_SHORTLIST_PATH", str(shortlist))
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(tmp_path / "preflight_report_20261221.txt"))
    operator_module._write_screened_marker(shortlist.with_suffix(".txt.screened"), ("contract-a", "contract-b"))
    return shortlist


class RecordingSource:
    instances: list["RecordingSource"] = []

    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs
        self.connected = False
        self.disconnected = False
        self.authenticated = False
        self.shortlist = tuple(kwargs.get("shortlist") or ())
        RecordingSource.instances.append(self)

    def connect(self, *, mode: str) -> None:
        self.connected = True
        self.mode = mode

    def require_authorized_session(self) -> None:
        return None

    def disconnect(self) -> None:
        self.disconnected = True


def _isolate_runtime(monkeypatch: pytest.MonkeyPatch) -> None:
    RecordingSource.instances.clear()
    monkeypatch.setattr(operator_module, "WebullReadOnlySource", RecordingSource)
    monkeypatch.setattr(operator_module, "_warm_models_or_fail", lambda forecasting, write_failure=True: (object(), object()))
    monkeypatch.setattr(
        "optionsbeta.activation.risk_diagnostic.run_risk_diagnostic",
        lambda **kwargs: SimpleNamespace(passed=True),
    )
    monkeypatch.setattr(
        "optionsbeta.operator.diagnostic.run_capacity_diagnostic",
        lambda source, **kwargs: {"status": "diagnostic_complete", "go": False, "measurements": []},
    )


def _run_diagnose() -> int:
    try:
        operator_module.cmd_diagnose(argparse.Namespace(authorize_read_only=True, rounds=1))
    except SystemExit as exc:
        return int(exc.code or 0)
    return 0


def test_cmd_diagnose_passes_ledger_screening_budget_and_verified_fees(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _isolate_runtime(monkeypatch)
    expected_cash = operator_module._screening_cash_from_ledger()
    expected_fees = load_verified_inputs(tmp_path / "verified_inputs_20261221.txt").fees

    assert _run_diagnose() == 0
    assert len(RecordingSource.instances) == 1
    source = RecordingSource.instances[0]
    assert source.kwargs["screening_cash"] == expected_cash
    assert source.kwargs["screening_cash"] is not None
    assert source.kwargs["screening_fees"] == expected_fees
    assert source.connected is True
    assert source.mode == "read_only_preflight"
    assert source.disconnected is True
    payload = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert payload["screening_budget"] == str(expected_cash)
    assert payload["go"] is False


def test_unknown_screening_budget_refuses_before_source_construction(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _isolate_runtime(monkeypatch)
    monkeypatch.setattr(operator_module, "_screening_cash_from_ledger", lambda: None)

    assert _run_diagnose() == 2
    assert RecordingSource.instances == []
    output = capsys.readouterr().out
    assert "screening budget is unknown or unavailable" in output
    assert '"connected": false' in output


@pytest.mark.parametrize("marker_state", ["missing", "friday", "other_session", "plain"])
def test_stale_or_missing_screened_marker_refuses_before_connection(
    tmp_path, monkeypatch, capsys, marker_state
) -> None:
    shortlist = _prepare(tmp_path, monkeypatch)
    _isolate_runtime(monkeypatch)
    marker = shortlist.with_suffix(".txt.screened")
    if marker_state == "missing":
        marker.unlink()
    elif marker_state == "plain":
        marker.write_text("screened\n", encoding="utf-8")
    else:
        payload = json.loads(marker.read_text(encoding="utf-8"))
        if marker_state == "friday":
            payload["session_date"] = "2026-12-18"
        else:
            payload["session_id"] = "another-session"
        marker.write_text(json.dumps(payload), encoding="utf-8")

    assert _run_diagnose() == 2
    assert RecordingSource.instances == []
    assert "screened membership marker" in capsys.readouterr().out


def test_authorization_after_monday_cap_refuses_before_connection(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch, expiry="2026-12-21T21:30:00Z")
    _isolate_runtime(monkeypatch)

    assert _run_diagnose() == 2
    assert RecordingSource.instances == []
    assert "no later than 2026-12-21T20:50:00Z" in capsys.readouterr().out


def test_insufficient_warmup_time_refuses_before_connection(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _isolate_runtime(monkeypatch)
    late = datetime(2026, 12, 21, 20, 25, tzinfo=timezone.utc)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: int(late.timestamp() * 1_000_000_000))

    assert _run_diagnose() == 2
    assert RecordingSource.instances == []
    assert "insufficient regular-session time" in capsys.readouterr().out


def test_source_failure_still_disconnects(tmp_path, monkeypatch) -> None:
    _prepare(tmp_path, monkeypatch)
    _isolate_runtime(monkeypatch)

    def fail_connect(self, *, mode: str) -> None:
        raise RuntimeError("controlled connection failure")

    monkeypatch.setattr(RecordingSource, "connect", fail_connect)
    assert _run_diagnose() == 2
    assert RecordingSource.instances[0].disconnected is True


def _dynamic_runtime(*, cash, fees):
    now = instant(date(2026, 12, 21), 10, 0)
    contract = _contract("affordable", "100")
    runtime = _ScreenRuntime((contract,), {"affordable": _observation("0.20", "0.22", now=now)})
    runtime.dynamic_membership = True
    runtime.screening_cash = cash
    runtime.screening_fees = fees
    runtime.screening_abstention = None
    selected = MarketRuntime._screened_or_nearest(
        runtime,
        {"AAPL": Decimal("100")},
        {"AAPL": now - 50_000_000},
        now=now,
        mono=0,
    )
    return runtime, tuple(item.instrument_id for item in selected)


def test_real_dynamic_screen_uses_verified_fees_and_ledger_budget(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    inputs = _write(
        tmp_path / "verified_inputs_20261221.txt",
        [
            "# Controlled fixture for screening. Not a provenance claim.",
            "fee_version: webull-paper-fee-v1",
            "fee_per_contract_open: 0.55",
            "fee_per_contract_close: 0.55",
            "rate_assumption_version: verified-rate-v1",
            "risk_free_rate: 0.05",
            "dividend_assumption_version: verified-dividend-v1",
            "dividend_schedule_kind: continuous_yield",
            "dividend_yield: 0",
        ],
    )
    fees = load_verified_inputs(inputs).fees
    assert isinstance(fees, VerifiedFeeSchedule)
    cash = operator_module._screening_cash_from_ledger()
    assert cash == Decimal("50.00")

    runtime, selected = _dynamic_runtime(cash=cash, fees=fees)
    assert selected == ("affordable",)
    assert runtime.screening_abstention is None

    missing, selected_missing = _dynamic_runtime(cash=None, fees=fees)
    assert selected_missing == ()
    assert missing.screening_abstention == "verified fees or remaining cash unavailable; screening abstains"