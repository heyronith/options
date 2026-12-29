"""Bounded risk-diagnostic calendar correction for review 8195312394.

Offline only. Synthetic/gated test-double books. No Webull authentication,
no paper or live orders, no market-data persistence.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.activation.risk_diagnostic import (
    FIXTURE_EXPIRY_UNSUPPORTED,
    SETTLEMENT_DATE_UNSUPPORTED,
    run_risk_diagnostic,
    select_diagnostic_expiry,
)
from optionsbeta.market_data.sessions import instant, regular_session
from optionsbeta.operator import __main__ as operator_module
from optionsbeta.strategy.costs import VerifiedFeeSchedule

APPROVED_COST = "owner-approved-conservative-simulated-cost-20261221-v1"


def _approved_fees() -> VerifiedFeeSchedule:
    return VerifiedFeeSchedule(
        version=APPROVED_COST,
        per_contract_open="0.55",
        per_contract_close="0.55",
        synthetic=False,
    )


def _assert_positive_and_negative(now_ns: int) -> None:
    result = run_risk_diagnostic(fees=_approved_fees(), now_ns=now_ns)
    assert result.exercised and result.positive_approved
    assert result.negatives_rejected == {
        "stale_health_rejected": True,
        "identity_mismatch_rejected": True,
        "trade_cap_rejected": True,
        "second_position_rejected": True,
    }
    assert result.passed and result.live_routing is False


def test_dec29_selects_supported_remaining_expiry_and_runs_diagnostic() -> None:
    now_ns = instant(date(2026, 12, 29), 11, 0)
    assert regular_session(date(2027, 1, 1)) is None
    assert select_diagnostic_expiry(session_day=date(2026, 12, 29), now_ns=now_ns) == date(2026, 12, 31)
    _assert_positive_and_negative(now_ns)


def test_dec30_selects_supported_remaining_expiry_and_runs_diagnostic() -> None:
    now_ns = instant(date(2026, 12, 30), 11, 0)
    assert select_diagnostic_expiry(session_day=date(2026, 12, 30), now_ns=now_ns) == date(2026, 12, 31)
    _assert_positive_and_negative(now_ns)


def test_dec31_fails_closed_without_supported_settlement_date() -> None:
    now_ns = instant(date(2026, 12, 31), 11, 0)
    result = run_risk_diagnostic(fees=_approved_fees(), now_ns=now_ns)
    assert result.exercised is False
    assert result.passed is False
    assert result.reasons == (SETTLEMENT_DATE_UNSUPPORTED,)
    assert result.live_routing is False


def test_unsupported_year_boundary_does_not_overflow() -> None:
    assert regular_session(date(2027, 1, 4)) is None
    assert select_diagnostic_expiry(session_day=date(2027, 1, 4), now_ns=instant(date(2026, 12, 31), 11, 0)) is None
    outside = run_risk_diagnostic(fees=_approved_fees(), now_ns=instant(date(2027, 1, 4), 11, 0))
    assert outside.exercised is False and outside.passed is False
    # The previous unbounded walk raised OverflowError("date value out of range").
    select_diagnostic_expiry(session_day=date(2026, 12, 29), now_ns=instant(date(2026, 12, 29), 15, 0))


def test_dec17_keeps_existing_unexpired_gated_fixture() -> None:
    _assert_positive_and_negative(instant(date(2026, 12, 17), 11, 0))


def test_missing_in_scope_expiry_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "optionsbeta.activation.risk_diagnostic.select_diagnostic_expiry",
        lambda **_: None,
    )
    result = run_risk_diagnostic(fees=_approved_fees(), now_ns=instant(date(2026, 12, 29), 11, 0))
    assert result.exercised is False
    assert result.reasons == (FIXTURE_EXPIRY_UNSUPPORTED,)


class _ReadySource:
    """Synthetic READY source for the operator warmup-to-risk-to-first-batch path."""

    def __init__(self, frame) -> None:
        self._runtime = SimpleNamespace()
        self.shortlist = (frame.contract.instrument_id,)
        self.last_view = None
        self._frame = frame

    def require_authorized_session(self) -> None:
        return None

    def sample(self, *, now_ns: int, now_mono_ns: int):
        del now_ns, now_mono_ns
        self.last_view = object()
        return self._frame

    def warmup_status(self, *, now_ns: int, min_option_points: int = 32, view: object | None = None):
        from optionsbeta.activation.warmup import warmup_diagnostics

        del view
        return warmup_diagnostics(
            now_ns=now_ns,
            underlying_bars=256,
            option_points={self._frame.contract.instrument_id: max(min_option_points, 32)},
            shortlist=self.shortlist,
        )

    def field_presence_report(self) -> dict[str, object]:
        return {"samples": 1, "note": "counts only"}


def test_operator_warmup_risk_first_preflight_transition_on_dec29(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from optionsbeta.activation import full_preflight as full_preflight_module
    from optionsbeta.config import load_config
    from optionsbeta.execution.real_source import gated_real_frame

    report = tmp_path / "preflight_report.txt"
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    clock = {"ns": instant(date(2026, 12, 29), 11, 0)}
    monkeypatch.setattr(operator_module, "_now_ns", lambda: clock["ns"])
    calls: list[str] = []
    real_risk = run_risk_diagnostic

    def _risk(**kwargs):
        calls.append("risk")
        return real_risk(**kwargs)

    monkeypatch.setattr("optionsbeta.activation.risk_diagnostic.run_risk_diagnostic", _risk)

    def _first_batch(frame, **kwargs):
        calls.append("batch")
        raise RuntimeError("stop-after-first-preflight-batch")

    monkeypatch.setattr(full_preflight_module, "run_full_load_preflight", _first_batch)
    # _preflight_on_source imports run_full_load_preflight locally from the module.
    monkeypatch.setattr(
        "optionsbeta.activation.full_preflight.run_full_load_preflight",
        _first_batch,
    )
    frame = gated_real_frame()
    config = load_config("config/system.yaml")
    forecasting = config.forecasting.model_copy(
        update={"enabled": True, "context_bars": len(frame.request.candles)}
    )
    inputs = SimpleNamespace(
        pricing=SimpleNamespace(),
        fees=_approved_fees(),
        source_path=str(tmp_path / "inputs.txt"),
    )
    auth = SimpleNamespace(expires_utc=datetime(2099, 1, 1, tzinfo=timezone.utc), session_id="dec29-transition")
    with pytest.raises(RuntimeError, match="stop-after-first-preflight-batch"):
        operator_module._preflight_on_source(
            _ReadySource(frame),
            auth=auth,
            inputs=inputs,
            shortlist=(frame.contract.instrument_id,),
            config=config,
            forecasting=forecasting,
            kronos=object(),
            chronos=object(),
        )
    assert calls[:2] == ["risk", "batch"]


def test_failed_artifact_records_risk_diagnostic_stage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from optionsbeta.config import load_config
    from optionsbeta.execution.real_source import gated_real_frame

    report = tmp_path / "preflight_report.txt"
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: instant(date(2026, 12, 29), 11, 0))

    def _boom(**_kwargs):
        raise OverflowError("date value out of range")

    monkeypatch.setattr("optionsbeta.activation.risk_diagnostic.run_risk_diagnostic", _boom)
    frame = gated_real_frame()
    config = load_config("config/system.yaml")
    forecasting = config.forecasting.model_copy(
        update={"enabled": True, "context_bars": len(frame.request.candles)}
    )
    inputs = SimpleNamespace(pricing=SimpleNamespace(), fees=_approved_fees(), source_path="inputs.txt")
    auth = SimpleNamespace(expires_utc=datetime(2099, 1, 1, tzinfo=timezone.utc), session_id="dec29-fail")
    with pytest.raises(SystemExit):
        operator_module._preflight_on_source(
            _ReadySource(frame),
            auth=auth,
            inputs=inputs,
            shortlist=(frame.contract.instrument_id,),
            config=config,
            forecasting=forecasting,
            kronos=object(),
            chronos=object(),
        )
    failed = json.loads((tmp_path / "preflight_report.failed.json").read_text(encoding="utf-8"))
    assert failed["reason"] == "routing-disabled risk/OMS diagnostic failed"
    assert failed["detail"] == {
        "stage": "risk_diagnostic",
        "exception_type": "OverflowError",
        "location": failed["detail"]["location"],
    }
    assert failed["detail"]["location"].startswith("test_review_8195312394_calendar.py:_boom:")
    assert "locals" not in json.dumps(failed)
