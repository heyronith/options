"""Bounded same-process preflight retry. Review 8199168934.

Labeled synthetic sources only. Warmup state is retained; no authentication.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.execution.real_source import gated_real_frame
from optionsbeta.operator import __main__ as operator_module


class _ReadySource:
    def __init__(self, frame) -> None:
        self._runtime = SimpleNamespace()
        self.shortlist = (frame.contract.instrument_id,)
        self.last_view = None
        self._frame = frame
        self.disconnected = False
        self.samples = 0

    def require_authorized_session(self) -> None:
        return None

    def sample(self, *, now_ns: int, now_mono_ns: int):
        del now_ns, now_mono_ns
        self.samples += 1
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

    def disconnect(self) -> None:
        self.disconnected = True

    def field_presence_report(self) -> dict[str, object]:
        return {"samples": self.samples, "note": "counts only"}


def _inputs(tmp_path: Path):
    from optionsbeta.strategy.costs import VerifiedFeeSchedule

    return SimpleNamespace(
        pricing=SimpleNamespace(),
        fees=VerifiedFeeSchedule(
            version="owner-approved-conservative-simulated-cost-20261221-v1",
            per_contract_open="0.55",
            per_contract_close="0.55",
            synthetic=False,
        ),
        source_path=str(tmp_path / "inputs.txt"),
    )


def test_recoverable_batch_failure_retries_without_disconnect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from optionsbeta.activation.full_preflight import FullPreflightResult
    from optionsbeta.config import load_config
    from optionsbeta.market_data.sessions import instant
    from datetime import date

    report = tmp_path / "preflight_report.txt"
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(tmp_path / "attestation.txt"))
    (tmp_path / "attestation.txt").write_text("synthetic attestation\n", encoding="utf-8")
    (tmp_path / "inputs.txt").write_text("synthetic inputs\n", encoding="utf-8")
    monkeypatch.setattr("optionsbeta.activation.review.git_tree_clean", lambda: True)
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: instant(date(2026, 12, 29), 11, 0))
    monkeypatch.setattr(
        "optionsbeta.activation.risk_diagnostic.run_risk_diagnostic",
        lambda **_: SimpleNamespace(passed=True, exercised=True, dump=lambda: {"passed": True}),
    )
    outcomes = [False, True, True, True, True, True]
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        success = outcomes[calls["n"]]
        calls["n"] += 1
        return FullPreflightResult(
            load_ok=True,
            health_ok=True,
            pipeline_ok=success,
            routing_disabled=True,
            context_bars=256,
            shortlist_count=1,
            completed_contracts=1 if success else 0,
            decision_kind="NO_TRADE" if success else "ABSTAIN",
            contract_id=None,
            reasons=() if success else ("fresh post-compute quote capture is unavailable",),
            digests={
                "shortlist_digest": "s",
                "ready_set_digest": "r",
                "epoch_digest": "e",
                "arrival_digest": f"a{calls['n']}",
                "inputs_digest": "i",
                "attestation_digest": "t",
                "config_digest": "c",
                "frame_digest": "f",
                "decision_digest": "d",
            },
            authorization_basis=None,
            policy_amendment="monitoring_retention_v1_20261228",
            measurements={
                "wall_latency_ns": 1,
                "postcompute_refresh_reasons": [] if success else ["fresh post-compute quote capture is unavailable"],
            },
            abstention_class="legitimate_no_trade" if success else "missing_evidence",
        )

    monkeypatch.setattr("optionsbeta.activation.full_preflight.run_full_load_preflight", _batch)
    frame = gated_real_frame()
    config = load_config("config/system.yaml")
    source = _ReadySource(frame)
    payload = operator_module._preflight_on_source(
        source,
        auth=SimpleNamespace(expires_utc=datetime(2099, 1, 1, tzinfo=timezone.utc), session_id="retry"),
        inputs=_inputs(tmp_path),
        shortlist=(frame.contract.instrument_id,),
        config=config,
        forecasting=config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frame.request.candles)}),
        kronos=object(),
        chronos=object(),
    )
    assert payload["success"] is True
    assert calls["n"] == 6
    assert source.disconnected is False
    assert source.samples >= 6


def test_retry_exhaustion_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.activation.full_preflight import FullPreflightResult
    from optionsbeta.config import load_config
    from optionsbeta.market_data.sessions import instant
    from datetime import date

    report = tmp_path / "preflight_report.txt"
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    monkeypatch.setattr(operator_module, "PREFLIGHT_RETRY_MAX_ATTEMPTS", 2)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: instant(date(2026, 12, 29), 11, 0))
    monkeypatch.setattr(
        "optionsbeta.activation.risk_diagnostic.run_risk_diagnostic",
        lambda **_: SimpleNamespace(passed=True, exercised=True, dump=lambda: {"passed": True}),
    )

    def _batch(frame, **kwargs):
        del frame, kwargs
        return FullPreflightResult(
            load_ok=True,
            health_ok=True,
            pipeline_ok=False,
            routing_disabled=True,
            context_bars=256,
            shortlist_count=1,
            completed_contracts=0,
            decision_kind="ABSTAIN",
            contract_id=None,
            reasons=("fresh post-compute quote capture is unavailable",),
            digests={
                "shortlist_digest": "s",
                "ready_set_digest": "r",
                "epoch_digest": "e",
                "arrival_digest": "a",
                "inputs_digest": "i",
                "attestation_digest": "t",
                "config_digest": "c",
            },
            authorization_basis=None,
            policy_amendment="monitoring_retention_v1_20261228",
            measurements={
                "wall_latency_ns": 1,
                "postcompute_refresh_reasons": ["fresh post-compute quote capture is unavailable"],
            },
            abstention_class="missing_evidence",
        )

    monkeypatch.setattr("optionsbeta.activation.full_preflight.run_full_load_preflight", _batch)
    frame = gated_real_frame()
    config = load_config("config/system.yaml")
    source = _ReadySource(frame)
    with pytest.raises(SystemExit):
        operator_module._preflight_on_source(
            source,
            auth=SimpleNamespace(expires_utc=datetime(2099, 1, 1, tzinfo=timezone.utc), session_id="retry-ex"),
            inputs=_inputs(tmp_path),
            shortlist=(frame.contract.instrument_id,),
            config=config,
            forecasting=config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frame.request.candles)}),
            kronos=object(),
            chronos=object(),
        )
    failed = (tmp_path / "preflight_report.failed.json").read_text(encoding="utf-8")
    assert "preflight_retry_v3_20261231" in failed
    assert source.disconnected is False


def test_terminal_authentication_fault_fails_closed_without_retry_burn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from optionsbeta.activation.full_preflight import FullPreflightResult
    from optionsbeta.config import load_config
    from optionsbeta.market_data.sessions import instant
    from datetime import date

    report = tmp_path / "preflight_report.txt"
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: instant(date(2026, 12, 29), 11, 0))
    monkeypatch.setattr(
        "optionsbeta.activation.risk_diagnostic.run_risk_diagnostic",
        lambda **_: SimpleNamespace(passed=True, exercised=True, dump=lambda: {"passed": True}),
    )
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        calls["n"] += 1
        return FullPreflightResult(
            load_ok=True,
            health_ok=True,
            pipeline_ok=False,
            routing_disabled=True,
            context_bars=256,
            shortlist_count=1,
            completed_contracts=0,
            decision_kind="ABSTAIN",
            contract_id=None,
            reasons=("webull authentication failed",),
            digests={
                "shortlist_digest": "s",
                "ready_set_digest": "r",
                "epoch_digest": "e",
                "arrival_digest": "a",
                "inputs_digest": "i",
                "attestation_digest": "t",
                "config_digest": "c",
                "frame_digest": "f",
                "decision_digest": "d",
            },
            authorization_basis=None,
            policy_amendment="monitoring_retention_v1_20261228",
            measurements={"wall_latency_ns": 1, "postcompute_refresh_reasons": ["authentication"]},
            abstention_class="missing_evidence",
        )

    monkeypatch.setattr("optionsbeta.activation.full_preflight.run_full_load_preflight", _batch)
    frame = gated_real_frame()
    config = load_config("config/system.yaml")
    source = _ReadySource(frame)
    with pytest.raises(SystemExit):
        operator_module._preflight_on_source(
            source,
            auth=SimpleNamespace(expires_utc=datetime(2099, 1, 1, tzinfo=timezone.utc), session_id="retry-auth"),
            inputs=_inputs(tmp_path),
            shortlist=(frame.contract.instrument_id,),
            config=config,
            forecasting=config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frame.request.candles)}),
            kronos=object(),
            chronos=object(),
        )
    assert calls["n"] == 1
    assert source.disconnected is False
