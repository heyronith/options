"""Continuous operator lifecycle: source rebind, warm-model injection, warmup progress, dashboard surfaces.

All sources here are offline stubs or injected test doubles. No Webull access.
"""

from __future__ import annotations

import json
import threading
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from phase7_support import FEES
from test_phase8_real_runtime import _owner as _real_owner

from optionsbeta.activation.scope import DATED_SCOPE_ID
from optionsbeta.activation.warmup import WarmupState, warmup_diagnostics
from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.execution import owner as owner_module
from optionsbeta.execution.fixture_pipeline import default_fixture_frame
from optionsbeta.execution.owner import FixtureRuntimeOwner
from optionsbeta.execution.real_owner import RealRuntimeOwner
from optionsbeta.execution.real_pipeline import SampleCycle
from optionsbeta.execution.real_source import SourceRejected, WebullReadOnlySource
from optionsbeta.market_data.sessions import MINUTE, instant
from optionsbeta.operator import __main__ as operator_module

SHORTLIST = ("C1", "C2", "C3", "C4")
D18 = date(2026, 12, 18)
FAR_FUTURE = "2099-01-01T00:00:00Z"


def _auth_file(path: Path, *, session_id: str, mode: str, expires: str = FAR_FUTURE) -> Path:
    path.write_text(
        "\n".join(
            [
                "OPTIONSBETA_SESSION_AUTHORIZATION",
                f"session_id: {session_id}",
                f"mode: {mode}",
                f"scope: {DATED_SCOPE_ID}",
                f"expires_utc: {expires}",
                "owner_statement: synthetic test authorization; no Webull access",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


class _AliveThread:
    def __init__(self) -> None:
        self.release = threading.Event()
        self.thread = threading.Thread(target=self.release.wait, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.release.set()
        self.thread.join(timeout=2)


def _connected_source(auth_path: Path, *, mode: str, session_id: str) -> tuple[WebullReadOnlySource, _AliveThread]:
    runtime = object()
    source = WebullReadOnlySource(authorization_path=str(auth_path), shortlist=SHORTLIST, runtime=runtime)  # type: ignore[arg-type]
    alive = _AliveThread()
    source._thread = alive.thread  # type: ignore[assignment]
    source._connected = True
    source.connect_mode = mode
    source._authorized_mode = mode
    source._authorized_session_id = session_id
    return source, alive


# 1. Source rebind without disconnect


def test_rebind_authorization_preserves_series_runtime_and_thread(tmp_path: Path) -> None:
    # RO→paper must keep the same session_id on distinct auth paths (review 7876059189 E).
    pre = _auth_file(tmp_path / "pre.txt", session_id="shared-1", mode="read_only_preflight")
    paper = _auth_file(tmp_path / "paper.txt", session_id="shared-1", mode="paper_session")
    mismatched = _auth_file(tmp_path / "mismatch.txt", session_id="other-1", mode="paper_session")
    source, alive = _connected_source(pre, mode="read_only_preflight", session_id="shared-1")
    try:
        iv = {"C1": [(1, 1, 1, Decimal("0.30"))]}
        premium = {"C1": [(1, 1, 1, Decimal("1.25"))]}
        source._iv, source._premium = iv, premium
        view, coverage = object(), object()
        source.last_view, source.bootstrap_coverage = view, coverage  # type: ignore[assignment]
        runtime, thread = source._runtime, source._thread
        with pytest.raises(SourceRejected, match="same session_id"):
            source.rebind_authorization(mode="paper_session", authorization_path=str(mismatched))
        auth = source.rebind_authorization(mode="paper_session", authorization_path=str(paper))
        assert auth.session_id == "shared-1"
        assert source._iv is iv and source._iv == {"C1": [(1, 1, 1, Decimal("0.30"))]}
        assert source._premium is premium
        assert source._runtime is runtime and source._thread is thread and thread.is_alive()
        assert source.last_view is view and source.bootstrap_coverage is coverage
        assert source.connected()
        assert (source.connect_mode, source._authorized_mode) == ("paper_session", "paper_session")
        assert source._authorized_session_id == "shared-1"
        source.require_authorized_session()
        health = source.health_status()
        assert health["session_authorization_bound"] is True
        assert "shared-1" not in json.dumps(health), "no session identifiers on the health surface"
        with pytest.raises(SourceRejected, match="downgrade"):
            source.rebind_authorization(mode="read_only_preflight", authorization_path=str(pre))
        assert source._authorized_mode == "paper_session"
    finally:
        alive.close()


def test_rebind_authorization_rejects_bad_mode_and_session_mismatch(tmp_path: Path) -> None:
    pre = _auth_file(tmp_path / "pre.txt", session_id="pre-1", mode="read_only_preflight")
    other = _auth_file(tmp_path / "other.txt", session_id="pre-2", mode="read_only_preflight")
    expired = _auth_file(tmp_path / "expired.txt", session_id="paper-x", mode="paper_session", expires="2000-01-01T00:00:00Z")
    source, alive = _connected_source(pre, mode="read_only_preflight", session_id="pre-1")
    try:
        iv = {"C1": [(1, 1, 1, Decimal("0.30"))]}
        source._iv = iv
        with pytest.raises(SourceRejected, match="admits"):
            source.rebind_authorization(mode="read_only_discovery", authorization_path=str(pre))
        with pytest.raises(SourceRejected, match="mode does not match"):
            source.rebind_authorization(mode="paper_session", authorization_path=str(pre))
        with pytest.raises(SourceRejected, match="same-mode"):
            source.rebind_authorization(mode="read_only_preflight", authorization_path=str(other))
        with pytest.raises(SourceRejected, match="expired"):
            source.rebind_authorization(mode="paper_session", authorization_path=str(expired))
        with pytest.raises(SourceRejected, match="missing"):
            source.rebind_authorization(mode="paper_session", authorization_path=str(tmp_path / "absent.txt"))
        assert source._authorized_mode == "read_only_preflight" and source._authorized_session_id == "pre-1"
        assert source.authorization_path == str(pre)
        assert source._iv is iv
        source._connected = False
        with pytest.raises(SourceRejected, match="connected"):
            source.rebind_authorization(mode="paper_session", authorization_path=str(pre))
    finally:
        alive.close()


# 2. Warm models injected into the owner


def test_owner_uses_injected_models_without_reload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    loads: list[object] = []
    seen: list[tuple[object, object]] = []
    original = owner_module.make_workers

    def _no_load(*args, **kwargs):
        loads.append((args, kwargs))
        return None, None

    def _record(**kwargs):
        seen.append((kwargs["kronos"], kwargs["chronos"]))
        return original(**{**kwargs, "kronos": None, "chronos": None})

    monkeypatch.setattr(owner_module, "load_fixture_models", _no_load)
    monkeypatch.setattr(owner_module, "make_workers", _record)
    kronos, chronos = object(), object()
    frame = default_fixture_frame()
    owner = FixtureRuntimeOwner(
        tmp_path / "ops.sqlite",
        fees=FEES,
        config=load_config("config/system.yaml"),
        clock=ReplayClock(frame.request.cutoff_ns),
        kronos=kronos,
        chronos=chronos,
    )
    try:
        owner.start()
        assert seen == [(kronos, chronos)]
        assert loads == [], "injected engines must not trigger a model reload"
        assert owner._load_models is True
    finally:
        owner.close()
    with pytest.raises(ValueError, match="both"):
        FixtureRuntimeOwner(tmp_path / "x.sqlite", fees=FEES, config=load_config("config/system.yaml"), kronos=kronos)


def test_real_owner_passes_injected_models(tmp_path: Path) -> None:
    kronos, chronos = object(), object()
    owner = RealRuntimeOwner(
        tmp_path / "real.sqlite",
        fees=FEES,
        config=load_config("config/system.yaml"),
        kronos=kronos,
        chronos=chronos,
    )
    assert owner._injected_kronos is kronos and owner._injected_chronos is chronos
    assert owner._load_models is True


# 3. Operator warmup progress and SESSION_INSUFFICIENT


class _WarmupSource:
    def __init__(self, statuses: list[object]) -> None:
        self._runtime = object()
        self.shortlist: tuple[str, ...] = ()
        self.statuses = statuses
        self.samples = 0
        self.auth_checks = 0

    def require_authorized_session(self) -> None:
        self.auth_checks += 1

    def sample(self, *, now_ns: int, now_mono_ns: int):
        self.samples += 1
        return None

    def warmup_status(self, *, now_ns: int, min_option_points: int = 32):
        return self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]

    def field_presence_report(self) -> dict[str, object]:
        return {"samples": self.samples, "note": "counts only"}


def _lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, object]]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]


def test_session_warmup_progress_states_then_session_insufficient_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    report = tmp_path / "preflight_report.txt"
    report.write_text("stale success\n", encoding="utf-8")
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    starting = warmup_diagnostics(now_ns=instant(D18, 8, 0), underlying_bars=0, option_points={}, shortlist=SHORTLIST)
    warming = warmup_diagnostics(
        now_ns=instant(D18, 8, 0), underlying_bars=256, option_points={}, shortlist=SHORTLIST, underlying_source="historical_bootstrap"
    )
    late = warmup_diagnostics(now_ns=instant(D18, 15, 45), underlying_bars=256, option_points={}, shortlist=SHORTLIST)
    assert (starting.state, warming.state, late.state) == (
        WarmupState.STARTING,
        WarmupState.WARMING_UP,
        WarmupState.SESSION_INSUFFICIENT,
    )
    source = _WarmupSource([starting, warming, late])
    config = load_config("config/system.yaml")
    with pytest.raises(SystemExit) as exc:
        operator_module._preflight_on_source(
            source,
            auth=SimpleNamespace(expires_utc=datetime(2099, 1, 1, tzinfo=timezone.utc), session_id="s"),
            inputs=SimpleNamespace(),
            shortlist=SHORTLIST,
            config=config,
            forecasting=config.forecasting,
            kronos=object(),
            chronos=object(),
            on_warmup=operator_module._warmup_progress(),
        )
    assert exc.value.code == 2
    lines = _lines(capsys)
    states = [line["warmup_state"] for line in lines if line["status"] == "warming"]
    assert states == ["STARTING", "WARMING_UP", "SESSION_INSUFFICIENT"]
    for line in lines:
        assert line["live_routing"] is False
        assert "option_points" not in line, "status lines carry aggregates only"
    assert lines[-1]["status"] == "NO-GO" and str(lines[-1]["reason"]).startswith("SESSION_INSUFFICIENT")
    failed = json.loads(report.with_suffix(".failed.json").read_text(encoding="utf-8"))
    assert failed["detail"]["warmup"]["state"] == "SESSION_INSUFFICIENT"
    assert not report.exists(), "a failed attempt never leaves a success report"
    assert source.samples == 3 and source.auth_checks == 3
    ready = warmup_diagnostics(
        now_ns=instant(D18, 9, 30) + 32 * MINUTE + 1,
        underlying_bars=256,
        option_points={item: 32 for item in SHORTLIST},
        shortlist=SHORTLIST,
    )
    assert operator_module._warmup_aggregates(ready)["warmup_state"] == "READY"


def test_await_paper_keeps_sampling_until_paper_auth_then_fails_closed_on_expiry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    paper_path = tmp_path / "paper.txt"
    config = load_config("config/system.yaml")
    warming = warmup_diagnostics(now_ns=instant(D18, 8, 0), underlying_bars=0, option_points={}, shortlist=SHORTLIST)

    class _Appearing(_WarmupSource):
        def sample(self, *, now_ns: int, now_mono_ns: int):
            self.samples += 1
            if self.samples == 3:
                _auth_file(paper_path, session_id="paper-1", mode="paper_session")
            return None

    source = _Appearing([warming])
    paper = operator_module._await_paper_authorization(
        source, paper_path=str(paper_path), forecasting=config.forecasting, poll_s=0.0
    )
    assert paper.session_id == "paper-1" and paper.mode == "paper_session"
    assert source.samples == 3, "series keep accruing while awaiting paper authorization"
    lines = _lines(capsys)
    assert lines[0]["status"] == "preflighted_awaiting_paper" and lines[0]["orders_enabled"] is False

    class _Expired(_WarmupSource):
        def require_authorized_session(self) -> None:
            raise SourceRejected("session authorization is expired")

    with pytest.raises(SourceRejected, match="expired"):
        operator_module._await_paper_authorization(
            _Expired([warming]), paper_path=str(tmp_path / "absent.txt"), forecasting=config.forecasting, poll_s=0.0
        )


def test_session_command_is_registered_and_refuses_without_authorization(capsys: pytest.CaptureFixture[str]) -> None:
    args = operator_module.build_parser().parse_args(
        ["session", "--authorize-read-only", "--paper-authorization", "/tmp/p.txt", "--poll-seconds", "2"]
    )
    assert (args.command, args.authorize_read_only, args.paper_authorization, args.poll_seconds) == (
        "session",
        True,
        "/tmp/p.txt",
        2.0,
    )
    with pytest.raises(SystemExit) as exc:
        operator_module.main(["session"])
    assert exc.value.code == 2
    body = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert body["status"] == "NO-GO" and body["live_routing"] is False


# 4. Dashboard snapshot surfaces


class _StatusSource:
    def __init__(self) -> None:
        self.held_instrument_id: str | None = None
        self.diagnostics = warmup_diagnostics(
            now_ns=instant(D18, 8, 0),
            underlying_bars=256,
            option_points={},
            shortlist=SHORTLIST,
            underlying_source="historical_bootstrap",
        )

    def sample_cycle(self, *, now_ns: int, now_mono_ns: int) -> SampleCycle:
        return SampleCycle(frame=None)

    def warmup_status(self, *, now_ns: int, min_option_points: int = 32):
        return self.diagnostics

    def field_presence_report(self) -> dict[str, object]:
        return {"samples": 7, "note": "counts only"}

    def health_status(self) -> dict[str, object]:
        return {"connected": True, "connect_mode": "paper_session", "session_authorization_bound": True, "runtime_error": None}

    def connected(self) -> bool:
        return True

    def disconnect(self) -> None:
        return None


def _wait_for(predicate, timeout_s: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def test_dashboard_snapshot_surfaces_source_warmup_health_and_resources(tmp_path: Path) -> None:
    owner = _real_owner(tmp_path, source=_StatusSource())
    try:
        assert _wait_for(lambda: (owner.copy_snapshot() or {}).get("warmup") is not None)
        snapshot = owner.copy_snapshot()
        assert snapshot is not None
        assert snapshot["warmup"]["state"] == "WARMING_UP"
        assert snapshot["warmup"]["underlying_source"] == "historical_bootstrap"
        assert snapshot["warmup_computed_utc_ns"] is not None
        assert snapshot["field_presence"] == {"samples": 7, "note": "counts only"}
        health = snapshot["source_health"]
        assert health["connected"] is True and health["connect_mode"] == "paper_session"
        assert health["source_disconnected"] is False
        resources = snapshot["resources"]
        for key in ("arrivals_deduped", "frames_coalesced", "book_update_gaps", "inference_inflight"):
            assert key in resources
        assert Decimal(snapshot["session"]["max_risk_per_trade_pct"]) == Decimal("50")
        assert Decimal(snapshot["session"]["max_daily_loss_pct"]) == Decimal("50")
        assert "last_decision" in snapshot and "latency" in snapshot
    finally:
        owner.close()


def test_fixture_snapshot_reports_null_source_surfaces(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    owner = FixtureRuntimeOwner(
        tmp_path / "ops.sqlite",
        fees=FEES,
        config=load_config("config/system.yaml"),
        clock=ReplayClock(frame.request.cutoff_ns),
        load_models=False,
    )
    owner.start()
    try:
        snapshot = owner.copy_snapshot()
        assert snapshot is not None
        assert snapshot["warmup"] is None and snapshot["source_health"] is None and snapshot["field_presence"] is None
    finally:
        owner.close()
