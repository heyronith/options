"""HOLD 8263020648 regressions. Offline gated fixtures only; not genuine Webull evidence."""

from __future__ import annotations

import asyncio
import time
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.execution.postcompute_capture import capture_once, wait_for_fresh_capture
from optionsbeta.execution.real_pipeline import BookUpdate
from optionsbeta.execution.real_source import SourceRejected, gated_book, gated_real_frame, restamp_gated_frame
from optionsbeta.market_data.sdk import Failure, ProviderError
from optionsbeta.market_data.sessions import instant
from optionsbeta.market_data.token_session import authorize_http_session
from optionsbeta.market_data.token_store import MemoryTokenStore, StoredToken, app_key_binding
from optionsbeta.operator import __main__ as operator_module
from optionsbeta.strategy.types import DecisionKind
from test_phase8_real_runtime import _owner
from test_review_8199168934_refresh import _Clock, _TimedSource
from test_review_8199168934_retry import _ReadySource, _inputs


class _CaptureSource:
    def __init__(self, frame, *, mode: str = "ok") -> None:
        self.frame = frame
        self.mode = mode
        self.captures = 0
        self.last_view = None
        self.capture_epoch = ("epoch",)
        self.shortlist = (frame.contract.instrument_id,)
        self.last_timeout_s = None

    def require_authorized_session(self) -> None:
        return None

    def sample(self, *, now_ns: int, now_mono_ns: int):
        del now_ns, now_mono_ns
        return self.frame

    def capture_postcompute_books(
        self,
        *,
        now_ns: int,
        now_mono_ns: int,
        ready: tuple[str, ...],
        min_option_points: int = 32,
        timeout_s: float | None = None,
    ):
        del now_mono_ns, min_option_points
        self.captures += 1
        self.last_timeout_s = timeout_s
        if self.mode == "fail":
            raise SourceRejected("atomic runtime sample timed out", category="timeout")
        books = {}
        members = () if self.mode == "partial" else ready
        for contract_id in members:
            option = gated_book(
                instrument_id=contract_id,
                available_ns=now_ns,
                bid=str(self.frame.option_book.bid),
                ask=str(self.frame.option_book.ask),
            )
            underlying = gated_book(
                instrument_id="AAPL",
                available_ns=now_ns,
                bid=str(self.frame.underlying_book.bid),
                ask=str(self.frame.underlying_book.ask),
            )
            books[contract_id] = BookUpdate(
                contract=self.frame.contract
                if contract_id == self.frame.contract.instrument_id
                else self.frame.contract.model_copy(update={"instrument_id": contract_id, "option_symbol": contract_id}),
                option_book=option,
                underlying_book=underlying,
                source_kind=self.frame.source_kind,
                observed_iv=self.frame.observed_iv,
                observed_iv_known=self.frame.observed_iv is not None,
            )
        return {"books": books, "ready_ids": ready, "capture_epoch": self.capture_epoch}

    def membership_health(self, *, now_ns: int, min_option_points: int = 32, view: object | None = None):
        del now_ns, min_option_points, view
        return SimpleNamespace(ready_ids=self.shortlist)

    def disconnect(self) -> None:
        return None

    def connected(self) -> bool:
        return True


class _WallClock:
    def __init__(self, start_utc_ns: int) -> None:
        self._start_utc_ns = start_utc_ns
        self._start_wall_ns = time.time_ns()
        self._start_mono_ns = time.monotonic_ns()

    def utc_now_ns(self) -> int:
        return self._start_utc_ns + (time.time_ns() - self._start_wall_ns)

    def monotonic_ns(self) -> int:
        return time.monotonic_ns() - self._start_mono_ns


def test_real_owner_failed_capture_vetoes_entry_despite_fresh_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    frame = gated_real_frame()
    clock = _WallClock(frame.request.cutoff_ns)
    source = _CaptureSource(frame, mode="ok")
    owner = _owner(tmp_path, clock=clock, source=source, paper=True)
    recorded: list[dict[str, object]] = []
    original = __import__("optionsbeta.execution.postcompute", fromlist=["score_real_postcompute"]).score_real_postcompute

    def _spy(computed, **kwargs):
        recorded.append({"fresh": dict(kwargs.get("fresh") or {}), "require": kwargs.get("require_captured_observation")})
        return original(computed, **kwargs)

    def _frame(request_id: str, generation: int):
        return restamp_gated_frame(
            frame,
            now_ns=clock.utc_now_ns(),
            now_mono_ns=clock.monotonic_ns(),
            generation=generation,
            request_id=request_id,
        )

    monkeypatch.setattr("optionsbeta.execution.postcompute.score_real_postcompute", _spy)
    try:
        owner.enqueue_frame(_frame("hold-ok", 1))
        assert source.captures >= 1
        cached = owner.call_on_owner(owner._fresh_observations)
        assert frame.contract.instrument_id in cached
        source.mode = "fail"
        failed = owner.enqueue_frame(_frame("hold-fail", 2))
        assert failed.decision.kind is DecisionKind.ABSTAIN
        assert any("post-compute capture failed" in reason for reason in failed.decision.reasons)
        assert recorded[-1]["require"] is True
        assert recorded[-1]["fresh"] == {}
        still_cached = owner.call_on_owner(owner._fresh_observations)
        assert frame.contract.instrument_id in still_cached
        start = owner.submit_command({"command_id": "hold-start", "kind": "trading_start"})
        assert start.status in {"applied", "rejected"}
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
        source.mode = "partial"
        partial = owner.enqueue_frame(_frame("hold-partial", 3))
        assert partial.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
        assert recorded[-1]["fresh"] == {}
        source.mode = "ok"
        owner.enqueue_frame(_frame("hold-good", 4))
        assert recorded[-1]["require"] is True
        assert set(recorded[-1]["fresh"]) == {frame.contract.instrument_id}
        capture = owner._last_postcompute_capture
        assert capture is not None and capture.ok
        assert recorded[-1]["fresh"][frame.contract.instrument_id] is capture.observations[frame.contract.instrument_id]
    finally:
        owner.close()


def test_wait_does_not_capture_after_original_budget_and_rejects_late_success() -> None:
    frame = gated_real_frame()
    expired = _Clock(frame.request.cutoff_ns + 4_700_000_000, mono_ns=4_700_000_000)
    source = _TimedSource(frame, expired, stale_until=0)
    stale = wait_for_fresh_capture(
        source,
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        admission_mono_ns=0,
        admission_utc_ns=frame.request.cutoff_ns,
        clock_utc_ns=expired.utc,
        clock_mono_ns=expired.mono,
        sleep=expired.sleep,
        poll_s=0.5,
    )
    assert stale.ok is False
    assert source.captures == 0
    assert "post-compute refresh exhausted the remaining decision budget" in stale.reasons

    clock = _Clock(frame.request.cutoff_ns, mono_ns=0)

    class _LateSuccess(_TimedSource):
        def capture_postcompute_books(self, *, now_ns: int, now_mono_ns: int, ready: tuple[str, ...], min_option_points: int = 32, timeout_s: float | None = None):
            payload = super().capture_postcompute_books(
                now_ns=now_ns,
                now_mono_ns=now_mono_ns,
                ready=ready,
                min_option_points=min_option_points,
                timeout_s=timeout_s,
            )
            self.clock.utc_ns = frame.request.cutoff_ns + 5_000_000_001
            self.clock.mono_ns = 5_000_000_001
            return payload

    late_source = _LateSuccess(frame, clock)
    late = wait_for_fresh_capture(
        late_source,
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        admission_mono_ns=0,
        admission_utc_ns=frame.request.cutoff_ns,
        clock_utc_ns=clock.utc,
        clock_mono_ns=clock.mono,
        sleep=clock.sleep,
        poll_s=0.5,
    )
    assert late.ok is False
    assert late.frame is None
    assert any("5000 ms" in reason or "budget" in reason for reason in late.reasons)


def test_capture_timeout_is_typed_and_bounded_to_remaining_budget() -> None:
    frame = gated_real_frame()
    timeout = capture_once(
        _TimedSource(frame, _Clock(frame.request.cutoff_ns), fault=SourceRejected("atomic runtime sample timed out", category="timeout")),
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        now_ns=frame.request.cutoff_ns,
        now_mono_ns=0,
        timeout_s=0.05,
    )
    assert timeout.reasons == ("post-compute source capture timed out",)

    clock = _Clock(frame.request.cutoff_ns + 3_000_000_000, mono_ns=3_000_000_000)
    source = _CaptureSource(frame)
    wait_for_fresh_capture(
        source,
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        admission_mono_ns=0,
        admission_utc_ns=frame.request.cutoff_ns,
        clock_utc_ns=clock.utc,
        clock_mono_ns=clock.mono,
        sleep=clock.sleep,
        poll_s=0.5,
    )
    assert source.last_timeout_s is not None
    assert source.last_timeout_s <= 1.6


def _batch_result(*, success: bool, reasons: tuple[str, ...] = (), arrival: str = "a", epoch: str = "e"):
    from optionsbeta.activation.full_preflight import FullPreflightResult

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
        reasons=() if success else reasons,
        digests={
            "shortlist_digest": "s",
            "ready_set_digest": "r",
            "epoch_digest": epoch,
            "arrival_digest": arrival,
            "inputs_digest": "i",
            "attestation_digest": "t",
            "config_digest": "c",
            "frame_digest": "f",
            "decision_digest": "d",
        },
        authorization_basis=None,
        policy_amendment="monitoring_retention_v1_20261228",
        measurements={"wall_latency_ns": 1, "postcompute_refresh_reasons": [] if success else list(reasons)},
        abstention_class="legitimate_no_trade" if success else "missing_evidence",
    )


def _run_preflight(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source, batch_fn, *, expires=None):
    from optionsbeta.config import load_config

    report = tmp_path / "preflight_report.txt"
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: instant(date(2026, 12, 29), 11, 0))
    monkeypatch.setattr(
        "optionsbeta.activation.risk_diagnostic.run_risk_diagnostic",
        lambda **_: SimpleNamespace(passed=True, exercised=True, dump=lambda: {"passed": True}),
    )
    monkeypatch.setattr("optionsbeta.activation.full_preflight.run_full_load_preflight", batch_fn)
    frame = gated_real_frame()
    config = load_config("config/system.yaml")
    return operator_module._preflight_on_source(
        source,
        auth=SimpleNamespace(
            expires_utc=expires or datetime(2099, 1, 1, tzinfo=timezone.utc),
            session_id="hold-retry",
        ),
        inputs=_inputs(tmp_path),
        shortlist=(frame.contract.instrument_id,),
        config=config,
        forecasting=config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frame.request.candles)}),
        kronos=object(),
        chronos=object(),
    )


def test_missing_sample_after_success_resets_streak_and_counts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(operator_module, "PREFLIGHT_RETRY_MAX_ATTEMPTS", 3)
    frame = gated_real_frame()
    source = _ReadySource(frame)
    missing = {"on": False}
    original = source.sample

    def _sample(*, now_ns: int, now_mono_ns: int):
        if missing["on"]:
            return None
        return original(now_ns=now_ns, now_mono_ns=now_mono_ns)

    source.sample = _sample  # type: ignore[method-assign]
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        calls["n"] += 1
        missing["on"] = True
        return _batch_result(success=True, arrival=f"a{calls['n']}")

    with pytest.raises(SystemExit):
        _run_preflight(tmp_path, monkeypatch, source, _batch)
    failed = (tmp_path / "preflight_report.failed.json").read_text(encoding="utf-8")
    assert "missing sample" in failed
    assert calls["n"] == 1


def test_continuous_epoch_churn_hits_retry_cap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(operator_module, "PREFLIGHT_RETRY_MAX_ATTEMPTS", 3)
    frame = gated_real_frame()
    source = _ReadySource(frame)
    source.capture_epoch = (0,)
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        calls["n"] += 1
        source.capture_epoch = (calls["n"],)
        return _batch_result(success=True, arrival=f"a{calls['n']}", epoch=f"e{calls['n']}")

    with pytest.raises(SystemExit):
        _run_preflight(tmp_path, monkeypatch, source, _batch)
    failed = (tmp_path / "preflight_report.failed.json").read_text(encoding="utf-8")
    assert "epoch" in failed
    assert calls["n"] == 3


def test_intermittent_success_does_not_bypass_attempt_cap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(operator_module, "PREFLIGHT_RETRY_MAX_ATTEMPTS", 3)
    frame = gated_real_frame()
    source = _ReadySource(frame)
    outcomes = [False, True, False, True, False, True]
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        success = outcomes[calls["n"]]
        calls["n"] += 1
        return _batch_result(
            success=success,
            reasons=("fresh post-compute quote capture is unavailable",),
            arrival=f"a{calls['n']}",
        )

    with pytest.raises(SystemExit):
        _run_preflight(tmp_path, monkeypatch, source, _batch)
    assert calls["n"] == 5


def test_terminal_fault_wins_over_simultaneous_epoch_change(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    frame = gated_real_frame()
    source = _ReadySource(frame)
    source.capture_epoch = ("before",)
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        calls["n"] += 1
        source.capture_epoch = ("after",)
        return _batch_result(success=False, reasons=("webull authentication failed",), arrival="a")

    with pytest.raises(SystemExit):
        _run_preflight(tmp_path, monkeypatch, source, _batch)
    failed = (tmp_path / "preflight_report.failed.json").read_text(encoding="utf-8")
    assert "terminal fault" in failed
    assert calls["n"] == 1


def test_insufficient_deadline_headroom_is_enforced(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.config import load_config

    report = tmp_path / "preflight_report.txt"
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    now = instant(date(2026, 12, 29), 11, 0)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: now)
    monkeypatch.setattr(
        "optionsbeta.activation.risk_diagnostic.run_risk_diagnostic",
        lambda **_: SimpleNamespace(passed=True, exercised=True, dump=lambda: {"passed": True}),
    )
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        calls["n"] += 1
        return _batch_result(success=True, arrival=f"a{calls['n']}")

    monkeypatch.setattr("optionsbeta.activation.full_preflight.run_full_load_preflight", _batch)
    frame = gated_real_frame()
    source = _ReadySource(frame)
    config = load_config("config/system.yaml")
    expires = datetime.fromtimestamp((now + 5_000_000_000) / 1_000_000_000, tz=timezone.utc)
    with pytest.raises(SystemExit):
        operator_module._preflight_on_source(
            source,
            auth=SimpleNamespace(expires_utc=expires, session_id="hold-headroom"),
            inputs=_inputs(tmp_path),
            shortlist=(frame.contract.instrument_id,),
            config=config,
            forecasting=config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frame.request.candles)}),
            kronos=object(),
            chronos=object(),
        )
    failed = (tmp_path / "preflight_report.failed.json").read_text(encoding="utf-8")
    assert "headroom" in failed
    assert calls["n"] == 0


class _Budgets:
    async def call(self, endpoint, operation):
        del endpoint
        return await operation()

    async def sleep(self, seconds: float) -> None:
        del seconds


class _HTTP:
    def __init__(self, *, check=None) -> None:
        self.check = check if check is not None else {"status": "NORMAL", "token": "cached-normal", "expires_at": 9_999_999_999_999}
        self.creates = 0
        self.checks = 0
        self.configs = 0
        self.token = None

    async def check_config(self) -> bool:
        self.configs += 1
        return True

    async def check_token(self, token: str):
        del token
        self.checks += 1
        return dict(self.check)

    async def create_token(self):
        self.creates += 1
        return {"status": "PENDING", "token": "pending-token", "expires_at": None}

    def set_token(self, token: str) -> None:
        self.token = token


def test_auth_deadline_blocks_config_and_http() -> None:
    http = _HTTP()
    with pytest.raises(ProviderError) as caught:
        asyncio.run(
            authorize_http_session(
                http,
                _Budgets(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=MemoryTokenStore(),
                clock_utc_ns=lambda: 20,
                deadline_utc_ns=10,
            )
        )
    assert caught.value.kind == Failure.TIMEOUT
    assert http.configs == 0 and http.creates == 0 and http.checks == 0


def test_auth_stop_blocks_before_keychain() -> None:
    http = _HTTP()
    store = MemoryTokenStore()
    with pytest.raises(ProviderError) as caught:
        asyncio.run(
            authorize_http_session(
                http,
                _Budgets(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=store,
                stop_requested=lambda: "startup_stop",
                config_already_checked=True,
            )
        )
    assert caught.value.kind == Failure.CANCELLED
    assert http.creates == 0


def test_unknown_cached_status_does_not_create() -> None:
    store = MemoryTokenStore()
    binding = app_key_binding("synthetic-app-key")
    store.save(
        StoredToken(
            token="cached-normal",
            status="NORMAL",
            expires_at_ms=9_999_999_999_999,
            environment="sandbox",
            binding=binding,
        )
    )
    http = _HTTP(check={"status": "WEIRD", "token": "cached-normal"})
    with pytest.raises(ProviderError):
        asyncio.run(
            authorize_http_session(
                http,
                _Budgets(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=store,
                config_already_checked=True,
            )
        )
    assert http.creates == 0
    loaded = store.load(environment="sandbox", binding=binding)
    assert loaded is not None


def test_documented_invalid_cached_status_creates_once() -> None:
    store = MemoryTokenStore()
    binding = app_key_binding("synthetic-app-key")
    store.save(
        StoredToken(
            token="cached-normal",
            status="NORMAL",
            expires_at_ms=9_999_999_999_999,
            environment="sandbox",
            binding=binding,
        )
    )

    class _Challenge(_HTTP):
        async def check_token(self, token: str):
            self.checks += 1
            if token == "cached-normal":
                return {"status": "INVALID", "token": "cached-normal"}
            return {"status": "NORMAL", "token": "pending-token", "expires_at": 9_999_999_999_999}

    http = _Challenge()
    status = asyncio.run(
        authorize_http_session(
            http,
            _Budgets(),
            environment="sandbox",
            getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
            store=store,
            notify=lambda _: None,
            config_already_checked=True,
        )
    )
    assert status == "session_verified"
    assert http.creates == 1


def test_confirmed_invalid_token_clears_cache_without_create() -> None:
    store = MemoryTokenStore()
    binding = app_key_binding("synthetic-app-key")
    store.save(
        StoredToken(
            token="cached-normal",
            status="NORMAL",
            expires_at_ms=9_999_999_999_999,
            environment="sandbox",
            binding=binding,
        )
    )

    class _Revoked(_HTTP):
        async def check_token(self, token: str):
            del token
            self.checks += 1
            raise ProviderError(Failure.AUTHENTICATION, http_status=401, category="INVALID_TOKEN")

    http = _Revoked()
    with pytest.raises(ProviderError):
        asyncio.run(
            authorize_http_session(
                http,
                _Budgets(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=store,
                config_already_checked=True,
            )
        )
    assert http.creates == 0
    assert store.load(environment="sandbox", binding=binding) is None


def test_transport_error_keeps_cached_token() -> None:
    store = MemoryTokenStore()
    binding = app_key_binding("synthetic-app-key")
    store.save(
        StoredToken(
            token="cached-normal",
            status="NORMAL",
            expires_at_ms=9_999_999_999_999,
            environment="sandbox",
            binding=binding,
        )
    )

    class _Net(_HTTP):
        async def check_token(self, token: str):
            del token
            self.checks += 1
            raise ProviderError(Failure.NETWORK)

    http = _Net()
    with pytest.raises(ProviderError):
        asyncio.run(
            authorize_http_session(
                http,
                _Budgets(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=store,
                config_already_checked=True,
            )
        )
    loaded = store.load(environment="sandbox", binding=binding)
    assert loaded is not None and loaded.token == "cached-normal"
    assert http.creates == 0
