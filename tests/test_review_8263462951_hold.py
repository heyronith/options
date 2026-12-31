"""HOLD 8263462951 regressions. Offline gated fixtures only; not genuine Webull evidence."""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.execution.real_pipeline import BookUpdate
from optionsbeta.execution.real_source import (
    SourceRejected,
    WebullReadOnlySource,
    gated_book,
    gated_real_frame,
    restamp_gated_frame,
)
from optionsbeta.market_data.sdk import Failure, ProviderError
from optionsbeta.market_data.sessions import instant
from optionsbeta.market_data.token_session import authorize_http_session
from optionsbeta.market_data.token_store import MemoryTokenStore, StoredToken, app_key_binding
from optionsbeta.operator import __main__ as operator_module
from optionsbeta.strategy.types import DecisionKind
from test_phase8_real_runtime import _owner
from test_review_8199168934_retry import _ReadySource, _inputs


class _Clock:
    def __init__(self, start_ns: int) -> None:
        self.base = start_ns
        self.started = time.time_ns()

    def utc(self) -> int:
        return self.base + (time.time_ns() - self.started)

    @property
    def ns(self) -> int:
        return self.utc()


class _Budgets:
    def __init__(self, *, quota_s: float = 0.0, hang_s: float = 0.0) -> None:
        self.quota_s = quota_s
        self.hang_s = hang_s
        self.dispatched = 0

    async def call(self, endpoint, operation):
        del endpoint
        if self.quota_s:
            await asyncio.sleep(self.quota_s)
        self.dispatched += 1
        if self.hang_s:
            await asyncio.sleep(self.hang_s)
        return await operation()

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


class _HTTP:
    def __init__(self, *, check=None, created=None) -> None:
        self.check = check if check is not None else {"status": "NORMAL", "token": "cached-normal", "expires_at": 9_999_999_999_999}
        self.created = created if created is not None else {"status": "NORMAL", "token": "created-normal", "expires_at": 9_999_999_999_999}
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
        return dict(self.created)

    def set_token(self, token: str) -> None:
        self.token = token


def _cached_store() -> tuple[MemoryTokenStore, str]:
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
    return store, binding


def _run_auth(http, budgets, store, *, deadline_ns: int, clock: _Clock, **kwargs):
    return asyncio.run(
        authorize_http_session(
            http,
            budgets,
            environment="sandbox",
            getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
            store=store,
            clock_utc_ns=clock.utc,
            deadline_utc_ns=deadline_ns,
            **kwargs,
        )
    )


def test_auth_deadline_crossing_during_quota_wait_does_not_dispatch() -> None:
    clock = _Clock(1_000_000_000)
    http = _HTTP()
    budgets = _Budgets(quota_s=0.08)
    store, _binding = _cached_store()
    with pytest.raises(ProviderError) as caught:
        _run_auth(http, budgets, store, deadline_ns=clock.utc() + 30_000_000, clock=clock, config_already_checked=True)
    assert caught.value.kind == Failure.TIMEOUT
    assert budgets.dispatched == 0
    assert http.checks == 0 and http.creates == 0


def test_auth_deadline_crossing_during_config_check_create_and_keychain() -> None:
    clock = _Clock(2_000_000_000)
    deadline = clock.utc() + 40_000_000

    http = _HTTP()
    budgets = _Budgets(hang_s=0.12)
    store = MemoryTokenStore()
    with pytest.raises(ProviderError) as caught:
        _run_auth(http, budgets, store, deadline_ns=deadline, clock=clock)
    assert caught.value.kind == Failure.TIMEOUT
    assert http.creates == 0
    assert http.token is None

    store, binding = _cached_store()
    http = _HTTP()
    budgets = _Budgets(hang_s=0.12)
    with pytest.raises(ProviderError) as caught:
        _run_auth(http, budgets, store, deadline_ns=deadline, clock=clock, config_already_checked=True)
    assert caught.value.kind == Failure.TIMEOUT
    assert http.creates == 0
    loaded = store.load(environment="sandbox", binding=binding)
    assert loaded is not None and loaded.token == "cached-normal"

    store = MemoryTokenStore()
    http = _HTTP()
    budgets = _Budgets(hang_s=0.12)
    with pytest.raises(ProviderError) as caught:
        _run_auth(http, budgets, store, deadline_ns=deadline, clock=clock, config_already_checked=True)
    assert caught.value.kind == Failure.TIMEOUT
    assert http.token is None

    class _SlowStore(MemoryTokenStore):
        def load(self, *, environment: str, binding: str):
            time.sleep(0.12)
            return super().load(environment=environment, binding=binding)

        def save(self, record: StoredToken) -> None:
            time.sleep(0.12)
            super().save(record)

    store = _SlowStore()
    binding = app_key_binding("synthetic-app-key")
    MemoryTokenStore.save(
        store,
        StoredToken(
            token="cached-normal",
            status="NORMAL",
            expires_at_ms=9_999_999_999_999,
            environment="sandbox",
            binding=binding,
        ),
    )
    http = _HTTP()
    budgets = _Budgets()
    with pytest.raises(ProviderError) as caught:
        _run_auth(http, budgets, store, deadline_ns=clock.utc() + 40_000_000, clock=clock, config_already_checked=True)
    assert caught.value.kind == Failure.TIMEOUT
    assert http.token is None
    from optionsbeta.market_data.token_session import wait_for_native_auth_idle

    assert wait_for_native_auth_idle()

    class _SlowSave(MemoryTokenStore):
        def save(self, record: StoredToken) -> None:
            time.sleep(0.12)
            super().save(record)

    store, binding = _cached_store()
    slow_save = _SlowSave()
    slow_save._records = store._records
    http = _HTTP()
    with pytest.raises(ProviderError) as caught:
        _run_auth(http, _Budgets(), slow_save, deadline_ns=clock.utc() + 40_000_000, clock=clock, config_already_checked=True)
    assert caught.value.kind == Failure.TIMEOUT
    from optionsbeta.market_data.token_session import wait_for_native_auth_idle

    assert wait_for_native_auth_idle()


def test_auth_stop_during_pending_check_preserves_cache() -> None:
    store, binding = _cached_store()
    stop = {"kind": None}

    class _Hang(_HTTP):
        async def check_token(self, token: str):
            self.checks += 1
            await asyncio.sleep(0.3)
            return dict(self.check)

    http = _Hang()
    budgets = _Budgets()

    def _arm() -> None:
        time.sleep(0.04)
        stop["kind"] = "startup_stop"

    worker = threading.Thread(target=_arm, daemon=True)
    worker.start()
    with pytest.raises(ProviderError) as caught:
        asyncio.run(
            authorize_http_session(
                http,
                budgets,
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=store,
                stop_requested=lambda: stop["kind"],
                config_already_checked=True,
            )
        )
    worker.join(timeout=1)
    assert caught.value.kind == Failure.CANCELLED
    assert http.creates == 0
    loaded = store.load(environment="sandbox", binding=binding)
    assert loaded is not None and loaded.token == "cached-normal"


def test_ambiguous_auth_failure_still_preserves_cache() -> None:
    store, binding = _cached_store()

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
            session_id="hold-retry-8263462951",
        ),
        inputs=_inputs(tmp_path),
        shortlist=(frame.contract.instrument_id,),
        config=config,
        forecasting=config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frame.request.candles)}),
        kronos=object(),
        chronos=object(),
    )


def test_intermittent_successes_cannot_reset_recovery_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mono = {"t": 1_000.0}
    monkeypatch.setattr(operator_module.time, "monotonic", lambda: mono["t"])
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        calls["n"] += 1
        mono["t"] += 30.0
        success = calls["n"] % 2 == 0
        return _batch_result(
            success=success,
            reasons=() if success else ("fresh post-compute quote capture is unavailable",),
            arrival=f"a{calls['n']}",
        )

    frame = gated_real_frame()
    source = _ReadySource(frame)
    with pytest.raises(SystemExit):
        _run_preflight(tmp_path, monkeypatch, source, _batch)
    failed = (tmp_path / "preflight_report.failed.json").read_text(encoding="utf-8")
    assert "preflight retry time cap reached" in failed
    assert "preflight_retry_v3_20261231" in failed
    assert calls["n"] < 20


def test_fifth_batch_crossing_deadline_fails_go(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    start_ns = instant(date(2026, 12, 29), 11, 0)
    now = {"ns": start_ns}
    expires = datetime.fromtimestamp((start_ns + 20_000_000_000) / 1_000_000_000, tz=timezone.utc)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: now["ns"])
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        calls["n"] += 1
        if calls["n"] >= 5:
            now["ns"] = int(expires.timestamp() * 1_000_000_000) - 4_000_000_000
        return _batch_result(success=True, arrival=f"a{calls['n']}")

    frame = gated_real_frame()
    source = _ReadySource(frame)
    from optionsbeta.config import load_config

    report = tmp_path / "preflight_report.txt"
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    monkeypatch.setattr(
        "optionsbeta.activation.risk_diagnostic.run_risk_diagnostic",
        lambda **_: SimpleNamespace(passed=True, exercised=True, dump=lambda: {"passed": True}),
    )
    monkeypatch.setattr("optionsbeta.activation.full_preflight.run_full_load_preflight", _batch)
    config = load_config("config/system.yaml")
    with pytest.raises(SystemExit):
        operator_module._preflight_on_source(
            source,
            auth=SimpleNamespace(expires_utc=expires, session_id="hold-fifth"),
            inputs=_inputs(tmp_path),
            shortlist=(frame.contract.instrument_id,),
            config=config,
            forecasting=config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frame.request.candles)}),
            kronos=object(),
            chronos=object(),
        )
    failed = (tmp_path / "preflight_report.failed.json").read_text(encoding="utf-8")
    assert "insufficient authorized deadline headroom" in failed
    assert calls["n"] == 5


def test_mixed_unknown_cause_fails_closed_even_if_epoch_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    frame = gated_real_frame()
    source = _ReadySource(frame)
    source.capture_epoch = (0,)
    calls = {"n": 0}

    def _batch(frame, **kwargs):
        del frame, kwargs
        calls["n"] += 1
        source.capture_epoch = (calls["n"],)
        return _batch_result(
            success=False,
            reasons=(
                "fresh post-compute quote capture is unavailable",
                "unexpected internal invariant",
            ),
            arrival=f"a{calls['n']}",
            epoch=f"e{calls['n']}",
        )

    with pytest.raises(SystemExit):
        _run_preflight(tmp_path, monkeypatch, source, _batch)
    failed = (tmp_path / "preflight_report.failed.json").read_text(encoding="utf-8")
    assert "non-recoverable" in failed
    assert calls["n"] == 1


def test_blank_or_unknown_recoverable_matching_fails_closed() -> None:
    blank = _batch_result(success=False, reasons=())
    unknown = _batch_result(success=False, reasons=("books missing_evidence warmup",))
    mixed_terminal = _batch_result(
        success=False,
        reasons=("fresh post-compute quote capture is unavailable", "webull authentication failed"),
    )
    recoverable = _batch_result(success=False, reasons=("fresh post-compute quote capture is unavailable",))
    assert operator_module._preflight_recoverable(blank) is False
    assert operator_module._preflight_recoverable(unknown) is False
    assert operator_module._preflight_terminal(mixed_terminal) is True
    assert operator_module._preflight_recoverable(mixed_terminal) is False
    assert operator_module._preflight_recoverable(recoverable) is True


class _DelayedCaptureSource:
    def __init__(self, frame, *, delay_s: float = 0.35) -> None:
        self.frame = frame
        self.delay_s = delay_s
        self.captures = 0
        self.pumps = 0
        self.last_view = None
        self.capture_epoch = ("epoch",)
        self.shortlist = (frame.contract.instrument_id,)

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
        pump=None,
        stop_requested=None,
    ):
        del now_mono_ns, min_option_points, timeout_s
        self.captures += 1
        deadline = time.monotonic() + self.delay_s
        while time.monotonic() < deadline:
            if pump is not None:
                pump()
                self.pumps += 1
            if stop_requested is not None and stop_requested():
                raise SourceRejected("atomic runtime sample stopped", category="timeout")
            time.sleep(0.01)
        books = {}
        for contract_id in ready:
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
                contract=self.frame.contract,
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


def test_capture_view_pumps_and_cancels_while_future_pending() -> None:
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, name="hold-capture-loop", daemon=True)
    thread.start()
    started = threading.Event()

    class _Runtime:
        async def atomic_sample_view(self, held):
            del held
            started.set()
            await asyncio.sleep(2.0)
            raise RuntimeError("capture should have been cancelled")

    source = WebullReadOnlySource(runtime=_Runtime())  # type: ignore[arg-type]
    source._loop = loop
    source._thread = thread
    pumps = {"n": 0}
    stop = {"v": False}

    def _pump() -> None:
        pumps["n"] += 1

    try:
        with pytest.raises(SourceRejected) as caught:
            source._capture_view(timeout_s=0.2, pump=_pump)
        assert caught.value.category == "timeout"
        assert pumps["n"] >= 3

        started.clear()
        stop["v"] = False

        def _arm() -> None:
            started.wait(timeout=1)
            time.sleep(0.03)
            stop["v"] = True

        worker = threading.Thread(target=_arm, daemon=True)
        worker.start()
        began = time.monotonic()
        with pytest.raises(SourceRejected) as stopped:
            source._capture_view(timeout_s=1.0, pump=_pump, stop_requested=lambda: stop["v"])
        worker.join(timeout=1)
        assert stopped.value.category == "timeout"
        assert "stopped" in str(stopped.value)
        assert time.monotonic() - began < 0.5
    finally:
        def _shutdown() -> None:
            for task in asyncio.all_tasks(loop):
                task.cancel()
            loop.stop()

        loop.call_soon_threadsafe(_shutdown)
        thread.join(timeout=1)
        loop.close()


def test_delayed_owner_capture_keeps_safety_stop_and_vetoes_stale_entry(
    tmp_path: Path,
) -> None:
    frame = gated_real_frame()
    clock = _WallClock(frame.request.cutoff_ns)
    source = _DelayedCaptureSource(frame, delay_s=0.4)
    owner = _owner(tmp_path, clock=clock, source=source, paper=True)
    applied: dict[str, float] = {}

    def _frame(request_id: str, generation: int):
        return restamp_gated_frame(
            frame,
            now_ns=clock.utc_now_ns(),
            now_mono_ns=clock.monotonic_ns(),
            generation=generation,
            request_id=request_id,
        )

    def _stop() -> None:
        time.sleep(0.05)
        owner.submit_command({"command_id": "hold-em-capture", "kind": "emergency_stop"})
        applied["t"] = time.monotonic()

    try:
        started = time.monotonic()
        worker = threading.Thread(target=_stop, daemon=True)
        worker.start()
        result = owner.enqueue_frame(_frame("hold-delayed", 1))
        worker.join(timeout=2)
        assert "t" in applied
        assert applied["t"] - started < 0.3
        assert source.pumps >= 1
        assert result.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
        assert owner.loop.runtime.emergency_latched or owner.loop.runtime.config.emergency_stop
    finally:
        owner.close()
