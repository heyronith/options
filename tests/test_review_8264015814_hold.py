"""HOLD 8264015814 authentication regressions. Offline fixtures only; not genuine Webull evidence."""

from __future__ import annotations

import asyncio
import threading
import time
import pytest

from optionsbeta.market_data.sdk import Failure, ProviderError, WebullHTTP
from optionsbeta.market_data.token_session import (
    authorize_http_session,
    native_auth_work_pending,
    wait_for_native_auth_idle,
)
from optionsbeta.market_data.token_store import MemoryTokenStore, StoredToken, app_key_binding


class _Clock:
    def __init__(self, start_ns: int, *, advance: bool = False) -> None:
        self.ns = start_ns
        self.advance = advance
        self.started = time.time_ns()

    def utc(self) -> int:
        if self.advance:
            return self.ns + (time.time_ns() - self.started)
        return self.ns


class _Budgets:
    async def call(self, endpoint, operation):
        del endpoint
        return await operation()

    async def sleep(self, seconds: float) -> None:
        del seconds


class _HTTP:
    def __init__(self, *, created=None) -> None:
        self.created = created if created is not None else {"status": "PENDING", "token": "pending-token", "expires_at": None}
        self.creates = 0
        self.checks = 0
        self.configs = 0
        self.token = None
        self._pending: set[object] = set()

    async def check_config(self) -> bool:
        self.configs += 1
        return True

    async def check_token(self, token: str):
        del token
        self.checks += 1
        return {"status": "NORMAL", "token": "pending-token", "expires_at": 9_999_999_999_999}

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


@pytest.fixture(autouse=True)
def _drain_native_auth_work():
    assert wait_for_native_auth_idle()
    yield
    assert wait_for_native_auth_idle()


def test_quota_return_after_deadline_does_not_dispatch_before_watchdog() -> None:
    clock = _Clock(1_000_000_000)
    deadline = clock.ns + 20_000_000
    dispatched = {"n": 0}

    class _Quota:
        async def call(self, endpoint, operation):
            del endpoint
            clock.ns = deadline + 1
            return await operation()

        async def sleep(self, seconds: float) -> None:
            del seconds

    class _Count(_HTTP):
        async def check_token(self, token: str):
            dispatched["n"] += 1
            return await super().check_token(token)

    store, _binding = _cached_store()
    http = _Count()
    with pytest.raises(ProviderError) as caught:
        asyncio.run(
            authorize_http_session(
                http,
                _Quota(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=store,
                clock_utc_ns=clock.utc,
                deadline_utc_ns=deadline,
                config_already_checked=True,
            )
        )
    assert caught.value.kind == Failure.TIMEOUT
    assert dispatched["n"] == 0
    assert http.checks == 0


def test_outer_challenge_timeout_cancels_queued_child_without_late_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("optionsbeta.market_data.token_session.VERIFY_POLL_S", 0.01)
    release = asyncio.Event()
    started = asyncio.Event()
    dispatched = {"n": 0}

    class _Queued:
        async def call(self, endpoint, operation):
            if str(endpoint) == "verify":
                started.set()
                await release.wait()
            return await operation()

        async def sleep(self, seconds: float) -> None:
            del seconds

    class _Challenge(_HTTP):
        async def check_token(self, token: str):
            dispatched["n"] += 1
            return await super().check_token(token)

    async def _run() -> None:
        http = _Challenge()
        clock = _Clock(4_000_000_000, advance=True)
        task = asyncio.create_task(
            authorize_http_session(
                http,
                _Queued(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=MemoryTokenStore(),
                notify=lambda _: None,
                timeout_s=0.08,
                config_already_checked=True,
                clock_utc_ns=clock.utc,
                deadline_utc_ns=clock.ns + 5_000_000_000,
                stop_requested=lambda: None,
            )
        )
        await asyncio.wait_for(started.wait(), timeout=1)
        with pytest.raises(ProviderError) as caught:
            await task
        assert caught.value.kind == Failure.TIMEOUT
        release.set()
        await asyncio.sleep(0.05)
        assert dispatched["n"] == 0
        assert http.checks == 0
        leftover = [item for item in asyncio.all_tasks() if item is not asyncio.current_task() and not item.done()]
        assert leftover == []

    asyncio.run(_run())


class _HangResponse:
    status_code = 200

    def json(self, *, parse_float):
        del parse_float
        return {"token_check_enabled": True}

    def close(self) -> None:
        return None


def test_sdk_executor_timeout_tracks_dispatched_http_and_blocks_restart() -> None:
    hang = threading.Event()
    calls = {"n": 0}

    class _Client:
        def set_token(self, token: str) -> None:
            del token

        def get_response(self, request):
            del request
            calls["n"] += 1
            hang.wait(2)
            return _HangResponse()

    http = WebullHTTP(_Client(), timeout=5, workers=1)
    clock = _Clock(2_000_000_000, advance=True)
    store = MemoryTokenStore()
    started = time.monotonic()
    with pytest.raises(ProviderError) as caught:
        asyncio.run(
            authorize_http_session(
                http,
                _Budgets(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=store,
                clock_utc_ns=clock.utc,
                deadline_utc_ns=clock.ns + 40_000_000,
            )
        )
    elapsed = time.monotonic() - started
    assert caught.value.kind == Failure.TIMEOUT
    assert calls["n"] == 1
    assert http.pending_http() is True
    with pytest.raises(ProviderError) as blocked:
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
    assert blocked.value.kind == Failure.TIMEOUT
    assert calls["n"] == 1
    hang.set()
    assert wait_for_native_auth_idle(http=http)
    assert elapsed < 1.0
    asyncio.run(http.close())


def test_keychain_timeout_does_not_restart_until_native_worker_drains() -> None:
    store, binding = _cached_store()

    class _Slow(MemoryTokenStore):
        def load(self, *, environment: str, binding: str):
            time.sleep(0.35)
            return MemoryTokenStore.load(self, environment=environment, binding=binding)

    slow = _Slow()
    slow._records = store._records
    clock = _Clock(3_000_000_000, advance=True)
    http = _HTTP()
    started = time.monotonic()
    with pytest.raises(ProviderError) as caught:
        asyncio.run(
            authorize_http_session(
                http,
                _Budgets(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=slow,
                clock_utc_ns=clock.utc,
                deadline_utc_ns=clock.ns + 40_000_000,
                config_already_checked=True,
            )
        )
    elapsed = time.monotonic() - started
    assert caught.value.kind == Failure.TIMEOUT
    assert http.checks == 0
    assert native_auth_work_pending() is True
    with pytest.raises(ProviderError) as blocked:
        asyncio.run(
            authorize_http_session(
                http,
                _Budgets(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=slow,
                config_already_checked=True,
            )
        )
    assert blocked.value.kind == Failure.TIMEOUT
    assert wait_for_native_auth_idle()
    loaded = store.load(environment="sandbox", binding=binding)
    assert loaded is not None and loaded.token == "cached-normal"
    assert elapsed < 0.3
