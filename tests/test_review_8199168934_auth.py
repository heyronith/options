"""Secure Webull token reuse. Review 8199168934.

Synthetic tokens only. No genuine authentication and no raw secret output.
"""

from __future__ import annotations

import asyncio
import pytest

from optionsbeta.market_data.sdk import Failure, ProviderError, WebullHTTP
from optionsbeta.market_data.token_session import authorize_http_session
from optionsbeta.market_data.token_store import MemoryTokenStore, StoredToken, app_key_binding


class _Budgets:
    async def call(self, endpoint, operation):
        del endpoint
        return await operation()

    async def sleep(self, seconds: float) -> None:
        del seconds


class _HTTP:
    def __init__(self, *, check=None, created=None, checked=None) -> None:
        self.check = check if check is not None else {"status": "NORMAL", "token": "cached-normal", "expires_at": 9_999_999_999_999}
        self.created = created if created is not None else {"status": "PENDING", "token": "pending-token", "expires_at": None}
        self.checked = list(checked or [{"status": "NORMAL", "token": "pending-token", "expires_at": 9_999_999_999_999}])
        self.creates = 0
        self.checks = 0
        self.token = None

    async def check_config(self) -> bool:
        return True

    async def check_token(self, token: str):
        self.checks += 1
        if token == "cached-normal":
            return dict(self.check)
        payload = self.checked.pop(0)
        return dict(payload)

    async def create_token(self):
        self.creates += 1
        return dict(self.created)

    def set_token(self, token: str) -> None:
        self.token = token


def test_cached_normal_token_is_reused_without_create() -> None:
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
    http = _HTTP()
    status = asyncio.run(
        authorize_http_session(
            http,
            _Budgets(),
            environment="sandbox",
            getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
            store=store,
            config_already_checked=True,
        )
    )
    assert status == "session_verified_reused"
    assert http.creates == 0 and http.checks == 1
    assert http.token == "cached-normal"


def test_wrong_environment_does_not_reuse_cached_token() -> None:
    store = MemoryTokenStore()
    store.save(
        StoredToken(
            token="cached-normal",
            status="NORMAL",
            expires_at_ms=9_999_999_999_999,
            environment="production",
            binding=app_key_binding("synthetic-app-key"),
        )
    )
    http = _HTTP()
    notes: list[str] = []
    status = asyncio.run(
        authorize_http_session(
            http,
            _Budgets(),
            environment="sandbox",
            getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
            store=store,
            notify=notes.append,
            config_already_checked=True,
        )
    )
    assert http.creates == 1
    assert status == "session_verified"
    assert notes and "verification_pending" in notes[0]
    assert "cached-normal" not in "".join(notes)


def test_pending_notifies_once_and_stores_only_normal() -> None:
    store = MemoryTokenStore()
    http = _HTTP()
    notes: list[str] = []
    status = asyncio.run(
        authorize_http_session(
            http,
            _Budgets(),
            environment="sandbox",
            getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
            store=store,
            notify=notes.append,
            config_already_checked=True,
        )
    )
    assert status == "session_verified"
    assert notes == ['{"status": "verification_pending"}']
    loaded = store.load(environment="sandbox", binding=app_key_binding("synthetic-app-key"))
    assert loaded is not None and loaded.status == "NORMAL"
    assert "pending-token" not in "".join(notes)


def test_unavailable_store_fails_closed() -> None:
    from optionsbeta.market_data.token_store import UnavailableTokenStore, TokenStoreError

    http = _HTTP()
    with pytest.raises(TokenStoreError):
        asyncio.run(
            authorize_http_session(
                http,
                _Budgets(),
                environment="sandbox",
                getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
                store=UnavailableTokenStore(),
                config_already_checked=True,
            )
        )
    assert http.creates == 0


def test_417_is_authentication_and_does_not_create_again() -> None:
    from webull.core.exception.exceptions import ServerException

    class Boom:
        def get_response(self, request):
            raise ServerException("VERIFY_FAILURE_EXCEED_LIMIT", "locked", 417)

        def set_token(self, token: str) -> None:
            del token

    async def run():
        http = WebullHTTP(Boom())
        with pytest.raises(ProviderError) as caught:
            await http.create_token()
        assert caught.value.kind == Failure.AUTHENTICATION
        assert caught.value.http_status == 417
        assert caught.value.category == "VERIFY_FAILURE_EXCEED_LIMIT"
        await http.close()

    asyncio.run(run())


def test_expired_cached_token_creates_once() -> None:
    store = MemoryTokenStore()
    binding = app_key_binding("synthetic-app-key")
    store.save(
        StoredToken(
            token="cached-normal",
            status="NORMAL",
            expires_at_ms=1,
            environment="sandbox",
            binding=binding,
        )
    )
    http = _HTTP()
    notes: list[str] = []
    status = asyncio.run(
        authorize_http_session(
            http,
            _Budgets(),
            environment="sandbox",
            getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
            store=store,
            notify=notes.append,
            config_already_checked=True,
            clock_utc_ns=lambda: 2_000_000_000,
        )
    )
    assert status == "session_verified"
    assert http.creates == 1
    assert notes and "verification_pending" in notes[0]


def test_wrong_app_binding_does_not_reuse_cached_token() -> None:
    store = MemoryTokenStore()
    store.save(
        StoredToken(
            token="cached-normal",
            status="NORMAL",
            expires_at_ms=9_999_999_999_999,
            environment="sandbox",
            binding=app_key_binding("other-app-key"),
        )
    )
    http = _HTTP()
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
    assert http.token == "pending-token"


def test_cached_401_does_not_create_and_keeps_unconfirmed_cache() -> None:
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

    class _Unauthorized(_HTTP):
        async def check_token(self, token: str):
            del token
            self.checks += 1
            raise ProviderError(Failure.AUTHENTICATION, http_status=401, category="UNAUTHORIZED")

    http = _Unauthorized()
    with pytest.raises(ProviderError) as caught:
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
    assert caught.value.http_status == 401
    assert http.creates == 0
    loaded = store.load(environment="sandbox", binding=binding)
    assert loaded is not None and loaded.token == "cached-normal"


def test_connect_without_grant_does_not_authenticate(monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.execution.real_source import SourceRejected, WebullReadOnlySource

    monkeypatch.delenv("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", raising=False)
    source = WebullReadOnlySource(authorization_path=None, token_store=MemoryTokenStore())
    with pytest.raises(SourceRejected):
        source.connect(mode="read_only_preflight")
    assert source.authenticated is False
