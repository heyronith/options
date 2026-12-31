"""Documented Webull token reuse. One challenge maximum; no SDK TokenManager."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import Callable
from typing import Any

from optionsbeta.market_data.sdk import Failure, ProviderError
from optionsbeta.market_data.token_store import (
    TOKEN_STORE_VERSION,
    StoredToken,
    TokenStore,
    TokenStoreError,
    app_key_binding,
    default_token_store,
)

VERIFY_POLL_S = 5.0
VERIFY_TIMEOUT_S = 295.0
PENDING_STATUS = "verification_pending"
TOKEN_SESSION_VERSION = TOKEN_STORE_VERSION
DOCUMENTED_CREATE_STATUSES = frozenset({"INVALID", "EXPIRED"})
CONFIRMED_REVOCATION_CATEGORIES = frozenset({"INVALID_TOKEN", "TOKEN_EXPIRED"})
ALLOWED_ENVIRONMENTS = frozenset({"sandbox", "production"})


def _now_ms(clock_utc_ns: Callable[[], int] | None) -> int:
    if clock_utc_ns is None:
        return time.time_ns() // 1_000_000
    return int(clock_utc_ns()) // 1_000_000


def _now_utc_ns(clock_utc_ns: Callable[[], int] | None) -> int:
    if clock_utc_ns is None:
        return time.time_ns()
    return int(clock_utc_ns())


def _notify_pending(notify: Callable[[str], None] | None) -> None:
    payload = json.dumps({"status": PENDING_STATUS}, sort_keys=True)
    if notify is None:
        print(payload, flush=True)
        return
    notify(payload)


def _expired(record: StoredToken, *, now_ms: int) -> bool:
    return record.expires_at_ms is not None and record.expires_at_ms <= now_ms


def _guard(
    *,
    stop_requested: Callable[[], str | None] | None,
    deadline_utc_ns: int | None,
    clock_utc_ns: Callable[[], int] | None,
) -> None:
    if stop_requested is not None:
        kind = stop_requested()
        if kind:
            raise ProviderError(Failure.CANCELLED)
    if deadline_utc_ns is not None and _now_utc_ns(clock_utc_ns) >= deadline_utc_ns:
        raise ProviderError(Failure.TIMEOUT)


def _remaining_s(
    *,
    deadline_utc_ns: int | None,
    clock_utc_ns: Callable[[], int] | None,
) -> float | None:
    if deadline_utc_ns is None:
        return None
    remaining = (deadline_utc_ns - _now_utc_ns(clock_utc_ns)) / 1_000_000_000
    if remaining <= 0:
        raise ProviderError(Failure.TIMEOUT)
    return remaining


def _remaining_timeout_s(
    timeout_s: float,
    *,
    deadline_utc_ns: int | None,
    clock_utc_ns: Callable[[], int] | None,
) -> float:
    remaining = _remaining_s(deadline_utc_ns=deadline_utc_ns, clock_utc_ns=clock_utc_ns)
    if remaining is None:
        return timeout_s
    return min(timeout_s, remaining)


def _confirmed_revocation(exc: ProviderError) -> bool:
    return exc.category in CONFIRMED_REVOCATION_CATEGORIES


async def _bounded_await(
    make_awaitable: Callable[[], Any],
    *,
    stop_requested: Callable[[], str | None] | None,
    deadline_utc_ns: int | None,
    clock_utc_ns: Callable[[], int] | None,
) -> Any:
    """One remaining-deadline and stop envelope. A late result is not accepted."""
    envelope = {
        "stop_requested": stop_requested,
        "deadline_utc_ns": deadline_utc_ns,
        "clock_utc_ns": clock_utc_ns,
    }
    _guard(**envelope)
    if deadline_utc_ns is None and stop_requested is None:
        result = await make_awaitable()
        _guard(**envelope)
        return result
    task = asyncio.ensure_future(make_awaitable())
    try:
        while True:
            _guard(**envelope)
            remaining = _remaining_s(deadline_utc_ns=deadline_utc_ns, clock_utc_ns=clock_utc_ns)
            wait_s = 0.01 if remaining is None else min(0.01, remaining)
            done, _pending = await asyncio.wait({task}, timeout=wait_s)
            if task in done:
                result = task.result()
                _guard(**envelope)
                return result
    except ProviderError:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        raise
    except Exception:
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        raise


async def _bounded_call(
    budgets: Any,
    endpoint: Any,
    operation: Callable[[], Any],
    *,
    stop_requested: Callable[[], str | None] | None,
    deadline_utc_ns: int | None,
    clock_utc_ns: Callable[[], int] | None,
) -> Any:
    """Quota wait, dispatch, and HTTP are one remaining-deadline envelope."""
    return await _bounded_await(
        lambda: budgets.call(endpoint, operation),
        stop_requested=stop_requested,
        deadline_utc_ns=deadline_utc_ns,
        clock_utc_ns=clock_utc_ns,
    )


async def _bounded_store(
    operation: Callable[[], Any],
    *,
    stop_requested: Callable[[], str | None] | None,
    deadline_utc_ns: int | None,
    clock_utc_ns: Callable[[], int] | None,
) -> Any:
    """Keychain work is bounded by the grant deadline; a late result is not accepted.

    A timed-out Keychain thread may still finish locally. Authorization does not
    continue, mutate further secrets, or accept that late result.
    """
    return await _bounded_await(
        lambda: asyncio.to_thread(operation),
        stop_requested=stop_requested,
        deadline_utc_ns=deadline_utc_ns,
        clock_utc_ns=clock_utc_ns,
    )


async def authorize_http_session(
    http: Any,
    budgets: Any,
    *,
    environment: str,
    getenv: Callable[[str], str | None],
    store: TokenStore | None = None,
    notify: Callable[[str], None] | None = None,
    stop_requested: Callable[[], str | None] | None = None,
    clock_utc_ns: Callable[[], int] | None = None,
    timeout_s: float = VERIFY_TIMEOUT_S,
    config_already_checked: bool = False,
    deadline_utc_ns: int | None = None,
) -> str:
    """Reuse a confirmed NORMAL token or complete one provider challenge.

    Returns a sanitized authentication status. Raises ProviderError or
    TokenStoreError. Never creates a second token after 401/417.
    """
    from optionsbeta.market_data.rate_limit import Endpoint

    envelope = {
        "stop_requested": stop_requested,
        "deadline_utc_ns": deadline_utc_ns,
        "clock_utc_ns": clock_utc_ns,
    }
    if environment not in ALLOWED_ENVIRONMENTS:
        raise ProviderError(Failure.AUTHENTICATION)
    _guard(**envelope)
    token_store = default_token_store() if store is None else store
    if config_already_checked:
        needs_app = True
    else:
        needs_app = await _bounded_call(budgets, Endpoint.CONFIG, http.check_config, **envelope)
    if not needs_app:
        _guard(**envelope)
        return "session_verified_no_app_check"
    if not await _bounded_store(token_store.available, **envelope):
        raise TokenStoreError("token store is unavailable or locked")
    app_key = getenv("WEBULL_APP_KEY") or ""
    binding = app_key_binding(app_key)
    now_ms = _now_ms(clock_utc_ns)
    cached = await _bounded_store(lambda: token_store.load(environment=environment, binding=binding), **envelope)
    if cached is not None and (cached.environment != environment or cached.binding != binding):
        cached = None
    if cached is not None and not _expired(cached, now_ms=now_ms):
        try:
            checked = await _bounded_call(
                budgets, Endpoint.VERIFY, lambda: http.check_token(cached.token), **envelope
            )
        except ProviderError as exc:
            if _confirmed_revocation(exc):
                await _bounded_store(lambda: token_store.clear(environment=environment, binding=binding), **envelope)
            raise
        status = str(checked.get("status") or "")
        if status == "NORMAL":
            token = str(checked.get("token") or cached.token)
            expires = checked.get("expires_at")
            _guard(**envelope)
            http.set_token(token)
            await _bounded_store(
                lambda: token_store.save(
                    StoredToken(
                        token=token,
                        status="NORMAL",
                        expires_at_ms=None if expires is None else int(expires),
                        environment=environment,
                        binding=binding,
                    )
                ),
                **envelope,
            )
            _guard(**envelope)
            return "session_verified_reused"
        if status == "PENDING":
            return await _complete_challenge(
                http,
                budgets,
                pending=str(checked.get("token") or cached.token),
                environment=environment,
                binding=binding,
                store=token_store,
                notify=notify,
                stop_requested=stop_requested,
                timeout_s=_remaining_timeout_s(
                    timeout_s, deadline_utc_ns=deadline_utc_ns, clock_utc_ns=clock_utc_ns
                ),
                clock_utc_ns=clock_utc_ns,
                deadline_utc_ns=deadline_utc_ns,
            )
        if status not in DOCUMENTED_CREATE_STATUSES:
            raise ProviderError(Failure.AUTHENTICATION)
        await _bounded_store(lambda: token_store.clear(environment=environment, binding=binding), **envelope)
    elif cached is not None:
        await _bounded_store(lambda: token_store.clear(environment=environment, binding=binding), **envelope)

    created = await _bounded_call(budgets, Endpoint.LOGIN, http.create_token, **envelope)
    status = str(created.get("status") or "")
    token = str(created.get("token") or "")
    if not token:
        raise ProviderError(Failure.MALFORMED)
    if status == "NORMAL":
        expires = created.get("expires_at")
        _guard(**envelope)
        http.set_token(token)
        await _bounded_store(
            lambda: token_store.save(
                StoredToken(
                    token=token,
                    status="NORMAL",
                    expires_at_ms=None if expires is None else int(expires),
                    environment=environment,
                    binding=binding,
                )
            ),
            **envelope,
        )
        _guard(**envelope)
        return "session_verified"
    if status != "PENDING":
        raise ProviderError(Failure.AUTHENTICATION)
    return await _complete_challenge(
        http,
        budgets,
        pending=token,
        environment=environment,
        binding=binding,
        store=token_store,
        notify=notify,
        stop_requested=stop_requested,
        timeout_s=_remaining_timeout_s(timeout_s, deadline_utc_ns=deadline_utc_ns, clock_utc_ns=clock_utc_ns),
        clock_utc_ns=clock_utc_ns,
        deadline_utc_ns=deadline_utc_ns,
    )


async def _complete_challenge(
    http: Any,
    budgets: Any,
    *,
    pending: str,
    environment: str,
    binding: str,
    store: TokenStore,
    notify: Callable[[str], None] | None,
    stop_requested: Callable[[], str | None] | None,
    timeout_s: float,
    clock_utc_ns: Callable[[], int] | None = None,
    deadline_utc_ns: int | None = None,
) -> str:
    from functools import partial

    from optionsbeta.market_data.rate_limit import Endpoint

    envelope = {
        "stop_requested": stop_requested,
        "deadline_utc_ns": deadline_utc_ns,
        "clock_utc_ns": clock_utc_ns,
    }
    _notify_pending(notify)
    deadline = time.monotonic() + timeout_s
    current = pending
    remaining_checks = max(1, int(timeout_s // VERIFY_POLL_S) if timeout_s >= VERIFY_POLL_S else 1)
    try:
        async with asyncio.timeout(timeout_s):
            while time.monotonic() < deadline and remaining_checks > 0:
                remaining_checks -= 1
                _guard(**envelope)
                remaining = _remaining_s(deadline_utc_ns=deadline_utc_ns, clock_utc_ns=clock_utc_ns)
                sleep_s = VERIFY_POLL_S if remaining is None else min(VERIFY_POLL_S, remaining)
                await _bounded_await(lambda: budgets.sleep(sleep_s), **envelope)
                checked = await _bounded_call(
                    budgets, Endpoint.VERIFY, partial(http.check_token, current), **envelope
                )
                status = str(checked.get("status") or "")
                token = str(checked.get("token") or current)
                if status == "PENDING":
                    current = token
                    continue
                if status != "NORMAL":
                    await _bounded_store(lambda: store.clear(environment=environment, binding=binding), **envelope)
                    raise ProviderError(Failure.AUTHENTICATION)
                expires = checked.get("expires_at")
                _guard(**envelope)
                http.set_token(token)
                await _bounded_store(
                    lambda: store.save(
                        StoredToken(
                            token=token,
                            status="NORMAL",
                            expires_at_ms=None if expires is None else int(expires),
                            environment=environment,
                            binding=binding,
                        )
                    ),
                    **envelope,
                )
                _guard(**envelope)
                return "session_verified"
    except TimeoutError as exc:
        try:
            await _bounded_store(lambda: store.clear(environment=environment, binding=binding), **envelope)
        except ProviderError:
            pass
        raise ProviderError(Failure.TIMEOUT) from exc
    try:
        await _bounded_store(lambda: store.clear(environment=environment, binding=binding), **envelope)
    except ProviderError:
        pass
    raise ProviderError(Failure.TIMEOUT)


_ = TOKEN_STORE_VERSION
