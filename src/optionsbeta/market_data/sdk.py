"""Webull 3.1.3. Typed authentication and market-data requests only."""

import asyncio
import concurrent.futures
import math
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from enum import StrEnum
from typing import Protocol

from webull.core.exception.exceptions import ClientException, ServerException
from webull.core.http.initializer.config.bean.query_config_request import (
    GetConfigRequest,
)
from webull.core.http.initializer.token.bean.check_token_request import (
    CheckTokenRequest,
)
from webull.core.http.initializer.token.bean.create_token_request import (
    CreateTokenRequest,
)
from webull.core.request import ApiRequest
from webull.data.request.get_batch_historical_bars_request import (
    BatchHistoricalBarsRequest,
)
from webull.data.request.get_option_bars_request import GetOptionBarsRequest
from webull.data.request.get_option_contracts_request_v2 import (
    GetOptionContractsRequestV2,
)
from webull.data.request.get_option_snapshot_request import GetOptionSnapshotRequest
from webull.data.request.get_quotes_request import GetQuotesRequest
from webull.data.request.get_snapshot_request import GetSnapshotRequest

from optionsbeta.broker.webull_read_only import OPTIONS_SNAPSHOT_PATH

from .state import identity
from .webull_contracts import ContractRequest


class Failure(StrEnum):
    TIMEOUT = "timeout"
    NETWORK = "network"
    DENIED = "denied"
    AUTHENTICATION = "authentication_failed"
    ENTITLEMENT = "not_subscribed"
    THROTTLED = "throttled"
    UNAVAILABLE = "unavailable"
    MALFORMED = "malformed"
    OVERLOAD = "overload"
    UNSUPPORTED = "unsupported"
    SDK = "sdk"
    CANCELLED = "cancelled"
    INCOMPLETE = "incomplete"
    OBSOLETE = "obsolete"


ALLOWLISTED_AUTH_CATEGORIES = frozenset(
    {
        "VERIFY_FAILURE_EXCEED_LIMIT",
        "NO_AVAILABLE_DEVICE",
        "UNAUTHORIZED",
        "INVALID_TOKEN",
        "TOKEN_EXPIRED",
    }
)


class ProviderError(Exception):
    def __init__(
        self,
        kind: Failure,
        *,
        category: str | None = None,
        http_status: int | None = None,
    ):
        self.kind = kind
        self.category = category
        self.http_status = http_status
        super().__init__(kind.value)


def allowlisted_auth_category(code: object) -> str | None:
    if isinstance(code, str) and code in ALLOWLISTED_AUTH_CATEGORIES:
        return code
    return None


def status_failure(status: int) -> Failure:
    if status == 429:
        return Failure.THROTTLED
    if status in {401, 417}:
        return Failure.AUTHENTICATION
    if status == 403:
        return Failure.DENIED
    if status in (408, 504):
        return Failure.TIMEOUT
    return Failure.UNAVAILABLE if status >= 500 else Failure.SDK


def classify(error: Exception) -> Failure:
    if isinstance(error, ProviderError):
        return error.kind
    if isinstance(error, ServerException):
        if (
            error.get_http_status() == 403
            and error.get_error_code() == "MARKET_DATA_NOT_SUBSCRIBED"
        ):
            return Failure.ENTITLEMENT
        return status_failure(error.get_http_status() or 0)
    if isinstance(error, TimeoutError):
        return Failure.TIMEOUT
    if isinstance(error, (OSError, ClientException)):
        return Failure.NETWORK
    if isinstance(error, (ValueError, TypeError, KeyError)):
        return Failure.MALFORMED
    return Failure.SDK


class Response(Protocol):
    status_code: int

    def json(self, *, parse_float: type[Decimal]) -> object: ...
    def close(self) -> None: ...


class Client(Protocol):
    def set_token(self, token: str) -> None: ...
    def get_response(self, api_request: ApiRequest) -> Response: ...


def _token_payload(body: object) -> dict[str, object]:
    if (
        not isinstance(body, dict)
        or not isinstance(body.get("token"), str)
        or not body["token"]
        or not isinstance(body.get("status"), str)
    ):
        raise ProviderError(Failure.MALFORMED)
    expires = body.get("expires_at")
    if expires is not None and type(expires) is not int:
        try:
            expires = int(expires)
        except (TypeError, ValueError) as exc:
            raise ProviderError(Failure.MALFORMED) from exc
    return {"token": body["token"], "status": body["status"], "expires_at": expires}


def _provider_error_from(exc: Exception) -> ProviderError:
    if isinstance(exc, ProviderError):
        return exc
    if isinstance(exc, ServerException):
        status = exc.get_http_status()
        kind = classify(exc)
        return ProviderError(
            kind,
            category=allowlisted_auth_category(exc.get_error_code()),
            http_status=status,
        )
    return ProviderError(classify(exc))


def _read(client: Client, request: ApiRequest) -> object:
    try:
        response = client.get_response(request)
        try:
            if response.status_code != 200:
                raise ProviderError(
                    status_failure(response.status_code),
                    http_status=response.status_code,
                )
            return response.json(parse_float=Decimal)
        finally:
            response.close()
    except Exception as exc:
        error = _provider_error_from(exc)
    raise ProviderError(error.kind, category=error.category, http_status=error.http_status)


def stock_symbols(symbols: tuple[str, ...], category: str) -> None:
    if (
        category not in ("US_STOCK", "US_ETF")
        or not 1 <= len(symbols) <= 20
        or len(symbols) != len(set(symbols))
        or not all(map(identity, symbols))
    ):
        raise ValueError("invalid stock request")


class WebullHTTP:
    """No work queue. A timed-out call holds its slot until the worker really exits."""

    def __init__(self, client: Client, *, timeout: float = 5, workers: int = 3):
        if not math.isfinite(timeout) or timeout <= 0 or not 1 <= workers <= 4:
            raise ValueError("invalid HTTP limits")
        self._client = client
        self._timeout = timeout
        self._pool = ThreadPoolExecutor(max_workers=workers)
        self._workers = workers
        self._pending: set[asyncio.Future] = set()
        self._native: set[concurrent.futures.Future] = set()
        self._closed = False
        self._dispatch_guard = None

    def set_dispatch_guard(self, guard) -> None:
        """Optional admission check immediately before an SDK executor dispatch."""
        self._dispatch_guard = guard

    def pending_http(self) -> bool:
        finished = {item for item in self._native if item.done()}
        self._native.difference_update(finished)
        return bool(self._native)

    def _done(self, future: asyncio.Future) -> None:
        self._pending.discard(future)
        if not future.cancelled():
            future.exception()  # Observe failures even after cancellation/timeout.

    def _native_done(self, future: concurrent.futures.Future) -> None:
        self._native.discard(future)
        if not future.cancelled():
            future.exception()

    async def _send(self, request: ApiRequest) -> object:
        self.pending_http()
        if self._closed or len(self._native) >= self._workers:
            raise ProviderError(Failure.OVERLOAD)
        if self._dispatch_guard is not None:
            self._dispatch_guard()
        request.set_connect_timeout(self._timeout)
        request.set_read_timeout(self._timeout)
        native = self._pool.submit(_read, self._client, request)
        self._native.add(native)
        native.add_done_callback(self._native_done)
        future = asyncio.wrap_future(native)
        self._pending.add(future)
        future.add_done_callback(self._done)
        try:
            async with asyncio.timeout(self._timeout):
                return await asyncio.shield(future)
        except TimeoutError:
            raise ProviderError(Failure.TIMEOUT) from None

    async def close(self) -> None:
        self._closed = True
        self._pool.shutdown(wait=False, cancel_futures=True)
        deadline = asyncio.get_running_loop().time() + self._timeout
        while self.pending_http() and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.01)
        if self.pending_http():
            raise ProviderError(Failure.TIMEOUT)

    async def get_json(self, path: str, params: Mapping[str, str]) -> object:
        if (
            path != OPTIONS_SNAPSHOT_PATH
            or set(params) != {"symbols", "category"}
            or params["category"] != "US_OPTION"
        ):
            raise ValueError("unsupported query")
        symbols = params["symbols"].split(",")
        if (
            len(set(symbols)) != len(symbols)
            or len(symbols) > 20
            or not all(map(identity, symbols))
        ):
            raise ValueError("invalid options")
        request = GetOptionSnapshotRequest()
        request.set_symbols(symbols)
        request.set_category("US_OPTION")
        return await self._send(request)

    async def contracts(self, page: ContractRequest) -> object:
        if not identity(page.underlying_symbols):
            raise ValueError("one underlying per discovery request")
        request = GetOptionContractsRequestV2()
        request.set_category("US_OPTION")
        request.set_underlying_symbols(page.underlying_symbols)
        request.set_show_deliverables("true")
        request.set_pagination_key(page.pagination_key)
        return await self._send(request)

    async def stocks(self, symbols: tuple[str, ...], category: str) -> object:
        stock_symbols(symbols, category)
        request = GetSnapshotRequest()
        request.set_symbols(list(symbols))
        request.set_category(category)
        return await self._send(request)

    async def check_config(self) -> bool:
        body = await self._send(GetConfigRequest())
        if not isinstance(body, dict) or type(body.get("token_check_enabled")) is not bool:
            raise ProviderError(Failure.UNSUPPORTED)
        return body["token_check_enabled"]

    def set_token(self, token: str) -> None:
        self._client.set_token(token)

    async def create_token(self) -> dict[str, object]:
        return _token_payload(await self._send(CreateTokenRequest()))

    async def check_token(self, token: str) -> dict[str, object]:
        if not isinstance(token, str) or not token:
            raise ProviderError(Failure.MALFORMED)
        request = CheckTokenRequest()
        request.set_token(token)
        return _token_payload(await self._send(request))

    async def verify_session(self, pending: str | None = None) -> str | None:
        """SDK authentication only. Return a pending challenge to the probe in memory."""
        body = await (self.create_token() if pending is None else self.check_token(pending))
        if body.get("status") == "PENDING":
            return str(body["token"])
        if body.get("status") != "NORMAL":
            raise ProviderError(Failure.AUTHENTICATION)
        self._client.set_token(str(body["token"]))
        return None

    async def depth(self, symbol: str, category: str) -> object:
        stock_symbols((symbol,), category)
        request = GetQuotesRequest()
        request.set_symbol(symbol)
        request.set_category(category)
        request.set_depth("1")
        request.set_overnight_required("false")
        return await self._send(request)

    async def stock_bars(self, symbol: str, category: str) -> object:
        """Read-only stock batch query. Explicit JSON false is dropped by the SDK setter."""
        stock_symbols((symbol,), category)
        request = BatchHistoricalBarsRequest()
        request.set_symbols([symbol])
        request.set_category(category)
        request.set_timespan("M1")
        request.set_count(390)
        request.set_adjust_type("NO_ADJ")
        request.set_trading_sessions(["RTH"])
        request.add_body_params("real_time_required", False)
        return await self._send(request)

    async def history(self, symbol: str) -> object:
        if not identity(symbol):
            raise ValueError("invalid symbol")
        request = GetOptionBarsRequest()
        request.set_symbols(symbol)
        request.set_category("US_OPTION")
        request.set_timespan("M1")
        request.set_count("200")
        return await self._send(request)
