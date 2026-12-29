"""Conservative monotonic rolling-window request budget."""

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from decimal import ROUND_FLOOR, Decimal
from enum import StrEnum

from optionsbeta.broker.webull_read_only import IncompleteSnapshotBatchError
from optionsbeta.core.clock import Clock

from .sdk import Failure, ProviderError, classify


class RollingRateLimit:
    """Admission is synchronous and must be called by one event-loop owner.

    Reserve before starting a request; failures still consume the budget.
    A process restart must wait a full window before issuing requests because
    this in-memory limiter cannot know the provider's previous window.
    """

    def __init__(self, limit: int, window_ns: int, headroom: Decimal, *, start_ns: int):
        if limit <= 0 or window_ns <= 0 or not Decimal(0) <= headroom < Decimal(1):
            raise ValueError("invalid rate limit")
        self.capacity = int(
            (Decimal(limit) * (1 - headroom)).to_integral_value(rounding=ROUND_FLOOR)
        )
        if self.capacity < 1:
            raise ValueError("headroom leaves no capacity")
        self.window_ns = window_ns
        self._last_ns = start_ns
        self._requests: deque[int] = deque([start_ns] * self.capacity)

    def reserve(self, now_ns: int) -> int:
        """Return zero when admitted, else nanoseconds until another attempt."""
        if now_ns < self._last_ns:
            raise ValueError("monotonic time moved backwards")
        self._last_ns = now_ns
        while self._requests and self._requests[0] + self.window_ns <= now_ns:
            self._requests.popleft()
        if len(self._requests) >= self.capacity:
            return self._requests[0] + self.window_ns - now_ns
        self._requests.append(now_ns)
        return 0


class Endpoint(StrEnum):
    DEPTH = "depth"
    STOCKS = "stocks"
    OPTIONS = "options"
    CONTRACTS = "contracts"
    BARS = "bars"
    STOCK_BARS = "stock_bars"
    SUBSCRIBE = "subscribe"
    CONFIG = "config"
    LOGIN = "login"
    VERIFY = "verify"


SECOND = 1_000_000_000
WINDOW = 60 * SECOND


@dataclass(frozen=True, slots=True)
class Attempt:
    endpoint: Endpoint
    started_ns: int
    wait_ns: int
    latency_ns: int
    failure: Failure | None


class Budgets:
    """One instance per app/environment shared by all ingestion tasks.

    Each attempt spends a slot. No implicit retries. Start the stream only after
    warmup, so the initial conservative window cannot expire its handshake.
    """

    def __init__(
        self,
        clock: Clock,
        *,
        environment: str = "sandbox",
        headroom: Decimal = Decimal("0.2"),
        timeout: float = 6,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        if environment not in {"sandbox", "production"} or not 0 < timeout <= 60:
            raise ValueError("invalid endpoint policy")
        self.clock, self.sleep, self.timeout = clock, sleep, timeout
        start = clock.monotonic_ns()
        self.ready_at = start + WINDOW
        self.limits = {}
        for endpoint in Endpoint:
            # Use the lower published subscribe row. Config is an internal
            # conservative ceiling, not a claim about a published quota.
            limit = 300 if environment == "production" else 30
            if endpoint in (Endpoint.CONTRACTS, Endpoint.SUBSCRIBE):
                limit = min(limit, 60)
            if endpoint == Endpoint.CONFIG:
                limit = 6
            window = WINDOW
            if endpoint in (Endpoint.LOGIN, Endpoint.VERIFY):
                limit, window = 10, 10 * SECOND
            self.limits[endpoint] = RollingRateLimit(limit, window, headroom, start_ns=start)
        option_cap = self.limits[Endpoint.OPTIONS].capacity
        self.spacing_ns = (WINDOW + option_cap - 1) // option_cap
        self.blocked: dict[Endpoint, int] = {}
        self.history: deque[Attempt] = deque(maxlen=768)
        self.waits = 0

    async def warmup(self) -> None:
        wait = self.ready_at - self.clock.monotonic_ns()
        if wait > 0:
            await self.sleep(wait / SECOND)

    async def call[T](self, endpoint: Endpoint, operation: Callable[[], Awaitable[T]]) -> T:
        before = self.clock.monotonic_ns()
        while True:
            start = self.clock.monotonic_ns()
            wait = self.blocked.get(endpoint, 0) - start
            if wait <= 0:
                wait = self.limits[endpoint].reserve(start)
            if not wait:
                break
            self.waits += 1
            await self.sleep(wait / SECOND)
        if endpoint == Endpoint.OPTIONS:
            # Anchor to the actual admission. Idle time never accumulates burst credits.
            self.blocked[endpoint] = start + self.spacing_ns
        failure = None
        try:
            async with asyncio.timeout(self.timeout):
                return await operation()
        except asyncio.CancelledError:
            failure = Failure.CANCELLED
            raise
        except IncompleteSnapshotBatchError:
            failure = Failure.INCOMPLETE
            raise
        except (ProviderError, OSError, ValueError) as exc:
            failure = classify(exc)
            if failure == Failure.THROTTLED:
                self.blocked[endpoint] = self.clock.monotonic_ns() + WINDOW
            if isinstance(exc, ProviderError):
                raise ProviderError(
                    failure, category=exc.category, http_status=exc.http_status
                ) from None
            raise ProviderError(failure) from None
        except Exception:
            failure = Failure.SDK
            raise
        finally:
            latency = self.clock.monotonic_ns() - start
            self.history.append(Attempt(endpoint, start, start - before, latency, failure))
