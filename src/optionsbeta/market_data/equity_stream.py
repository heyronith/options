"""Event-loop session owner. Each serial reconnect requires fresh stock books."""

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from typing import Protocol

from optionsbeta.core.schemas import UnderlyingQuote

from .sdk import Failure, ProviderError
from .state import Observation
from .stream_lifecycle import Gap, StreamLifecycle, StreamStatus


class EquityTransport(Protocol):
    async def connect(self) -> None: ...
    async def subscribe(self, symbols: Sequence[str]) -> None: ...
    async def receive(self) -> Observation: ...
    async def close(self) -> None: ...


class EquityStream:
    def __init__(
        self,
        transport: EquityTransport,
        symbols: Sequence[str],
        *,
        capacity: int,
        recover: Callable[[Sequence[str]], Awaitable[dict[str, str]]],
        invalidate: Callable[[], None],
        now_ns: Callable[[], int],
        consume: Callable[[Observation], bool] | None = None,
        max_age_ns: int = 2_000_000_000,
        timeout: float = 20,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        backoff_initial: float = 1,
        backoff_max: float = 30,
        monotonic: Callable[[], float] = time.monotonic,
        stable_seconds: float = 60,
    ) -> None:
        if capacity < 1 or not symbols or len(set(symbols)) != len(symbols):
            raise ValueError("invalid stream configuration")
        if (
            min(max_age_ns, timeout, stable_seconds, backoff_initial) <= 0
            or backoff_max < backoff_initial
        ):
            raise ValueError("invalid backoff or deadline")
        self.transport, self.symbols = transport, tuple(symbols)
        self.queue: asyncio.Queue[Observation] = asyncio.Queue(capacity)
        self.recover, self.invalidate, self.now_ns, self.sleep = recover, invalidate, now_ns, sleep
        self.initial, self.maximum = backoff_initial, backoff_max
        self.monotonic, self.stable_seconds = monotonic, stable_seconds
        self.consume, self.max_age_ns, self.timeout = consume, max_age_ns, timeout
        self.lifecycle = StreamLifecycle()
        self.gaps: deque[Gap] = deque(maxlen=128)
        self.generation = 0
        self.failure: Failure | None = None
        self.overflows = 0

    @property
    def ready(self) -> bool:
        return self.lifecycle.status == StreamStatus.READY and getattr(
            self.transport, "healthy", True
        )

    async def run(self) -> None:
        delay = self.initial
        while True:
            ready_at: float | None = None
            self.generation += 1
            try:
                async with asyncio.timeout(self.timeout):
                    await self.transport.connect()
                    self.lifecycle.connected()
                    await self.transport.subscribe(self.symbols)
                    self.lifecycle.acknowledged()
                    ids = await self.recover(self.symbols)
                    if (
                        set(ids) != set(self.symbols)
                        or len(set(ids.values())) != len(ids)
                        or not getattr(self.transport, "healthy", True)
                    ):
                        raise ProviderError(Failure.MALFORMED)
                    self.lifecycle.snapshot_received()
                seen: dict[str, int] = {}
                deadlines = dict.fromkeys(self.symbols, self.monotonic() + self.timeout)
                while True:
                    remaining = min(deadlines.values()) - self.monotonic()
                    if remaining <= 0:
                        raise TimeoutError
                    async with asyncio.timeout(remaining):
                        item = await self.transport.receive()
                    q = item.quote
                    now = self.now_ns()
                    if (
                        not isinstance(q, UnderlyingQuote)
                        or q.symbol not in ids
                        or ids[q.symbol] != item.provider_id
                        or not q.timestamp_ns <= item.received_ns <= now
                        or now - q.timestamp_ns > self.max_age_ns
                        or not all((q.ask, q.bid, q.ask_size, q.bid_size))
                    ):
                        raise ProviderError(Failure.MALFORMED)
                    if self.consume:
                        if not self.consume(item):
                            continue
                    else:
                        try:
                            self.queue.put_nowait(item)
                        except asyncio.QueueFull:
                            self.overflows += 1
                            raise ProviderError(Failure.OVERLOAD) from None
                    if q.timestamp_ns > seen.get(q.symbol, 0):
                        deadlines[q.symbol] = self.monotonic() + self.timeout
                        seen[q.symbol] = q.timestamp_ns
                    if (
                        ready_at is None
                        and len(seen) == len(ids)
                        and now - min(seen.values()) <= self.max_age_ns
                    ):
                        self.lifecycle.recovered(now)
                        if self.lifecycle.gap:
                            self.gaps.append(self.lifecycle.gap)
                        self.failure = None
                        ready_at = self.monotonic()
            except (ConnectionError, TimeoutError, ProviderError) as exc:
                self.failure = (
                    exc.kind
                    if isinstance(exc, ProviderError)
                    else (Failure.TIMEOUT if isinstance(exc, TimeoutError) else Failure.NETWORK)
                )
                if ready_at is not None and self.monotonic() - ready_at >= self.stable_seconds:
                    delay = self.initial
            finally:
                self.lifecycle.disconnected(self.now_ns())
                self.invalidate()
                while not self.queue.empty():
                    self.queue.get_nowait()
                async with asyncio.timeout(self.timeout + 1):
                    await self.transport.close()
            await self.sleep(delay)
            delay = min(delay * 2, self.maximum)
