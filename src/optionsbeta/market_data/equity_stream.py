"""Offline-testable equity stream session and bounded event delivery."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence
from typing import Protocol

from optionsbeta.core.schemas import UnderlyingQuote
from optionsbeta.market_data.stream_lifecycle import StreamLifecycle


class EquityTransport(Protocol):
    async def connect(self) -> None: ...
    async def subscribe(self, symbols: Sequence[str]) -> None: ...
    async def receive(self) -> UnderlyingQuote: ...
    async def close(self) -> None: ...


class StreamOverflow(RuntimeError):
    """The consumer fell behind; cached data must be invalidated."""


class EquityStream:
    def __init__(self, transport: EquityTransport, symbols: Sequence[str], *, capacity: int,
                 recover: Callable[[Sequence[str]], Awaitable[None]],
                 invalidate: Callable[[], None], now_ns: Callable[[], int],
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 backoff_initial: float = 1, backoff_max: float = 30,
                 monotonic: Callable[[], float] = time.monotonic,
                 stable_seconds: float = 60) -> None:
        if capacity < 1 or not symbols or len(set(symbols)) != len(symbols):
            raise ValueError("invalid stream configuration")
        if backoff_initial <= 0 or backoff_max < backoff_initial or stable_seconds <= 0:
            raise ValueError("invalid backoff")
        self.transport, self.symbols = transport, tuple(symbols)
        self.queue: asyncio.Queue[UnderlyingQuote] = asyncio.Queue(capacity)
        self.recover, self.invalidate, self.now_ns, self.sleep = recover, invalidate, now_ns, sleep
        self.initial, self.maximum = backoff_initial, backoff_max
        self.monotonic, self.stable_seconds = monotonic, stable_seconds
        self.lifecycle = StreamLifecycle()

    async def run(self) -> None:
        delay = self.initial
        while True:
            ready_at: float | None = None
            try:
                await self.transport.connect()
                self.lifecycle.connected()
                await self.transport.subscribe(self.symbols)
                await self.recover(self.symbols)
                self.lifecycle.recovered(self.now_ns())
                ready_at = self.monotonic()
                while True:
                    quote = await self.transport.receive()
                    if quote.symbol not in self.symbols:
                        raise ValueError("unsubscribed symbol")
                    try:
                        self.queue.put_nowait(quote)
                    except asyncio.QueueFull:
                        raise StreamOverflow("equity stream queue overflow") from None
            except asyncio.CancelledError:
                raise
            except (ConnectionError, TimeoutError, StreamOverflow):
                if ready_at is not None and self.monotonic() - ready_at >= self.stable_seconds:
                    delay = self.initial
                self.invalidate()
                self.lifecycle.disconnected(self.now_ns())
                while not self.queue.empty():
                    self.queue.get_nowait()
                await self.transport.close()
                await self.sleep(delay)
                delay = min(delay * 2, self.maximum)
            finally:
                if asyncio.current_task() and asyncio.current_task().cancelling():
                    self.invalidate()
                    self.lifecycle.disconnected(self.now_ns())
                    while not self.queue.empty():
                        self.queue.get_nowait()
                    await self.transport.close()
