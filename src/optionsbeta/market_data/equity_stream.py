"""Event-loop session owner. Each serial reconnect requires fresh stock books."""

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from typing import Protocol

from optionsbeta.core.schemas import UnderlyingQuote

from .diagnostics import Journal, RejectedBook
from .sdk import Failure, ProviderError
from .state import Observation
from .stream_lifecycle import Gap, StreamLifecycle, StreamStatus


class EquityTransport(Protocol):
    async def connect(self) -> None: ...
    async def subscribe(self, symbols: Sequence[str]) -> None: ...
    async def receive(self) -> Observation | RejectedBook: ...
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
        reject: Callable[[str, int, str], None] | None = None,
        max_age_ns: int = 2_000_000_000,
        max_clock_uncertainty_ns: int = 150_000_000,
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
            or max_clock_uncertainty_ns < 0
        ):
            raise ValueError("invalid backoff or deadline")
        self.transport, self.symbols = transport, tuple(symbols)
        self.queue: asyncio.Queue[Observation] = asyncio.Queue(capacity)
        self.recover, self.invalidate, self.now_ns, self.sleep = recover, invalidate, now_ns, sleep
        self.initial, self.maximum = backoff_initial, backoff_max
        self.monotonic, self.stable_seconds = monotonic, stable_seconds
        self.consume, self.max_age_ns, self.timeout = consume, max_age_ns, timeout
        self.max_clock_uncertainty_ns = max_clock_uncertainty_ns
        self.lifecycle = StreamLifecycle()
        self.gaps: deque[Gap] = deque(maxlen=128)
        self.generation = 0
        self.failure: Failure | None = None
        self.overflows = 0
        self.journal = getattr(transport, "journal", Journal())
        self.reject = reject

    @property
    def connected(self) -> bool:
        return self.lifecycle.status in (StreamStatus.WARMING, StreamStatus.READY) and getattr(
            self.transport, "healthy", True
        )

    def blocked(self, symbol: str) -> bool:
        return bool(getattr(self.transport, "blocked", lambda _: False)(symbol))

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
            trace = self.journal.begin(self.generation, self.now_ns())
            stage = "connect"
            try:
                async with asyncio.timeout(self.timeout):
                    await self.transport.connect()
                    trace.mark("connect", self.now_ns())
                    self.lifecycle.connected()
                    stage = "subscribe"
                    await self.transport.subscribe(self.symbols)
                    trace.mark("subscribe", self.now_ns())
                    self.lifecycle.acknowledged()
                    stage = "recovery"
                    ids = await self.recover(self.symbols)
                    if set(ids) != set(self.symbols) or len(set(ids.values())) != len(ids):
                        trace.hit("recover_identity")
                        raise ProviderError(Failure.MALFORMED)
                    if not getattr(self.transport, "healthy", True):
                        raise ProviderError(Failure.NETWORK)
                    self.lifecycle.snapshot_received()
                    trace.mark("warming", self.now_ns())
                seen: dict[str, int] = {}
                warm_deadline = self.monotonic() + self.timeout
                while True:
                    stage = "receive"
                    wait = self.timeout
                    if ready_at is None:
                        wait = min(wait, warm_deadline - self.monotonic())
                        if wait <= 0:
                            raise TimeoutError
                    async with asyncio.timeout(wait):
                        item = await self.transport.receive()
                    now = self.now_ns()
                    stage = "consume"
                    issue = None
                    if isinstance(item, RejectedBook):
                        symbol, stamp, issue = item.symbol, item.timestamp_ns, item.reason
                    else:
                        q = item.quote
                        if not isinstance(q, UnderlyingQuote):
                            trace.hit("wrong_type")
                            raise ProviderError(Failure.MALFORMED)
                        symbol, stamp = q.symbol, q.timestamp_ns
                        if not all((q.ask, q.bid, q.ask_size, q.bid_size)):
                            issue = "incomplete"
                    if symbol not in ids or ids[symbol] != item.provider_id:
                        trace.hit("unknown_symbol" if symbol not in ids else "identity_mismatch")
                        raise ProviderError(Failure.MALFORMED)
                    trace.observe(item.received_ns - stamp, now - item.received_ns)
                    if item.received_ns > now:
                        issue = "receipt_clock"
                    elif stamp > item.received_ns + self.max_clock_uncertainty_ns:
                        issue = "future"
                    elif now - stamp > self.max_age_ns:
                        issue = "stale"
                    if issue:
                        trace.hit(issue)
                        if not self.reject:
                            # Raw queue consumers lack a per-symbol revocation interface.
                            raise ProviderError(Failure.MALFORMED)
                        self.reject(symbol, stamp, issue)
                        if isinstance(item, RejectedBook) and hasattr(self.transport, "handled"):
                            self.transport.handled(item)
                        seen.pop(symbol, None)
                        continue
                    assert isinstance(item, Observation)
                    if self.consume:
                        if not self.consume(item):
                            continue
                    else:
                        try:
                            self.queue.put_nowait(item)
                        except asyncio.QueueFull:
                            trace.hit("overflow")
                            self.overflows += 1
                            raise ProviderError(Failure.OVERLOAD) from None
                    seen[symbol] = stamp
                    if (
                        ready_at is None
                        and len(seen) == len(ids)
                        and now - min(seen.values()) <= self.max_age_ns
                    ):
                        self.lifecycle.recovered(now)
                        trace.mark("ready", now)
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
                trace.hit(self.failure.value)
                if self.failure == Failure.TIMEOUT:
                    trace.hit(
                        {
                            "connect": "connect_timeout",
                            "subscribe": "subscribe_timeout",
                            "recovery": "recovery_timeout",
                        }.get(stage, "watchdog")
                    )
                trace.mark(stage, self.now_ns(), failed=True)
                if ready_at is not None and self.monotonic() - ready_at >= self.stable_seconds:
                    delay = self.initial
            except asyncio.CancelledError:
                trace.hit("cancelled")
                raise
            except Exception:
                trace.mark(stage, self.now_ns(), failed=True)
                trace.hit("unexpected")
                raise
            finally:
                trace.mark("invalidated", self.now_ns())
                trace.hit("invalidated")
                self.lifecycle.disconnected(self.now_ns())
                self.invalidate()
                while not self.queue.empty():
                    self.queue.get_nowait()
                try:
                    async with asyncio.timeout(self.timeout + 1):
                        await self.transport.close()
                except Exception:
                    trace.hit("cleanup_error")
                    raise
                trace.mark("closed", self.now_ns())
            await self.sleep(delay)
            delay = min(delay * 2, self.maximum)
