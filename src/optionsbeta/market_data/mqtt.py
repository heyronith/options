"""One SDK loop per connection. No default SDK reconnect or file logging."""

import asyncio
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from functools import partial
from typing import Protocol

from webull.data.quotes.subscribe.quote_result import QuoteResult

from .sdk import Failure, ProviderError, classify, stock_symbols
from .state import Observation
from .webull_stream import decode_quote


class StreamingClient(Protocol):
    on_connect_success: Callable
    on_subscribe_success: Callable
    on_quotes_message: Callable
    on_disconnect: Callable

    def connect_and_loop_forever(self, *, logger_enable: bool) -> None: ...
    def subscribe(self, symbols: list[str], category: str, sub_types: list[str]) -> None: ...
    def disconnect(self) -> object: ...


class _Bridge:
    """Bound pressure before crossing threads. At most one pending loop notification."""

    def __init__(self, capacity: int, now: Callable[[], int]):
        self.loop = asyncio.get_running_loop()
        self.lock = threading.Lock()
        self.now = now
        self.inbox: deque[Observation] = deque(maxlen=capacity)
        self.changed = asyncio.Event()
        self.pending = self.connected = self.ack = self.closed = False
        self.failure: Failure | None = None
        self.peak = 0
        self.reason: str | None = None
        self.notices = 0

    def _notify(self) -> None:
        with self.lock:
            self.pending = False
        self.changed.set()

    def _signal(self) -> None:
        if not self.pending and not self.closed:
            self.pending = True
            self.loop.call_soon_threadsafe(self._notify)

    def fail(self, reason: Failure) -> None:
        with self.lock:
            self.failure = self.failure or reason
            self._signal()

    def connect(self, *_: object) -> None:
        with self.lock:
            if self.connected:
                self.failure = Failure.NETWORK
            self.connected = True
            self._signal()

    def subscribed(self, *_: object) -> None:
        with self.lock:
            self.ack = True
            self._signal()

    def message(self, client: StreamingClient, topic: str, payload: QuoteResult | dict) -> None:
        try:
            if topic == "notice" and isinstance(payload, dict):
                # 3.1.3 NoticeDecoder distinguishes status (1001) and preemption (1002).
                self.notices += 1
                kind = str(payload.get("type"))
                if kind == "1002":
                    self.reason = "preemption"
                    self.fail(Failure.DENIED)
                    return
                if kind == "1001" and str(payload.get("drop")) == "0":
                    return
                self.reason = "drop_or_unknown_notice"
                self.fail(Failure.MALFORMED)
                return
            if topic != "quote" or not isinstance(payload, QuoteResult):
                self.reason = "unexpected_topic"
                self.fail(Failure.MALFORMED)
                return
            item = decode_quote(payload, self.now())
        except Exception:
            self.reason = "decode"
            if isinstance(payload, QuoteResult):
                if not payload.basic.instrument_id or not payload.basic.symbol:
                    self.reason = "identity"
                elif not payload.bids or not payload.asks:
                    self.reason = "one_sided"
                elif payload.basic.timestamp * 1_000_000 > self.now():
                    self.reason = "future"
                elif any(not x.size.isdigit() for x in (*payload.bids, *payload.asks)):
                    self.reason = "size_format"
                else:
                    self.reason = "invalid_levels"
            self.fail(Failure.MALFORMED)
            return
        with self.lock:
            if self.closed or self.failure:
                return
            if len(self.inbox) == self.inbox.maxlen:
                self.failure = Failure.OVERLOAD
            else:
                self.inbox.append(item)
                self.peak = max(self.peak, len(self.inbox))
            self._signal()

    def check(self) -> None:
        if self.failure or self.closed:
            raise ProviderError(self.failure or Failure.NETWORK)

    async def wait(self, *, connecting: bool = False) -> Observation | None:
        while True:
            self.changed.clear()
            with self.lock:
                self.check()
                if connecting and self.connected:
                    return None
                if not connecting and self.inbox:
                    return self.inbox.popleft()
            await self.changed.wait()


type SubscribeCall = Callable[[], Awaitable[None]]
type Admission = Callable[[SubscribeCall], Awaitable[None]]


class MQTT:
    def __init__(
        self,
        factory: Callable[[], StreamingClient],
        categories: dict[str, str],
        *,
        capacity: int,
        admit: Admission,
        now: Callable[[], int] = time.time_ns,
        timeout: float = 20,
    ):
        if capacity <= 0 or timeout <= 0 or not categories:
            raise ValueError("invalid MQTT limits")
        self.factory, self.categories = factory, dict(categories)
        self.capacity, self.admit, self.now, self.timeout = capacity, admit, now, timeout
        self._bridge: _Bridge | None = None
        self._client: StreamingClient | None = None
        self._thread: threading.Thread | None = None
        self._operation: asyncio.Task | None = None
        self.peak = self.overflows = 0

    def request_reconnect(self) -> None:
        """Revoke the current generation and wake its owner to close the socket."""
        bridge = self._bridge
        if not self.healthy or not bridge:
            raise ProviderError(Failure.NETWORK)
        bridge.fail(Failure.NETWORK)

    def diagnostics(self) -> dict:
        b = self._bridge
        return {"notices": b.notices, "peak": b.peak, "reason": b.reason} if b else {}

    @property
    def healthy(self) -> bool:
        b = self._bridge
        return bool(b and b.ack and not b.failure and not b.closed)

    def _run(self, b: _Bridge) -> None:
        try:
            client = self.factory()
            client.on_connect_success = b.connect
            client.on_subscribe_success = b.subscribed
            client.on_quotes_message = b.message
            client.on_disconnect = lambda *_: b.fail(Failure.NETWORK)
            with b.lock:
                if b.closed:
                    return
                self._client = client
            client.connect_and_loop_forever(logger_enable=False)
        except Exception as exc:
            b.fail(classify(exc))
        finally:
            b.fail(Failure.NETWORK)

    async def connect(self) -> None:
        if self._bridge is not None:
            raise RuntimeError("previous MQTT loop not closed")
        b = self._bridge = _Bridge(self.capacity, self.now)
        self._thread = threading.Thread(target=self._run, args=(b,), daemon=True)
        self._thread.start()
        async with asyncio.timeout(self.timeout):
            await b.wait(connecting=True)

    async def _subscribe(self, symbols: list[str], category: str) -> None:
        client, b = self._client, self._bridge
        if not client or not b:
            raise ProviderError(Failure.NETWORK)
        b.check()
        b.ack = False
        self._operation = asyncio.create_task(
            asyncio.to_thread(client.subscribe, symbols, category, ["QUOTE"])
        )
        try:
            async with asyncio.timeout(self.timeout):
                await asyncio.shield(self._operation)
        except Exception as exc:
            raise ProviderError(classify(exc)) from None
        b.check()
        if not b.ack:
            raise ProviderError(Failure.DENIED)

    async def subscribe(self, symbols: Sequence[str]) -> None:
        for category in sorted({self.categories[s] for s in symbols}):
            group = [s for s in symbols if self.categories[s] == category]
            for start in range(0, len(group), 20):
                batch = group[start : start + 20]
                stock_symbols(tuple(batch), category)
                await self.admit(partial(self._subscribe, batch, category))

    async def receive(self) -> Observation:
        if self._bridge is None:
            raise ProviderError(Failure.NETWORK)
        item = await self._bridge.wait()
        assert item is not None
        return item

    async def close(self) -> None:
        b, thread = self._bridge, self._thread
        if not b or not thread:
            return
        with b.lock:
            b.closed = True
            b.inbox.clear()
            self.peak = max(self.peak, b.peak)
            self.overflows += int(b.failure == Failure.OVERLOAD)
        b.changed.set()
        try:
            async with asyncio.timeout(self.timeout):
                if self._client:
                    await asyncio.to_thread(self._client.disconnect)
                await asyncio.to_thread(thread.join, self.timeout)
                if thread.is_alive():
                    raise TimeoutError
                if self._operation:
                    # The subscribe caller handles its error. Drain outstanding work.
                    await asyncio.gather(self._operation, return_exceptions=True)
        except Exception as exc:
            raise ProviderError(classify(exc)) from None
        self._bridge = self._thread = self._client = self._operation = None
