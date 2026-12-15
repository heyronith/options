"""One SDK loop per connection. No default SDK reconnect or file logging."""

import asyncio
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from functools import partial
from typing import Protocol

from webull.data.quotes.subscribe.quote_result import QuoteResult

from .diagnostics import Generation, Journal, RejectedBook
from .sdk import Failure, ProviderError, classify, stock_symbols
from .state import Observation, identity
from .temporal import DEFAULT_TEMPORAL
from .webull_stream import decode_quote, timestamp_ns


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

    def __init__(
        self,
        capacity: int,
        now: Callable[[], int],
        mono: Callable[[], int],
        trace: Generation | None = None,
        *,
        max_clock_uncertainty_ns: int = DEFAULT_TEMPORAL.max_clock_uncertainty_ns,
    ):
        self.trace = trace or Journal().current
        self.pending_bad: dict[str, RejectedBook] = {}
        self.loop = asyncio.get_running_loop()
        self.lock = threading.Lock()
        self.now = now
        self.mono = mono
        self.max_clock_uncertainty_ns = max_clock_uncertainty_ns
        self.inbox: deque[Observation | RejectedBook] = deque(maxlen=capacity)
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

    def fail(self, reason: Failure, code: str = "disconnected") -> None:
        with self.lock:
            if self.closed or self.failure:
                return
            self.trace.hit(code)
            self.reason = code
            self.failure = self.failure or reason
            self._signal()

    def connect(self, *_: object) -> None:
        with self.lock:
            if self.connected:
                self.trace.hit("connect_duplicate")
                self.failure = Failure.NETWORK
            self.connected = True
            self._signal()

    def subscribed(self, *_: object) -> None:
        with self.lock:
            self.ack = True
            self._signal()

    def message(self, client: StreamingClient, topic: str, payload: QuoteResult | dict) -> None:
        try:
            if self.closed or self.failure:
                self.trace.hit("closed_callback")
                return
            if topic == "notice":
                self.notices += 1
                if isinstance(payload, dict):
                    if str(payload.get("type")) == "1002":
                        self.fail(Failure.DENIED, "preemption")
                        return
                    if str(payload.get("type")) == "1001":
                        drops = str(payload.get("drop"))
                        if 0 < len(drops) <= 10 and drops.isascii() and drops.isdigit():
                            self.trace.hit("status")
                            if int(drops):
                                self.trace.hit("reported_drops", int(drops))
                                self.fail(Failure.MALFORMED, "drops")
                            return
                self.fail(Failure.MALFORMED, "invalid_notice")
                return
            if topic != "quote" or not isinstance(payload, QuoteResult):
                self.fail(Failure.MALFORMED, "unexpected_topic")
                return
            now = self.now()
            mono = self.mono()
            basic = payload.basic
            if not identity(basic.instrument_id) or not identity(basic.symbol):
                self.fail(Failure.MALFORMED, "missing_identity")
                return
            try:
                stamp = timestamp_ns(basic.timestamp)
            except ValueError:
                self.fail(Failure.MALFORMED, "invalid_timestamp")
                return
            try:
                item = decode_quote(
                    payload,
                    now,
                    received_mono_ns=mono,
                    max_clock_uncertainty_ns=self.max_clock_uncertainty_ns,
                )
            except ValueError:
                levels = (*payload.bids, *payload.asks)
                if stamp > now + self.max_clock_uncertainty_ns:
                    reason = "future"
                elif not payload.bids or not payload.asks:
                    reason = "one_sided"
                elif any(not x.size.isascii() or not x.size.isdigit() for x in levels):
                    reason = "size_format"
                elif any(int(x.size) <= 0 for x in levels):
                    reason = "zero_size"
                elif any(not x.price.is_finite() or x.price <= 0 for x in levels):
                    reason = "invalid_price"
                elif max(x.price for x in payload.bids) > min(x.price for x in payload.asks):
                    reason = "crossed"
                else:
                    self.fail(Failure.MALFORMED, "decode")
                    return
                item = RejectedBook(basic.symbol, basic.instrument_id, stamp, now, reason)
        except Exception:
            self.fail(Failure.MALFORMED, "callback_failure")
            return
        with self.lock:
            if self.closed or self.failure:
                return
            if len(self.inbox) == self.inbox.maxlen:
                self.trace.hit("overflow")
                self.failure = Failure.OVERLOAD
            else:
                if isinstance(item, RejectedBook):
                    self.pending_bad[item.symbol] = item
                self.inbox.append(item)
                self.peak = max(self.peak, len(self.inbox))
            self._signal()

    def check(self) -> None:
        if self.failure or self.closed:
            raise ProviderError(self.failure or Failure.NETWORK)

    async def wait(self, *, connecting: bool = False) -> Observation | RejectedBook | None:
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
        mono: Callable[[], int] = time.monotonic_ns,
        timeout: float = 20,
        max_clock_uncertainty_ns: int = DEFAULT_TEMPORAL.max_clock_uncertainty_ns,
    ):
        if capacity <= 0 or timeout <= 0 or not categories:
            raise ValueError("invalid MQTT limits")
        if max_clock_uncertainty_ns < 0:
            raise ValueError("negative clock uncertainty")
        self.factory, self.categories = factory, dict(categories)
        self.max_clock_uncertainty_ns = max_clock_uncertainty_ns
        self.capacity, self.admit, self.now, self.mono, self.timeout = (
            capacity,
            admit,
            now,
            mono,
            timeout,
        )
        self._bridge: _Bridge | None = None
        self._client: StreamingClient | None = None
        self._thread: threading.Thread | None = None
        self._operation: asyncio.Task | None = None
        self.peak = self.overflows = 0
        self.journal = Journal()

    def blocked(self, symbol: str) -> bool:
        b = self._bridge
        if b is None:
            return True
        with b.lock:
            return symbol in b.pending_bad

    def handled(self, item: RejectedBook) -> None:
        b = self._bridge
        if b:
            with b.lock:
                if b.pending_bad.get(item.symbol) is item:
                    del b.pending_bad[item.symbol]

    def request_reconnect(self) -> None:
        """Revoke the current generation and wake its owner to close the socket."""
        bridge = self._bridge
        if not self.healthy or not bridge:
            raise ProviderError(Failure.NETWORK)
        bridge.fail(Failure.NETWORK, "controlled")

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
            b.fail(
                classify(exc),
                "decode" if isinstance(exc, (ValueError, UnicodeError)) else "loop_exception",
            )
        finally:
            b.fail(Failure.NETWORK, "loop_exit")

    async def connect(self) -> None:
        if self._bridge is not None:
            raise RuntimeError("previous MQTT loop not closed")
        b = self._bridge = _Bridge(
            self.capacity,
            self.now,
            self.mono,
            self.journal.current,
            max_clock_uncertainty_ns=self.max_clock_uncertainty_ns,
        )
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
            b.trace.hit("subscribe_exception")
            raise ProviderError(classify(exc)) from None
        b.check()
        if not b.ack:
            b.trace.hit("subscribe_denied")
            raise ProviderError(Failure.DENIED)

    async def subscribe(self, symbols: Sequence[str]) -> None:
        for category in sorted({self.categories[s] for s in symbols}):
            group = [s for s in symbols if self.categories[s] == category]
            for start in range(0, len(group), 20):
                batch = group[start : start + 20]
                stock_symbols(tuple(batch), category)
                await self.admit(partial(self._subscribe, batch, category))

    async def receive(self) -> Observation | RejectedBook:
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
