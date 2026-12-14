import asyncio

from conftest import synthetic

from optionsbeta.market_data.equity_stream import EquityStream
from optionsbeta.market_data.state import Observation


def test_disconnect_resubscribes_and_recovers_before_delivery() -> None:
    async def scenario() -> None:
        calls = []
        entered = asyncio.Event()

        class Fake:
            def __init__(self):
                self.count = 0

            async def connect(self):
                calls.append("connect")

            async def subscribe(self, symbols):
                calls.append("subscribe")

            async def receive(self):
                self.count += 1
                if self.count == 1:
                    raise ConnectionError()
                if self.count > 2:
                    await asyncio.Event().wait()
                entered.set()
                return Observation(synthetic(timestamp_ns=1), 1, "synthetic", "stock")

            async def close(self):
                calls.append("close")

        async def recover(symbols):
            calls.append("recover")
            return {"SIM": "stock"}

        async def sleep(delay):
            calls.append(("sleep", delay))

        stream = EquityStream(
            Fake(),
            ["SIM"],
            capacity=1,
            recover=recover,
            invalidate=lambda: calls.append("invalidate"),
            now_ns=lambda: 10,
            sleep=sleep,
        )
        task = asyncio.create_task(stream.run())
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert calls[:8] == [
            "connect",
            "subscribe",
            "recover",
            "invalidate",
            "close",
            ("sleep", 1),
            "connect",
            "subscribe",
        ]
        assert calls[8] == "recover"

    asyncio.run(asyncio.wait_for(scenario(), 2))


def test_unstable_reconnect_increases_backoff_and_cancellation_invalidates() -> None:
    async def scenario() -> None:
        delays = []
        invalidations = []
        stopped = asyncio.Event()

        class Fake:
            async def connect(self):
                pass

            async def subscribe(self, symbols):
                pass

            async def receive(self):
                raise ConnectionError()

            async def close(self):
                pass

        async def recover(symbols):
            return {"SIM": "stock"}

        async def sleep(delay):
            delays.append(delay)
            if len(delays) == 3:
                stopped.set()
                await asyncio.Event().wait()

        stream = EquityStream(
            Fake(),
            ["SIM"],
            capacity=1,
            recover=recover,
            invalidate=lambda: invalidations.append(True),
            now_ns=lambda: 10,
            monotonic=lambda: 0,
            sleep=sleep,
            backoff_max=3,
        )
        task = asyncio.create_task(stream.run())
        await asyncio.wait_for(stopped.wait(), 1)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert delays == [1, 2, 3]
        assert len(invalidations) >= 3

    asyncio.run(asyncio.wait_for(scenario(), 2))


def test_recovery_failure_overflow_stable_reset_and_unexpected_failure():
    import pytest

    async def scenario():
        delays, closed, cleared = [], [], []
        clock = [0]

        class Transport:
            async def connect(self):
                self.count = 0

            async def subscribe(self, symbols):
                pass

            async def receive(self):
                self.count += 1
                if len(delays) == 3:
                    raise RuntimeError("synthetic failure")
                if len(delays) == 2 and self.count > 1:
                    clock[0] += 60
                    raise ConnectionError
                return Observation(synthetic(), 100, "synthetic", "stock")

            async def close(self):
                closed.append(True)

        async def recover(symbols):
            return {"SIM": "stock"} if delays else {}

        async def sleep(value):
            assert stream.queue.empty() and not stream.ready
            delays.append(value)

        stream = EquityStream(
            Transport(),
            ["SIM"],
            capacity=1,
            recover=recover,
            invalidate=lambda: cleared.append(True),
            now_ns=lambda: 100,
            monotonic=lambda: clock[0],
            sleep=sleep,
        )
        with pytest.raises(RuntimeError, match="synthetic failure"):
            await stream.run()
        assert stream.overflows == 1 and delays == [1, 2, 1]
        assert len(closed) == len(cleared) == 4
        assert not stream.ready and stream.lifecycle.gap.end_ns is None

    asyncio.run(asyncio.wait_for(scenario(), 2))
