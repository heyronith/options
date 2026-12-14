"""Wall-clock and deterministic replay clock interfaces."""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from collections.abc import AsyncIterator
from typing import Protocol


class Clock(Protocol):
    def utc_now_ns(self) -> int: ...

    def monotonic_ns(self) -> int: ...


class SystemClock:
    def utc_now_ns(self) -> int:
        return time.time_ns()

    def monotonic_ns(self) -> int:
        return time.monotonic_ns()


class ReplayClock:
    """Injected clock advanced only by an ordered replay stream."""

    def __init__(self, start_utc_ns: int) -> None:
        if start_utc_ns <= 0:
            raise ValueError("start_utc_ns must be positive")
        self._utc_ns = start_utc_ns
        self._monotonic_ns = 0
        self._replay_lock = asyncio.Lock()
        self._failed = False

    def utc_now_ns(self) -> int:
        return self._utc_ns

    def monotonic_ns(self) -> int:
        return self._monotonic_ns

    def advance_to(self, timestamp_ns: int) -> None:
        if self._failed:
            raise RuntimeError("replay clock failed; restart from a reconciled checkpoint")
        if timestamp_ns < self._utc_ns:
            raise ValueError("replay timestamps must be non-decreasing")
        delta = timestamp_ns - self._utc_ns
        self._utc_ns = timestamp_ns
        self._monotonic_ns += delta

    def invalidate(self) -> None:
        self._failed = True

    @asynccontextmanager
    async def replay_session(self) -> AsyncIterator[None]:
        """Serialize producers sharing this clock for one replay session."""
        async with self._replay_lock:
            yield
