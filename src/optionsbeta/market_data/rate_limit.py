"""Conservative monotonic rolling-window request budget."""

from collections import deque
from decimal import Decimal, ROUND_FLOOR


class RollingRateLimit:
    """Admission is synchronous and must be called by one event-loop owner.

    Reserve before starting a request; failures still consume the budget.
    A process restart must wait a full window before issuing requests because
    this in-memory limiter cannot know the provider's previous window.
    """

    def __init__(self, limit: int, window_ns: int, headroom: Decimal, *, start_ns: int):
        if limit <= 0 or window_ns <= 0 or not Decimal(0) <= headroom < Decimal(1):
            raise ValueError("invalid rate limit")
        self.capacity = int((Decimal(limit) * (1 - headroom)).to_integral_value(rounding=ROUND_FLOOR))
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
