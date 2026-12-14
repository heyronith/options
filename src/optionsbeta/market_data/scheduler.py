"""Deterministic bounded selection of option snapshots to poll."""

from dataclasses import dataclass
from enum import IntEnum


class Priority(IntEnum):
    POSITION = 0
    LIQUID = 1
    OTHER = 2


@dataclass(frozen=True, slots=True)
class Candidate:
    symbol: str
    priority: Priority
    interval_ns: int

    def __post_init__(self) -> None:
        if not self.symbol or self.interval_ns <= 0:
            raise ValueError("invalid candidate")


class PollScheduler:
    """Selection is based on last attempt, including failed attempts."""

    def __init__(self, max_symbols: int):
        if max_symbols < 1:
            raise ValueError("max_symbols must be positive")
        self._max_symbols = max_symbols
        self._rotation: dict[str, None] = {}
        self._candidates: dict[str, Candidate] = {}
        self._attempted: dict[str, int] = {}
        self._priority_turns = 0

    def replace(self, candidates: tuple[Candidate, ...]) -> None:
        new = {candidate.symbol: candidate for candidate in candidates}
        if len(new) != len(candidates) or len(new) > self._max_symbols:
            raise ValueError("duplicate or excessive candidates")
        self._rotation = dict.fromkeys(s for s in self._rotation if s in new)
        for symbol in sorted(new):
            self._rotation.setdefault(symbol)
        self._candidates = new
        self._attempted = {key: value for key, value in self._attempted.items() if key in new}

    def due(self, now_ns: int, *, batch_size: int = 20) -> tuple[str, ...]:
        if now_ns < 0 or not 1 <= batch_size <= 20:
            raise ValueError("invalid time or batch size")
        if any(now_ns < value for value in self._attempted.values()):
            raise ValueError("monotonic time moved backwards")
        due = [
            c
            for c in self._candidates.values()
            if c.symbol not in self._attempted
            or now_ns - self._attempted[c.symbol] >= c.interval_ns
        ]
        due.sort(key=lambda c: (c.priority, self._attempted.get(c.symbol, -1), c.symbol))
        # Reserve one slot every fourth nonempty batch for the oldest due
        # waiting candidate. New entrants join the tail, even under churn.
        if self._priority_turns >= 3:
            if due:
                eligible = {c.symbol for c in due}
                oldest = self._candidates[next(s for s in self._rotation if s in eligible)]
                due.remove(oldest)
                due.insert(0, oldest)
        return tuple(c.symbol for c in due[:batch_size])

    def mark_attempt(self, symbols: tuple[str, ...], now_ns: int) -> None:
        if len(set(symbols)) != len(symbols) or any(s not in self._candidates for s in symbols):
            raise ValueError("invalid attempted symbols")
        if now_ns < 0 or any(now_ns < value for value in self._attempted.values()):
            raise ValueError("monotonic time moved backwards")
        self._attempted.update({symbol: now_ns for symbol in symbols})
        for symbol in symbols:
            self._rotation.pop(symbol)
            self._rotation[symbol] = None
        if symbols:
            if self._priority_turns >= 3:
                self._priority_turns = 0
            else:
                self._priority_turns += 1

    def delay_ns(self, now_ns: int) -> int | None:
        return min(
            (
                max(
                    0,
                    self._attempted.get(c.symbol, now_ns - c.interval_ns) + c.interval_ns - now_ns,
                )
                for c in self._candidates.values()
            ),
            default=None,
        )

    def backlog(self, now_ns: int) -> int:
        return sum(
            c.symbol not in self._attempted or now_ns - self._attempted[c.symbol] >= c.interval_ns
            for c in self._candidates.values()
        )
