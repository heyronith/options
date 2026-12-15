"""Bounded stream diagnostics shared by the SDK thread and the loop owner."""

from collections import Counter, deque
from dataclasses import dataclass
from threading import Lock

from .sdk import Failure

# Only constant keys cross the diagnostic boundary.
REASONS = frozenset(
    """
status preemption drops reported_drops invalid_notice unexpected_topic decode missing_identity
invalid_timestamp one_sided invalid_price size_format zero_size crossed future
overflow controlled disconnected loop_exit loop_exception connect_duplicate subscribe_denied
subscribe_exception connect_timeout subscribe_timeout recovery_timeout watchdog
unexpected cleanup_error cancelled invalidated identity_mismatch unknown_symbol wrong_type
receipt_clock stale incomplete before_snapshot snapshot_conflict depth_stale
stock_snapshot_invalid depth_identity depth_invalid depth_future depth_one_sided
depth_retry recover_identity state_error off_session accepted conflict duplicate out_of_order
reobserved quality_block quality_recovered closed_callback callback_failure clock_discontinuity
""".split()
) | {x.value for x in Failure}
STAGES = frozenset(
    "start connect subscribe stocks depth recovery consume receive warming ready invalidated closed".split()
)


def distribution(values: list[int]) -> dict[str, int]:
    if not values:
        return {"n": 0}
    ordered = sorted(values)
    return {
        "n": len(values),
        **{f"p{p}": ordered[(len(values) * p - 1) // 100] for p in (50, 95, 99)},
        "max": ordered[-1],
    }


@dataclass(frozen=True, slots=True)
class RejectedBook:
    symbol: str
    provider_id: str
    timestamp_ns: int
    received_ns: int
    reason: str


class Journal:
    def __init__(self):
        self.lock = Lock()
        self.history = deque(maxlen=16)
        self.totals = Counter()
        self.ages = deque(maxlen=8192)
        self.lags = deque(maxlen=8192)
        self.current = Generation(self)

    def begin(self, number: int, now: int):
        self.current = Generation(self)
        self.current.number = number
        self.current.mark("start", now)
        self.history.append(self.current)
        return self.current

    def report(self):
        with self.lock:
            return dict(
                counts=dict(self.totals),
                generations=[
                    dict(
                        generation=g.number,
                        counts=dict(g.counts),
                        times_ns=dict(g.times),
                        failure_stage=g.failure_stage,
                        min_age_ns=g.minimum,
                        max_age_ns=g.maximum,
                    )
                    for g in self.history
                ],
                signed_age_ns=distribution(list(self.ages)),
                delivery_lag_ns=distribution(list(self.lags)),
            )


class Generation:
    def __init__(self, owner: Journal):
        self.owner = owner
        self.counts = Counter()
        self.times = {}
        self.failure_stage = None
        self.number = 0
        self.minimum = self.maximum = None

    def hit(self, key: str, n: int = 1):
        if key not in REASONS:
            raise ValueError("unknown diagnostic code")
        with self.owner.lock:
            self.counts[key] += n
            self.owner.totals[key] += n

    def mark(self, stage: str, now: int, *, failed: bool = False):
        if stage not in STAGES:
            raise ValueError("unknown stage")
        with self.owner.lock:
            self.times.setdefault(stage, now)
            if failed:
                self.failure_stage = stage

    def observe(self, age: int, lag: int):
        with self.owner.lock:
            self.owner.ages.append(age)
            self.owner.lags.append(lag)
            self.minimum = min(age, self.minimum) if self.minimum is not None else age
            self.maximum = max(age, self.maximum) if self.maximum is not None else age

    def accepted(self, now: int):
        self.hit("accepted")
        with self.owner.lock:
            self.times.setdefault("first_book", now)
            self.times["last_book"] = now
