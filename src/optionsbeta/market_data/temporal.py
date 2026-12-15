"""Temporal validity: separate quote-change time from observation retrieval.

Webull option ``quote_time`` is the last bid/ask update, not a provider-confirmed
as-of/heartbeat. MQTT ``Basic.timestamp`` is a provider event time for the
pushed message. Neither field may be silently rewritten. Provider-confirmed
validity remains unavailable for Webull option snapshots.

Observation age prefers paired monotonic clocks so a backward wall-clock step
cannot extend prior observation validity. UTC remains for causality and
session membership.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

SECOND = 1_000_000_000
MILLISECOND = 1_000_000


class TimestampKind(StrEnum):
    QUOTE_CHANGE = "quote_change"
    REQUEST = "request"
    RECEIPT = "receipt"
    PROVIDER_VALID_AS_OF = "provider_valid_as_of"
    AVAILABLE = "available"


@dataclass(frozen=True, slots=True)
class ClockSample:
    utc_ns: int
    mono_ns: int

    def __post_init__(self) -> None:
        if type(self.utc_ns) is not int or self.utc_ns <= 0:
            raise ValueError("invalid utc sample")
        if type(self.mono_ns) is not int or self.mono_ns < 0:
            raise ValueError("invalid monotonic sample")


@dataclass(frozen=True, slots=True)
class TemporalPolicy:
    """Candidate observational budgets vs retained strict quote-change diagnostics.

    Observation age/skew gate decision validity. Quote-change age/skew remain
    diagnostic only and are not provider-confirmed as-of. ``max_clock_uncertainty_ns``
    bounds how far a source stamp may lead local receipt/now before FUTURE reject.
    """

    max_observation_age_ns: int = 2 * SECOND
    max_observation_skew_ns: int = SECOND
    max_quote_change_age_ns: int = 2 * SECOND
    max_quote_change_skew_ns: int = SECOND
    max_provider_event_lag_ns: int = 2 * SECOND
    max_clock_discontinuity_ns: int = 100 * MILLISECOND
    max_clock_uncertainty_ns: int = 150 * MILLISECOND

    def __post_init__(self) -> None:
        if (
            self.max_observation_age_ns <= 0
            or self.max_observation_skew_ns < 0
            or self.max_quote_change_age_ns <= 0
            or self.max_quote_change_skew_ns < 0
            or self.max_provider_event_lag_ns <= 0
            or self.max_clock_discontinuity_ns <= 0
            or self.max_clock_uncertainty_ns < 0
        ):
            raise ValueError("invalid temporal policy")


DEFAULT_TEMPORAL = TemporalPolicy()


def not_future_beyond_uncertainty(
    stamp_ns: int, reference_ns: int, *, max_clock_uncertainty_ns: int
) -> bool:
    """True when stamp is not after reference beyond the justified uncertainty bound."""
    if max_clock_uncertainty_ns < 0:
        raise ValueError("negative clock uncertainty")
    if type(stamp_ns) is not int or type(reference_ns) is not int:
        raise ValueError("invalid timestamps")
    return stamp_ns <= reference_ns + max_clock_uncertainty_ns


def retrieval_ns(*, requested_ns: int | None, received_ns: int) -> int:
    """Conservative UTC retrieval clock: HTTP request start, otherwise stream receipt."""
    if requested_ns is not None:
        if type(requested_ns) is not int or requested_ns <= 0 or requested_ns > received_ns:
            raise ValueError("invalid request timestamp")
        return requested_ns
    if type(received_ns) is not int or received_ns <= 0:
        raise ValueError("invalid receipt timestamp")
    return received_ns


def retrieval_mono_ns(*, requested_mono_ns: int | None, received_mono_ns: int | None) -> int | None:
    if requested_mono_ns is not None:
        if type(requested_mono_ns) is not int or requested_mono_ns < 0:
            raise ValueError("invalid request monotonic timestamp")
        if received_mono_ns is not None and requested_mono_ns > received_mono_ns:
            raise ValueError("request monotonic after receipt")
        return requested_mono_ns
    if received_mono_ns is None:
        return None
    if type(received_mono_ns) is not int or received_mono_ns < 0:
        raise ValueError("invalid receipt monotonic timestamp")
    return received_mono_ns


def observation_age_ns(now_ns: int, *, requested_ns: int | None, received_ns: int) -> int:
    return now_ns - retrieval_ns(requested_ns=requested_ns, received_ns=received_ns)


def quote_change_age_ns(now_ns: int, quote_change_ns: int) -> int:
    return now_ns - quote_change_ns


def observation_skew_ns(
    left_requested_ns: int | None,
    left_received_ns: int,
    right_requested_ns: int | None,
    right_received_ns: int,
) -> int:
    left = retrieval_ns(requested_ns=left_requested_ns, received_ns=left_received_ns)
    right = retrieval_ns(requested_ns=right_requested_ns, received_ns=right_received_ns)
    return abs(left - right)


def quote_change_skew_ns(left_quote_change_ns: int, right_quote_change_ns: int) -> int:
    return abs(left_quote_change_ns - right_quote_change_ns)


def paired_elapsed_ok(
    start: ClockSample,
    end: ClockSample,
    *,
    max_discontinuity_ns: int,
) -> bool:
    """UTC and monotonic elapsed for one attempt must agree within the bound."""
    if end.mono_ns < start.mono_ns or end.utc_ns < start.utc_ns:
        return False
    return abs((end.utc_ns - start.utc_ns) - (end.mono_ns - start.mono_ns)) <= max_discontinuity_ns


def continuous(previous: ClockSample, current: ClockSample, *, max_discontinuity_ns: int) -> bool:
    """Detect backward wall steps and UTC/monotonic divergence across samples."""
    if current.mono_ns < previous.mono_ns:
        return False
    if current.utc_ns < previous.utc_ns:
        return False
    return abs(
        (current.utc_ns - previous.utc_ns) - (current.mono_ns - previous.mono_ns)
    ) <= max_discontinuity_ns


class ContinuityGuard:
    """Fail closed on host clock discontinuity; caller invalidates and recovers."""

    def __init__(self, max_discontinuity_ns: int) -> None:
        if max_discontinuity_ns <= 0:
            raise ValueError("invalid discontinuity budget")
        self.max_discontinuity_ns = max_discontinuity_ns
        self._last: ClockSample | None = None
        self.breaks = 0

    def reset(self) -> None:
        self._last = None

    def observe(self, sample: ClockSample) -> bool:
        if self._last is not None and not continuous(
            self._last, sample, max_discontinuity_ns=self.max_discontinuity_ns
        ):
            self.breaks += 1
            self._last = sample
            return False
        self._last = sample
        return True


def observation_fresh(
    now_ns: int,
    *,
    requested_ns: int | None,
    received_ns: int,
    available_ns: int,
    max_observation_age_ns: int,
    now_mono_ns: int | None = None,
    requested_mono_ns: int | None = None,
    received_mono_ns: int | None = None,
) -> bool:
    if max_observation_age_ns < 0:
        raise ValueError("negative observation age budget")
    if available_ns > now_ns or received_ns > now_ns:
        return False
    if requested_ns is not None and requested_ns > received_ns:
        return False
    retrieval_mono = retrieval_mono_ns(
        requested_mono_ns=requested_mono_ns, received_mono_ns=received_mono_ns
    )
    if retrieval_mono is not None:
        if now_mono_ns is None or type(now_mono_ns) is not int or now_mono_ns < retrieval_mono:
            return False
        age = now_mono_ns - retrieval_mono
    else:
        age = observation_age_ns(now_ns, requested_ns=requested_ns, received_ns=received_ns)
    return 0 <= age <= max_observation_age_ns


def event_time_baseline(
    now_ns: int,
    *,
    quote_change_ns: int,
    max_quote_change_age_ns: int,
) -> bool:
    """Strict event-time heuristic. Not provider-confirmed as-of."""
    if max_quote_change_age_ns < 0:
        raise ValueError("negative quote-change age budget")
    age = quote_change_age_ns(now_ns, quote_change_ns)
    return 0 <= age <= max_quote_change_age_ns
