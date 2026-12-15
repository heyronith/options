"""Temporal validity: separate quote-change time from observation retrieval.

Webull option ``quote_time`` is the last bid/ask update, not a provider-confirmed
as-of/heartbeat. MQTT ``Basic.timestamp`` is a provider event time for the
pushed message. Neither field may be silently rewritten. Provider-confirmed
validity remains unavailable for Webull option snapshots.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

SECOND = 1_000_000_000


class TimestampKind(StrEnum):
    QUOTE_CHANGE = "quote_change"
    REQUEST = "request"
    RECEIPT = "receipt"
    PROVIDER_VALID_AS_OF = "provider_valid_as_of"
    AVAILABLE = "available"


@dataclass(frozen=True, slots=True)
class TemporalPolicy:
    """Numeric budgets keep prior magnitudes; semantics are not interchangeable."""

    max_observation_age_ns: int = 2 * SECOND
    max_observation_skew_ns: int = SECOND
    max_quote_change_age_ns: int = 2 * SECOND
    max_quote_change_skew_ns: int = SECOND
    max_provider_event_lag_ns: int = 2 * SECOND

    def __post_init__(self) -> None:
        if (
            self.max_observation_age_ns <= 0
            or self.max_observation_skew_ns < 0
            or self.max_quote_change_age_ns <= 0
            or self.max_quote_change_skew_ns < 0
            or self.max_provider_event_lag_ns <= 0
        ):
            raise ValueError("invalid temporal policy")


DEFAULT_TEMPORAL = TemporalPolicy()


def retrieval_ns(*, requested_ns: int | None, received_ns: int) -> int:
    """Conservative retrieval clock: HTTP request start, otherwise stream receipt.

    Processing availability must never make a delayed observation appear fresh.
    """
    if requested_ns is not None:
        if type(requested_ns) is not int or requested_ns <= 0 or requested_ns > received_ns:
            raise ValueError("invalid request timestamp")
        return requested_ns
    if type(received_ns) is not int or received_ns <= 0:
        raise ValueError("invalid receipt timestamp")
    return received_ns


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


def observation_fresh(
    now_ns: int,
    *,
    requested_ns: int | None,
    received_ns: int,
    available_ns: int,
    max_observation_age_ns: int,
) -> bool:
    if max_observation_age_ns < 0:
        raise ValueError("negative observation age budget")
    if available_ns > now_ns or received_ns > now_ns:
        return False
    if requested_ns is not None and requested_ns > received_ns:
        return False
    age = observation_age_ns(now_ns, requested_ns=requested_ns, received_ns=received_ns)
    return 0 <= age <= max_observation_age_ns


def market_fresh_event_times(
    now_ns: int,
    *,
    quote_change_ns: int,
    max_quote_change_age_ns: int,
) -> bool:
    """Strict event-time baseline. Unknown provider as-of remains explicit elsewhere."""
    if max_quote_change_age_ns < 0:
        raise ValueError("negative quote-change age budget")
    age = quote_change_age_ns(now_ns, quote_change_ns)
    return 0 <= age <= max_quote_change_age_ns
