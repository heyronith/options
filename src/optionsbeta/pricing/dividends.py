"""Dated dividend schedule remaining as of a valuation or scenario target."""

from __future__ import annotations

from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.types import DividendEvent


def remaining_dividend_schedule(
    schedule: tuple[DividendEvent, ...],
    *,
    as_of_ns: int,
) -> tuple[DividendEvent, ...]:
    return tuple(item for item in schedule if item.ex_timestamp_ns > as_of_ns)


def require_supported_dividend_schedule(
    schedule: tuple[DividendEvent, ...],
    *,
    contractual_expiration_ns: int,
) -> None:
    previous = 0
    for item in schedule:
        if item.ex_timestamp_ns <= previous:
            raise PricingRejected("dividend schedule must be strictly increasing")
        if item.ex_timestamp_ns > contractual_expiration_ns:
            raise PricingRejected("dividend ex-time is after contractual maturity")
        previous = item.ex_timestamp_ns
