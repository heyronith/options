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


def remaining_cash_ex_dates(
    schedule: tuple[DividendEvent, ...],
    *,
    as_of_ns: int,
    contractual_expiration_ns: int,
) -> tuple[DividendEvent, ...]:
    """Cash ex-dates still inside remaining contractual life after ``as_of_ns``."""
    return tuple(
        item
        for item in remaining_dividend_schedule(schedule, as_of_ns=as_of_ns)
        if item.ex_timestamp_ns <= contractual_expiration_ns
    )


def require_v1_trade_eligible_dividends(
    schedule: tuple[DividendEvent, ...],
    *,
    as_of_ns: int,
    contractual_expiration_ns: int,
    schedule_kind: str,
) -> None:
    """Fail closed for V1 trade eligibility. Diagnostic CRR pricing is unchanged."""
    if schedule_kind == "unknown":
        raise PricingRejected("unknown dividend schedule fails closed")
    if remaining_cash_ex_dates(
        schedule,
        as_of_ns=as_of_ns,
        contractual_expiration_ns=contractual_expiration_ns,
    ):
        raise PricingRejected(
            "scheduled cash ex-date during remaining contractual life is not V1 trade-eligible"
        )
