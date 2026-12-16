"""Dated dividend schedule remaining as of a valuation or scenario target."""

from __future__ import annotations

from optionsbeta.pricing.types import DividendEvent


def remaining_dividend_schedule(
    schedule: tuple[DividendEvent, ...],
    *,
    as_of_ns: int,
) -> tuple[DividendEvent, ...]:
    return tuple(item for item in schedule if item.ex_timestamp_ns > as_of_ns)
