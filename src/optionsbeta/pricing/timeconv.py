"""Economic maturity, decision eligibility, and labeled 0DTE remaining-session proxy.

Actual365Fixed uses elapsed calendar nanoseconds, including nights and weekends.
``decision_end_ns`` is a trading/repricing eligibility boundary, not contractual maturity.
QuantLib Python 1.44 is compiled without intraday Date support; same-calendar-day
American pricing fails closed rather than rounding remaining time to a date.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

from optionsbeta.market_data.sessions import EASTERN, SECOND
from optionsbeta.pricing.errors import PricingRejected

NS_PER_DAY = 86_400 * SECOND
YEAR_NS = 365 * NS_PER_DAY
TIME_CONVENTION_ID = "actual365fixed_remaining_calendar_ns_v1"
QUANTLIB_DATE_CONVENTION_ID = "quantlib_date_level_actual365fixed_v1"
REMAINING_SESSION_PROXY_ID = "remaining_session_ns_to_decision_end_proxy_v1"


@dataclass(frozen=True, slots=True)
class TimeToExpiry:
    valuation_timestamp_ns: int
    decision_end_ns: int
    contractual_expiration_ns: int
    economic_maturity_ns: int
    economic_maturity_years: Decimal
    remaining_session_ns: int
    remaining_session_proxy_years: Decimal
    same_calendar_day: bool
    quantlib_date_level_years: Decimal
    time_convention_id: str = TIME_CONVENTION_ID
    remaining_session_proxy_id: str = REMAINING_SESSION_PROXY_ID
    quantlib_date_convention_id: str = QUANTLIB_DATE_CONVENTION_ID


def ny_date(ns: int) -> date:
    return datetime.fromtimestamp(ns // SECOND, EASTERN).date()


def actual365_year_fraction(start_ns: int, end_ns: int) -> Decimal:
    if end_ns <= start_ns:
        raise PricingRejected("elapsed calendar time must be positive")
    return Decimal(end_ns - start_ns) / Decimal(YEAR_NS)


def time_to_expiry(
    *,
    valuation_timestamp_ns: int,
    decision_end_ns: int,
    contractual_expiration_ns: int,
) -> TimeToExpiry:
    if valuation_timestamp_ns <= 0 or decision_end_ns <= 0 or contractual_expiration_ns <= 0:
        raise PricingRejected("pricing clocks must be positive UTC nanoseconds")
    if valuation_timestamp_ns >= decision_end_ns:
        raise PricingRejected("no price at or after decision_end")
    if contractual_expiration_ns <= valuation_timestamp_ns:
        raise PricingRejected("contractual maturity has elapsed")
    if decision_end_ns > contractual_expiration_ns:
        raise PricingRejected("decision_end cannot follow contractual expiration")
    economic_ns = contractual_expiration_ns - valuation_timestamp_ns
    remaining_session_ns = decision_end_ns - valuation_timestamp_ns
    eval_day = ny_date(valuation_timestamp_ns)
    expiry_day = ny_date(contractual_expiration_ns)
    date_days = (expiry_day - eval_day).days
    return TimeToExpiry(
        valuation_timestamp_ns=valuation_timestamp_ns,
        decision_end_ns=decision_end_ns,
        contractual_expiration_ns=contractual_expiration_ns,
        economic_maturity_ns=economic_ns,
        economic_maturity_years=Decimal(economic_ns) / Decimal(YEAR_NS),
        remaining_session_ns=remaining_session_ns,
        remaining_session_proxy_years=Decimal(remaining_session_ns) / Decimal(YEAR_NS),
        same_calendar_day=eval_day == expiry_day,
        quantlib_date_level_years=Decimal(date_days) / Decimal(365),
    )


def require_quantlib_american_time(clocks: TimeToExpiry) -> None:
    if clocks.same_calendar_day or clocks.quantlib_date_level_years <= 0:
        raise PricingRejected(
            "QuantLib American 0DTE/intraday remaining time is unsupported; wheel lacks intraday Date support"
        )
