"""Independent bump Greeks and OpenGreeks unit conversion."""

from __future__ import annotations

from collections.abc import Callable

from optionsbeta.pricing.convert import money
from optionsbeta.pricing.types import LabeledGreek


def convert_opengreeks_greeks(
    *,
    delta: float,
    gamma: float,
    theta_per_calendar_day: float,
    vega_per_vol_point: float,
    rho_per_percent: float,
) -> dict[str, LabeledGreek]:
    vega_raw = vega_per_vol_point * 100.0
    theta_year = theta_per_calendar_day * 365.0
    rho_raw = rho_per_percent * 100.0
    return {
        "delta": LabeledGreek(value=money(delta), unit="per_1.00_underlying", source="opengreeks_converted"),
        "gamma": LabeledGreek(value=money(gamma), unit="per_1.00_underlying_squared", source="opengreeks_converted"),
        "theta_per_calendar_day": LabeledGreek(
            value=money(theta_per_calendar_day), unit="per_calendar_day", source="opengreeks_native"
        ),
        "theta_per_year": LabeledGreek(value=money(theta_year), unit="per_year", source="opengreeks_converted"),
        "vega_per_unit_vol": LabeledGreek(value=money(vega_raw), unit="per_1.00_volatility", source="opengreeks_converted"),
        "vega_per_vol_point": LabeledGreek(
            value=money(vega_per_vol_point), unit="per_0.01_volatility", source="opengreeks_native"
        ),
        "rho_per_unit_rate": LabeledGreek(value=money(rho_raw), unit="per_1.00_rate", source="opengreeks_converted"),
        "rho_per_percent": LabeledGreek(value=money(rho_per_percent), unit="per_0.01_rate", source="opengreeks_native"),
    }


def bump_greeks(
    pricer: Callable[..., float],
    *,
    spot: float,
    strike: float,
    time_years: float,
    rate: float,
    volatility: float,
    dividend_yield: float,
    spot_bump: float = 0.01,
    vol_bump: float = 1e-4,
    rate_bump: float = 1e-4,
    time_bump: float = 1.0 / 365.0,
) -> dict[str, float | None]:
    def price(**changes: float) -> float:
        return pricer(
            spot=changes.get("spot", spot),
            strike=strike,
            time_years=changes.get("time_years", time_years),
            rate=changes.get("rate", rate),
            volatility=changes.get("volatility", volatility),
            dividend_yield=dividend_yield,
        )

    try:
        up = price(spot=spot + spot_bump)
        down = price(spot=spot - spot_bump)
        mid = price()
        delta = (up - down) / (2.0 * spot_bump)
        gamma = (up - 2.0 * mid + down) / (spot_bump * spot_bump)
    except Exception:
        delta = None
        gamma = None
    try:
        vega = (price(volatility=volatility + vol_bump) - price(volatility=volatility - vol_bump)) / (2.0 * vol_bump)
    except Exception:
        vega = None
    try:
        rho = (price(rate=rate + rate_bump) - price(rate=rate - rate_bump)) / (2.0 * rate_bump)
    except Exception:
        rho = None
    theta_year = None
    theta_day = None
    if time_years > time_bump:
        try:
            later = price(time_years=time_years - time_bump)
            now = price()
            # Calendar passage shrinks remaining maturity. Theta = (V_after - V_now) / dt.
            theta_year = (later - now) / time_bump
            theta_day = theta_year / 365.0
        except Exception:
            theta_year = None
            theta_day = None
    return {
        "delta": delta,
        "gamma": gamma,
        "vega": vega,
        "rho": rho,
        "theta_year": theta_year,
        "theta_day": theta_day,
    }
