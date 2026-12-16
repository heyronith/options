"""OpenGreeks European Black-Scholes-Merton comparison engine."""

from __future__ import annotations

import time
from decimal import Decimal

from opengreeks.black_scholes_merton import (
    black_scholes_merton,
    delta,
    gamma,
    rho,
    theta,
    vega,
)

from optionsbeta.core.schemas import OptionRight
from optionsbeta.pricing.convert import contract_money, extrinsic_money, money
from optionsbeta.pricing.errors import PricingRejected, PricingUnavailable
from optionsbeta.pricing.greeks import convert_opengreeks_greeks
from optionsbeta.pricing.types import LabeledGreek, PricingInput, PricingResult

ENGINE_VERSION = "opengreeks==0.2.0"


def _flag(option_type: OptionRight) -> str:
    return "c" if option_type is OptionRight.CALL else "p"


def _yield(inp: PricingInput) -> float:
    if inp.dividend_schedule:
        raise PricingRejected("OpenGreeks European comparison does not consume discrete dividends")
    if inp.dividend_yield is None:
        raise PricingRejected("dividend yield missing")
    return float(inp.dividend_yield)


def price_european(inp: PricingInput, *, role: str = "european_comparison") -> PricingResult:
    started = time.perf_counter_ns()
    if inp.iv <= 0:
        raise PricingRejected("invalid IV")
    time_years = float(inp.economic_maturity_years)
    if time_years <= 0:
        raise PricingRejected("non-positive economic maturity")
    flag = _flag(inp.option_type)
    spot = float(inp.spot)
    strike = float(inp.strike)
    rate = float(inp.risk_free_rate)
    vol = float(inp.iv)
    dividend = _yield(inp)
    try:
        value = black_scholes_merton(flag, spot, strike, time_years, rate, vol, dividend)
        greeks = convert_opengreeks_greeks(
            delta=delta(flag, spot, strike, time_years, rate, vol, dividend),
            gamma=gamma(flag, spot, strike, time_years, rate, vol, dividend),
            theta_per_calendar_day=theta(flag, spot, strike, time_years, rate, vol, dividend),
            vega_per_vol_point=vega(flag, spot, strike, time_years, rate, vol, dividend),
            rho_per_percent=rho(flag, spot, strike, time_years, rate, vol, dividend),
        )
    except PricingRejected:
        raise
    except Exception as exc:
        raise PricingUnavailable(f"OpenGreeks failed: {type(exc).__name__}") from exc
    theoretical = money(value)
    if inp.option_type is OptionRight.CALL:
        intrinsic = money(max(spot - strike, 0.0))
    else:
        intrinsic = money(max(strike - spot, 0.0))
    latency = Decimal(time.perf_counter_ns() - started) / Decimal(1_000_000)
    return PricingResult(
        instrument_id=inp.instrument_id,
        theoretical_price=theoretical,
        contract_theoretical_price=contract_money(theoretical, inp.multiplier),
        intrinsic=intrinsic,
        extrinsic=extrinsic_money(theoretical, intrinsic),
        delta=greeks["delta"],
        gamma=greeks["gamma"],
        theta_per_calendar_day=greeks["theta_per_calendar_day"],
        theta_per_year=greeks["theta_per_year"],
        vega_per_unit_vol=greeks["vega_per_unit_vol"],
        vega_per_vol_point=greeks["vega_per_vol_point"],
        rho_per_unit_rate=greeks["rho_per_unit_rate"],
        rho_per_percent=greeks["rho_per_percent"],
        pricing_model="opengreeks_black_scholes_merton",
        engine_version=ENGINE_VERSION,
        engine_role=role,
        computation_latency_ms=latency,
        valid=True,
        time_to_expiry_years=inp.economic_maturity_years,
        limitations=(
            "theoretical mark is not an executable bid or ask",
            "European comparison engine; not the American contract engine",
            "synthetic engineering output",
        ),
    )


def unavailable_greek(unit: str, reason: str) -> LabeledGreek:
    return LabeledGreek(value=None, unit=unit, source=reason)
