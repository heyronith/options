"""Independent Black-Scholes-Merton reference. Not a vendor output."""

from __future__ import annotations

import math


def _norm_cdf(value: float) -> float:
    return 0.5 * (1.0 + math.erf(value / math.sqrt(2.0)))


def _norm_pdf(value: float) -> float:
    return math.exp(-0.5 * value * value) / math.sqrt(2.0 * math.pi)


def _d1_d2(
    spot: float,
    strike: float,
    time_years: float,
    rate: float,
    dividend_yield: float,
    volatility: float,
) -> tuple[float, float]:
    if time_years <= 0 or volatility <= 0 or spot <= 0 or strike <= 0:
        raise ValueError("reference Black-Scholes requires positive spot, strike, time, and volatility")
    vol_sqrt = volatility * math.sqrt(time_years)
    d1 = (
        math.log(spot / strike) + (rate - dividend_yield + 0.5 * volatility * volatility) * time_years
    ) / vol_sqrt
    return d1, d1 - vol_sqrt


def black_scholes_merton_price(
    flag: str,
    spot: float,
    strike: float,
    time_years: float,
    rate: float,
    volatility: float,
    dividend_yield: float = 0.0,
) -> float:
    d1, d2 = _d1_d2(spot, strike, time_years, rate, dividend_yield, volatility)
    df_r = math.exp(-rate * time_years)
    df_q = math.exp(-dividend_yield * time_years)
    if flag == "c":
        return spot * df_q * _norm_cdf(d1) - strike * df_r * _norm_cdf(d2)
    if flag == "p":
        return strike * df_r * _norm_cdf(-d2) - spot * df_q * _norm_cdf(-d1)
    raise ValueError("flag must be c or p")


def black_scholes_merton_greeks(
    flag: str,
    spot: float,
    strike: float,
    time_years: float,
    rate: float,
    volatility: float,
    dividend_yield: float = 0.0,
) -> dict[str, float]:
    d1, d2 = _d1_d2(spot, strike, time_years, rate, dividend_yield, volatility)
    df_r = math.exp(-rate * time_years)
    df_q = math.exp(-dividend_yield * time_years)
    pdf = _norm_pdf(d1)
    gamma = df_q * pdf / (spot * volatility * math.sqrt(time_years))
    vega = spot * df_q * pdf * math.sqrt(time_years)
    if flag == "c":
        delta = df_q * _norm_cdf(d1)
        theta = (
            -spot * df_q * pdf * volatility / (2.0 * math.sqrt(time_years))
            - rate * strike * df_r * _norm_cdf(d2)
            + dividend_yield * spot * df_q * _norm_cdf(d1)
        )
        rho = strike * time_years * df_r * _norm_cdf(d2)
    elif flag == "p":
        delta = df_q * (_norm_cdf(d1) - 1.0)
        theta = (
            -spot * df_q * pdf * volatility / (2.0 * math.sqrt(time_years))
            + rate * strike * df_r * _norm_cdf(-d2)
            - dividend_yield * spot * df_q * _norm_cdf(-d1)
        )
        rho = -strike * time_years * df_r * _norm_cdf(-d2)
    else:
        raise ValueError("flag must be c or p")
    return {
        "delta": delta,
        "gamma": gamma,
        "vega": vega,
        "theta": theta,
        "rho": rho,
    }
