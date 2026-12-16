"""Independent remaining-calendar CRR reference. Engineering test oracle only."""

from __future__ import annotations

import math
from decimal import Decimal

import numpy as np

from optionsbeta.core.schemas import OptionRight
from optionsbeta.pricing.dividends import remaining_dividend_schedule
from optionsbeta.pricing.timeconv import time_to_expiry
from optionsbeta.pricing.types import PricingInput

_YEAR_NS = 365 * 86_400 * 1_000_000_000


def independent_crr_price(inp: PricingInput, *, steps: int) -> float:
    price, *_ = _independent_tree(inp, steps=steps)
    return price


def independent_crr_greeks(inp: PricingInput, *, steps: int) -> dict[str, float | None]:
    price, layer1_values, layer1_spots, layer2_values, layer2_spots, dt = _independent_tree(inp, steps=steps)
    delta = None
    gamma = None
    if len(layer1_values) == 2:
        span = layer1_spots[0] - layer1_spots[1]
        if span != 0:
            delta = (layer1_values[0] - layer1_values[1]) / span
    if len(layer2_values) == 3:
        up_span = layer2_spots[0] - layer2_spots[1]
        down_span = layer2_spots[1] - layer2_spots[2]
        width = (layer2_spots[0] - layer2_spots[2]) / 2.0
        if up_span != 0 and down_span != 0 and width != 0:
            gamma = (
                (layer2_values[0] - layer2_values[1]) / up_span
                - (layer2_values[1] - layer2_values[2]) / down_span
            ) / width
    step_ns = max(int(round(dt * _YEAR_NS)), 1)
    theta_year = None
    later_ns = inp.valuation_timestamp_ns + step_ns
    if later_ns < inp.decision_end_ns:
        later = independent_crr_price(
            inp.model_copy(update={"valuation_timestamp_ns": later_ns}),
            steps=steps,
        )
        theta_year = (later - price) / (step_ns / _YEAR_NS)
    vol = float(inp.iv)
    vega = None
    estimates: list[float] = []
    for bump in (0.02, 0.01, 0.005):
        try:
            up_iv = vol + bump
            if vol - bump > 1e-8:
                down_iv = vol - bump
                up = independent_crr_price(inp.model_copy(update={"iv": Decimal(str(up_iv))}), steps=steps)
                down = independent_crr_price(inp.model_copy(update={"iv": Decimal(str(down_iv))}), steps=steps)
                estimate = (up - down) / (up_iv - down_iv)
            else:
                up = independent_crr_price(inp.model_copy(update={"iv": Decimal(str(up_iv))}), steps=steps)
                estimate = (up - price) / (up_iv - vol)
        except Exception:
            continue
        if estimates and abs(estimates[-1] - estimate) <= max(2e-6, 0.05 * max(abs(estimates[-1]), abs(estimate))):
            vega = estimate
            break
        estimates.append(estimate)
    rate = float(inp.risk_free_rate)
    rate_bump = 1e-3
    if rate - rate_bump >= 0:
        up_rate = independent_crr_price(
            inp.model_copy(update={"risk_free_rate": Decimal(str(rate + rate_bump))}),
            steps=steps,
        )
        down_rate = independent_crr_price(
            inp.model_copy(update={"risk_free_rate": Decimal(str(rate - rate_bump))}),
            steps=steps,
        )
        rho = (up_rate - down_rate) / ((rate + rate_bump) - (rate - rate_bump))
    else:
        up_rate = independent_crr_price(
            inp.model_copy(update={"risk_free_rate": Decimal(str(rate + rate_bump))}),
            steps=steps,
        )
        rho = (up_rate - price) / rate_bump
    return {
        "price": price,
        "delta": delta,
        "gamma": gamma,
        "vega": vega,
        "rho": rho,
        "theta_year": theta_year,
        "theta_day": None if theta_year is None else theta_year / 365.0,
    }


def _independent_tree(
    inp: PricingInput, *, steps: int
) -> tuple[float, list[float], list[float], list[float], list[float], float]:
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    time_years = float(clocks.economic_maturity_years)
    vol = float(inp.iv)
    rate = float(inp.risk_free_rate)
    yield_ = 0.0 if inp.dividend_schedule else float(inp.dividend_yield or 0.0)
    remaining = remaining_dividend_schedule(inp.dividend_schedule, as_of_ns=inp.valuation_timestamp_ns)
    events: list[tuple[float, float]] = []
    prepaid = 0.0
    for item in remaining:
        t_ex = (item.ex_timestamp_ns - inp.valuation_timestamp_ns) / _YEAR_NS
        if t_ex <= 0:
            continue
        prepaid += float(item.amount) * math.exp(-rate * t_ex)
        events.append((t_ex, float(item.amount)))
    spot0 = float(inp.spot) - prepaid
    if spot0 <= 0:
        raise ValueError("independent CRR escrowed spot is non-positive")
    dt = time_years / steps
    up = math.exp(vol * math.sqrt(dt))
    down = 1.0 / up
    growth = math.exp((rate - yield_) * dt)
    if not down < growth < up:
        raise ValueError("independent CRR probability out of range")
    prob = (growth - down) / (up - down)
    discount = math.exp(-rate * dt)
    call = inp.option_type is OptionRight.CALL
    strike = float(inp.strike)

    def prepaid_at(elapsed: float) -> float:
        total = 0.0
        for t_ex, amount in events:
            if t_ex > elapsed:
                total += amount * math.exp(-rate * (t_ex - elapsed))
        return total

    def spots_at(step: int) -> list[float]:
        return [
            spot0 * (up ** (step - j)) * (down**j) + prepaid_at(step * dt) for j in range(step + 1)
        ]

    values = np.array(
        [max(spot - strike, 0.0) if call else max(strike - spot, 0.0) for spot in spots_at(steps)],
        dtype=float,
    )
    layer1_values: list[float] = []
    layer1_spots: list[float] = []
    layer2_values: list[float] = []
    layer2_spots: list[float] = []
    for step in range(steps - 1, -1, -1):
        values = discount * (prob * values[:-1] + (1.0 - prob) * values[1:])
        cum = spots_at(step)
        exercise = np.array(
            [max(spot - strike, 0.0) if call else max(strike - spot, 0.0) for spot in cum],
            dtype=float,
        )
        values = np.maximum(values, exercise)
        if step == 2:
            layer2_values = [float(item) for item in values]
            layer2_spots = cum
        if step == 1:
            layer1_values = [float(item) for item in values]
            layer1_spots = cum
    return float(values[0]), layer1_values, layer1_spots, layer2_values, layer2_spots, dt
