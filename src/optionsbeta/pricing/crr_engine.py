"""Exact-time American CRR engine on remaining-calendar Actual365Fixed maturity.

QuantLib 1.44 date-level American prices remain a labeled reference. This engine
uses remaining calendar nanoseconds, including nights, weekends, and 0DTE
remaining contractual time. It does not substitute a European formula.

Discrete dividends use an escrowed approximation: the spot is reduced by the
present value of remaining cash dividends, and the prepaid dividend cash is
added back on nodes whose elapsed time is still before each ex-date. This is
not an exact dividend jump or exact early-exercise surface. Off-grid ex-dates
are assigned to the enclosing CRR step. Greeks are lattice-consistent on that
escrowed tree; they are not claimed as exact American derivatives.
"""

from __future__ import annotations

import math
import time
from decimal import Decimal

import numpy as np

from optionsbeta.core.schemas import ExerciseStyle, OptionRight
from optionsbeta.pricing.convert import contract_money, extrinsic_money, money
from optionsbeta.pricing.dividends import remaining_dividend_schedule, require_supported_dividend_schedule
from optionsbeta.pricing.errors import PricingRejected, PricingUnavailable
from optionsbeta.pricing.timeconv import time_to_expiry
from optionsbeta.pricing.types import LabeledGreek, PricingInput, PricingResult

ENGINE_VERSION = "crr_american_remaining_calendar_v3"
GREEK_SOURCE = "crr_lattice_consistent"
VEGA_RHO_SOURCE = "crr_reprice_local_converged_bump"
VEGA_BUMPS = (0.02, 0.01, 0.005)
VEGA_ABS_TOL = 2e-6
VEGA_REL_TOL = 0.05
RHO_BUMP = 1e-3


def _year_fraction(start_ns: int, end_ns: int) -> float:
    return (end_ns - start_ns) / (365 * 86_400 * 1_000_000_000)


def _escrowed_spot(inp: PricingInput, as_of_ns: int) -> tuple[float, tuple[tuple[float, float], ...]]:
    remaining = remaining_dividend_schedule(inp.dividend_schedule, as_of_ns=as_of_ns)
    rate = float(inp.risk_free_rate)
    events: list[tuple[float, float]] = []
    prepaid = 0.0
    for item in remaining:
        t_ex = _year_fraction(as_of_ns, item.ex_timestamp_ns)
        amount = float(item.amount)
        if t_ex <= 0:
            continue
        prepaid += amount * math.exp(-rate * t_ex)
        events.append((t_ex, amount))
    spot = float(inp.spot) - prepaid
    if spot <= 0:
        raise PricingRejected("escrowed spot is non-positive after remaining dividends")
    return spot, tuple(events)


def _prepare(inp: PricingInput, steps: int) -> tuple[float, float, float, float, float, tuple[tuple[float, float], ...], bool, float]:
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    if inp.exercise_style is not ExerciseStyle.AMERICAN:
        raise PricingRejected("CRR American engine rejects non-American exercise")
    if inp.dividend_yield is not None and inp.dividend_schedule:
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    if inp.dividend_schedule_kind == "discrete_schedule" and inp.dividend_yield not in (None, Decimal("0")):
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    if inp.dividend_schedule_kind == "continuous_yield" and inp.dividend_schedule:
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    if inp.dividend_schedule_kind == "unknown":
        raise PricingRejected("unknown dividend schedule fails closed")
    require_supported_dividend_schedule(
        inp.dividend_schedule, contractual_expiration_ns=inp.contractual_expiration_ns
    )
    if steps < 2:
        raise PricingRejected("CRR lattice Greeks require at least two steps")
    time_years = float(clocks.economic_maturity_years)
    if time_years <= 0:
        raise PricingRejected("non-positive economic maturity")
    vol = float(inp.iv)
    if vol <= 0 or not math.isfinite(vol):
        raise PricingRejected("invalid IV")
    rate = float(inp.risk_free_rate)
    if not math.isfinite(rate) or rate < 0:
        raise PricingRejected("unsupported risk-free rate")
    yield_probe = 0.0 if inp.dividend_schedule else float(inp.dividend_yield or 0.0)
    if not math.isfinite(yield_probe) or yield_probe < 0:
        raise PricingRejected("unsupported dividend yield")
    yield_ = 0.0 if inp.dividend_schedule else float(inp.dividend_yield or 0.0)
    spot0, dividends = _escrowed_spot(inp, inp.valuation_timestamp_ns)
    return time_years, vol, rate, yield_, spot0, dividends, inp.option_type is OptionRight.CALL, float(inp.strike)


def _crr_tree(inp: PricingInput, *, steps: int) -> tuple[float, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    time_years, vol, rate, yield_, spot0, dividends, call, strike = _prepare(inp, steps)
    dt = time_years / steps
    up = math.exp(vol * math.sqrt(dt))
    down = 1.0 / up
    growth = math.exp((rate - yield_) * dt)
    if not down < growth < up:
        raise PricingRejected("CRR risk-neutral probability is out of range")
    prob = (growth - down) / (up - down)
    discount = math.exp(-rate * dt)

    def remaining_prepaid(elapsed: float) -> float:
        total = 0.0
        for t_ex, amount in dividends:
            if t_ex > elapsed:
                total += amount * math.exp(-rate * (t_ex - elapsed))
        return total

    def node_cum(step: int) -> np.ndarray:
        node_spots = spot0 * up ** np.arange(step, -1, -1) * down ** np.arange(0, step + 1)
        return node_spots + remaining_prepaid(step * dt)

    spots = node_cum(steps)
    values = np.maximum(spots - strike, 0.0) if call else np.maximum(strike - spots, 0.0)
    layer2_values = np.array([])
    layer2_spots = np.array([])
    layer1_values = np.array([])
    layer1_spots = np.array([])
    for step in range(steps - 1, -1, -1):
        values = discount * (prob * values[:-1] + (1.0 - prob) * values[1:])
        cum = node_cum(step)
        exercise = np.maximum(cum - strike, 0.0) if call else np.maximum(strike - cum, 0.0)
        values = np.maximum(values, exercise)
        if step == 2:
            layer2_values = values.copy()
            layer2_spots = cum.copy()
        if step == 1:
            layer1_values = values.copy()
            layer1_spots = cum.copy()
    price = float(values[0])
    if not math.isfinite(price) or price < 0:
        raise PricingUnavailable("CRR American price is negative or non-finite")
    return price, layer1_values, layer1_spots, layer2_values, layer2_spots


def crr_american_price(inp: PricingInput, *, steps: int = 200) -> float:
    price, *_rest = _crr_tree(inp, steps=steps)
    return price


def _finite(value: float | None) -> float | None:
    if value is None or not math.isfinite(value):
        return None
    return float(value)


def _agree(left: float, right: float) -> bool:
    scale = max(abs(left), abs(right))
    return abs(left - right) <= max(VEGA_ABS_TOL, VEGA_REL_TOL * scale)


def _reprice_vol(inp: PricingInput, volatility: float, *, steps: int) -> float:
    return crr_american_price(inp.model_copy(update={"iv": Decimal(str(volatility))}), steps=steps)


def _local_vega(inp: PricingInput, *, price: float, steps: int) -> float | None:
    vol = float(inp.iv)
    estimates: list[float] = []
    for bump in VEGA_BUMPS:
        try:
            up_vol = vol + bump
            if vol - bump > 1e-8:
                down_vol = vol - bump
                up = _reprice_vol(inp, up_vol, steps=steps)
                down = _reprice_vol(inp, down_vol, steps=steps)
                denom = up_vol - down_vol
                if denom == 0:
                    continue
                estimate = _finite((up - down) / denom)
            else:
                up = _reprice_vol(inp, up_vol, steps=steps)
                denom = up_vol - vol
                if denom <= 0:
                    continue
                estimate = _finite((up - price) / denom)
        except (PricingRejected, PricingUnavailable, ValueError):
            continue
        if estimate is None:
            continue
        if estimates and _agree(estimates[-1], estimate):
            return estimate
        estimates.append(estimate)
    return None


def _lattice_greeks_from_tree(
    inp: PricingInput,
    *,
    price: float,
    layer1_values: np.ndarray,
    layer1_spots: np.ndarray,
    layer2_values: np.ndarray,
    layer2_spots: np.ndarray,
    steps: int,
) -> dict[str, float | None]:
    delta = gamma = None
    if layer1_values.size == 2 and layer1_spots.size == 2:
        span = float(layer1_spots[0] - layer1_spots[1])
        if span != 0:
            delta = _finite((float(layer1_values[0]) - float(layer1_values[1])) / span)
    if layer2_values.size == 3 and layer2_spots.size == 3:
        up_span = float(layer2_spots[0] - layer2_spots[1])
        down_span = float(layer2_spots[1] - layer2_spots[2])
        width = float(layer2_spots[0] - layer2_spots[2]) / 2.0
        if up_span != 0 and down_span != 0 and width != 0:
            delta_up = (float(layer2_values[0]) - float(layer2_values[1])) / up_span
            delta_down = (float(layer2_values[1]) - float(layer2_values[2])) / down_span
            gamma = _finite((delta_up - delta_down) / width)
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    time_years = float(clocks.economic_maturity_years)
    dt = time_years / steps
    theta_year = None
    step_ns = max(int(round(dt * 365 * 86_400 * 1_000_000_000)), 1)
    if inp.valuation_timestamp_ns + step_ns < inp.decision_end_ns:
        try:
            later = crr_american_price(
                inp.model_copy(update={"valuation_timestamp_ns": inp.valuation_timestamp_ns + step_ns}),
                steps=steps,
            )
            theta_year = _finite((later - price) / (step_ns / (365 * 86_400 * 1_000_000_000)))
        except (PricingRejected, PricingUnavailable):
            theta_year = None
    vega = _local_vega(inp, price=price, steps=steps)
    rate = float(inp.risk_free_rate)
    rho = None
    try:
        up_rate = rate + RHO_BUMP
        if rate - RHO_BUMP >= 0:
            down_rate = rate - RHO_BUMP
            up = crr_american_price(
                inp.model_copy(update={"risk_free_rate": Decimal(str(up_rate))}),
                steps=steps,
            )
            down = crr_american_price(
                inp.model_copy(update={"risk_free_rate": Decimal(str(down_rate))}),
                steps=steps,
            )
            denom = up_rate - down_rate
            rho = None if denom == 0 else _finite((up - down) / denom)
        else:
            up = crr_american_price(
                inp.model_copy(update={"risk_free_rate": Decimal(str(up_rate))}),
                steps=steps,
            )
            denom = up_rate - rate
            rho = None if denom <= 0 else _finite((up - price) / denom)
    except (PricingRejected, PricingUnavailable, ValueError):
        rho = None
    return {
        "delta": delta,
        "gamma": gamma,
        "vega": vega,
        "rho": rho,
        "theta_year": theta_year,
        "theta_day": None if theta_year is None else theta_year / 365.0,
    }


def crr_lattice_greeks(inp: PricingInput, *, steps: int = 200) -> dict[str, float | None]:
    price, layer1_values, layer1_spots, layer2_values, layer2_spots = _crr_tree(inp, steps=steps)
    return _lattice_greeks_from_tree(
        inp,
        price=price,
        layer1_values=layer1_values,
        layer1_spots=layer1_spots,
        layer2_values=layer2_values,
        layer2_spots=layer2_spots,
        steps=steps,
    )


def price_crr_american(inp: PricingInput, *, steps: int = 200) -> PricingResult:
    started = time.perf_counter_ns()
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    value, layer1_values, layer1_spots, layer2_values, layer2_spots = _crr_tree(inp, steps=steps)
    greeks = _lattice_greeks_from_tree(
        inp,
        price=value,
        layer1_values=layer1_values,
        layer1_spots=layer1_spots,
        layer2_values=layer2_values,
        layer2_spots=layer2_spots,
        steps=steps,
    )
    theoretical = money(value)
    if inp.option_type is OptionRight.CALL:
        intrinsic = money(max(float(inp.spot) - float(inp.strike), 0.0))
    else:
        intrinsic = money(max(float(inp.strike) - float(inp.spot), 0.0))
    latency = Decimal(time.perf_counter_ns() - started) / Decimal(1_000_000)

    def labeled(raw: float | None, unit: str, source: str) -> LabeledGreek:
        return LabeledGreek(value=None if raw is None else money(raw), unit=unit, source=source)

    return PricingResult(
        instrument_id=inp.instrument_id,
        theoretical_price=theoretical,
        contract_theoretical_price=contract_money(theoretical, inp.multiplier),
        intrinsic=intrinsic,
        extrinsic=extrinsic_money(theoretical, intrinsic),
        delta=labeled(greeks["delta"], "per_1.00_underlying", GREEK_SOURCE),
        gamma=labeled(greeks["gamma"], "per_1.00_underlying_squared", GREEK_SOURCE),
        theta_per_calendar_day=labeled(greeks["theta_day"], "per_calendar_day", GREEK_SOURCE),
        theta_per_year=labeled(greeks["theta_year"], "per_year", GREEK_SOURCE),
        vega_per_unit_vol=labeled(greeks["vega"], "per_1.00_volatility", VEGA_RHO_SOURCE),
        vega_per_vol_point=labeled(
            None if greeks["vega"] is None else greeks["vega"] * 0.01,
            "per_0.01_volatility",
            VEGA_RHO_SOURCE,
        ),
        rho_per_unit_rate=labeled(greeks["rho"], "per_1.00_rate", VEGA_RHO_SOURCE),
        rho_per_percent=labeled(
            None if greeks["rho"] is None else greeks["rho"] * 0.01,
            "per_0.01_rate",
            VEGA_RHO_SOURCE,
        ),
        pricing_model="crr_american_remaining_calendar",
        engine_version=ENGINE_VERSION,
        engine_role="american_structural",
        computation_latency_ms=latency,
        valid=True,
        time_to_expiry_years=clocks.economic_maturity_years,
        quantlib_date_level_years=clocks.quantlib_date_level_years,
        limitations=(
            "theoretical mark is not an executable bid or ask",
            "exact-time American CRR uses remaining calendar Actual365Fixed maturity",
            "discrete dividends use an escrowed approximation, not exact ex-date jumps",
            "lattice Greeks are tree-consistent on the escrowed process, not exact American derivatives",
            "QuantLib date-level American remains a separate reference",
            "synthetic engineering output",
        ),
    )
