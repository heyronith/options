"""Exact-time American CRR engine on remaining-calendar Actual365Fixed maturity.

QuantLib 1.44 date-level American prices remain a labeled reference. This engine
uses remaining calendar nanoseconds, including nights, weekends, and 0DTE
remaining contractual time. It does not substitute a European formula.
"""

from __future__ import annotations

import math
import time
from decimal import Decimal

import numpy as np

from optionsbeta.core.schemas import OptionRight
from optionsbeta.pricing.convert import contract_money, extrinsic_money, money
from optionsbeta.pricing.dividends import remaining_dividend_schedule, require_supported_dividend_schedule
from optionsbeta.pricing.errors import PricingRejected, PricingUnavailable
from optionsbeta.pricing.greeks import bump_greeks
from optionsbeta.pricing.timeconv import time_to_expiry
from optionsbeta.pricing.types import LabeledGreek, PricingInput, PricingResult

ENGINE_VERSION = "crr_american_remaining_calendar_v1"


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


def crr_american_price(inp: PricingInput, *, steps: int = 200) -> float:
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    if inp.dividend_yield is not None and inp.dividend_schedule:
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    require_supported_dividend_schedule(
        inp.dividend_schedule, contractual_expiration_ns=inp.contractual_expiration_ns
    )
    if steps < 1:
        raise PricingRejected("CRR steps must be positive")
    time_years = float(clocks.economic_maturity_years)
    if time_years <= 0:
        raise PricingRejected("non-positive economic maturity")
    vol = float(inp.iv)
    if vol <= 0:
        raise PricingRejected("invalid IV")
    rate = float(inp.risk_free_rate)
    yield_ = 0.0 if inp.dividend_schedule else float(inp.dividend_yield or 0.0)
    spot0, dividends = _escrowed_spot(inp, inp.valuation_timestamp_ns)
    dt = time_years / steps
    up = math.exp(vol * math.sqrt(dt))
    down = 1.0 / up
    growth = math.exp((rate - yield_) * dt)
    if not down < growth < up:
        raise PricingRejected("CRR risk-neutral probability is out of range")
    prob = (growth - down) / (up - down)
    discount = math.exp(-rate * dt)
    call = inp.option_type is OptionRight.CALL
    strike = float(inp.strike)

    def remaining_prepaid(elapsed: float) -> float:
        total = 0.0
        for t_ex, amount in dividends:
            if t_ex > elapsed:
                total += amount * math.exp(-rate * (t_ex - elapsed))
        return total

    spots = spot0 * up ** np.arange(steps, -1, -1) * down ** np.arange(0, steps + 1)
    cum = spots + remaining_prepaid(time_years)
    values = np.maximum(cum - strike, 0.0) if call else np.maximum(strike - cum, 0.0)
    for step in range(steps - 1, -1, -1):
        values = discount * (prob * values[:-1] + (1.0 - prob) * values[1:])
        elapsed = step * dt
        node_spots = spot0 * up ** np.arange(step, -1, -1) * down ** np.arange(0, step + 1)
        cum = node_spots + remaining_prepaid(elapsed)
        exercise = np.maximum(cum - strike, 0.0) if call else np.maximum(strike - cum, 0.0)
        values = np.maximum(values, exercise)
    price = float(values[0])
    if not math.isfinite(price) or price < 0:
        raise PricingUnavailable("CRR American price is negative or non-finite")
    return price


def _crr_with_bumps(inp: PricingInput, steps: int) -> dict[str, float | None]:
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )

    def pricer(**changes: float) -> float:
        updated = inp.model_copy(
            update={
                "spot": Decimal(str(changes.get("spot", float(inp.spot)))),
                "iv": Decimal(str(changes.get("volatility", float(inp.iv)))),
                "risk_free_rate": Decimal(str(changes.get("rate", float(inp.risk_free_rate)))),
            }
        )
        if "time_years" in changes:
            target = changes["time_years"]
            current = float(clocks.economic_maturity_years)
            if abs(target - current) > 1e-15:
                delta_ns = int(round((current - target) * 365 * 86_400 * 1_000_000_000))
                new_val = inp.valuation_timestamp_ns + max(delta_ns, 1)
                if new_val >= inp.decision_end_ns or new_val >= inp.contractual_expiration_ns:
                    raise PricingRejected("CRR time bump leaves the pricing eligibility window")
                updated = updated.model_copy(update={"valuation_timestamp_ns": new_val})
        return crr_american_price(updated, steps=steps)

    return bump_greeks(
        pricer,
        spot=float(inp.spot),
        strike=float(inp.strike),
        time_years=float(clocks.economic_maturity_years),
        rate=float(inp.risk_free_rate),
        volatility=float(inp.iv),
        dividend_yield=float(inp.dividend_yield or 0.0),
    )


def price_crr_american(inp: PricingInput, *, steps: int = 200) -> PricingResult:
    started = time.perf_counter_ns()
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    value = crr_american_price(inp, steps=steps)
    bumps = _crr_with_bumps(inp, steps)
    remaining_to_end = inp.decision_end_ns - inp.valuation_timestamp_ns
    time_bump_ns = min(60 * 1_000_000_000, max(remaining_to_end // 4, 1))
    if inp.valuation_timestamp_ns + time_bump_ns < inp.decision_end_ns:
        later = crr_american_price(
            inp.model_copy(update={"valuation_timestamp_ns": inp.valuation_timestamp_ns + time_bump_ns}),
            steps=steps,
        )
        dt_years = time_bump_ns / (365 * 86_400 * 1_000_000_000)
        bumps["theta_year"] = (later - value) / dt_years
        bumps["theta_day"] = bumps["theta_year"] / 365.0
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
        delta=labeled(bumps["delta"], "per_1.00_underlying", "crr_bump_and_reprice"),
        gamma=labeled(bumps["gamma"], "per_1.00_underlying_squared", "crr_bump_and_reprice"),
        theta_per_calendar_day=labeled(bumps["theta_day"], "per_calendar_day", "crr_passage_of_time"),
        theta_per_year=labeled(bumps["theta_year"], "per_year", "crr_passage_of_time"),
        vega_per_unit_vol=labeled(bumps["vega"], "per_1.00_volatility", "crr_bump_and_reprice"),
        vega_per_vol_point=labeled(
            None if bumps["vega"] is None else bumps["vega"] * 0.01,
            "per_0.01_volatility",
            "crr_bump_and_reprice",
        ),
        rho_per_unit_rate=labeled(bumps["rho"], "per_1.00_rate", "crr_bump_and_reprice"),
        rho_per_percent=labeled(
            None if bumps["rho"] is None else bumps["rho"] * 0.01,
            "per_0.01_rate",
            "crr_bump_and_reprice",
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
            "QuantLib date-level American remains a separate reference",
            "synthetic engineering output",
        ),
    )
