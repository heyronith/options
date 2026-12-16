"""QuantLib American / dividend engine. Settings are serialized and restored."""

from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from datetime import date
from decimal import Decimal
from collections.abc import Iterator

import QuantLib as ql

from optionsbeta.core.schemas import OptionRight
from optionsbeta.pricing.convert import contract_money, extrinsic_money, money
from optionsbeta.pricing.errors import PricingRejected, PricingUnavailable
from optionsbeta.pricing.greeks import bump_greeks
from optionsbeta.pricing.timeconv import ny_date, require_quantlib_american_time, time_to_expiry
from optionsbeta.pricing.types import DividendEvent, LabeledGreek, PricingInput, PricingResult

ENGINE_VERSION = "QuantLib==1.44"
_QL_LOCK = threading.RLock()


def _ql_date(day: date) -> ql.Date:
    return ql.Date(day.day, day.month, day.year)


@contextmanager
def quantlib_session(evaluation: date) -> Iterator[None]:
    with _QL_LOCK:
        settings = ql.Settings.instance()
        previous = settings.evaluationDate
        try:
            settings.evaluationDate = _ql_date(evaluation)
            yield
        finally:
            settings.evaluationDate = previous


def _payoff(inp: PricingInput) -> ql.PlainVanillaPayoff:
    right = ql.Option.Call if inp.option_type is OptionRight.CALL else ql.Option.Put
    return ql.PlainVanillaPayoff(right, float(inp.strike))


def _remaining_dividends(inp: PricingInput, as_of_ns: int) -> tuple[DividendEvent, ...]:
    remaining = tuple(item for item in inp.dividend_schedule if item.ex_timestamp_ns > as_of_ns)
    if any(item.ex_timestamp_ns <= as_of_ns for item in inp.dividend_schedule) and inp.dividend_yield is not None:
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    return remaining


def _process(inp: PricingInput, evaluation: date, dividend_yield: float) -> ql.BlackScholesMertonProcess:
    eval_date = _ql_date(evaluation)
    spot = ql.SimpleQuote(float(inp.spot))
    rate = ql.FlatForward(eval_date, float(inp.risk_free_rate), ql.Actual365Fixed())
    dividend = ql.FlatForward(eval_date, dividend_yield, ql.Actual365Fixed())
    vol = ql.BlackConstantVol(eval_date, ql.NullCalendar(), float(inp.iv), ql.Actual365Fixed())
    return ql.BlackScholesMertonProcess(
        ql.QuoteHandle(spot),
        ql.YieldTermStructureHandle(dividend),
        ql.YieldTermStructureHandle(rate),
        ql.BlackVolTermStructureHandle(vol),
    )


def _dividend_schedule(events: tuple[DividendEvent, ...]) -> ql.DividendSchedule:
    if not events:
        return ql.DividendSchedule()
    dates = [_ql_date(ny_date(item.ex_timestamp_ns)) for item in events]
    amounts = [float(item.amount) for item in events]
    return ql.DividendVector(dates, amounts)


def american_price(
    inp: PricingInput,
    *,
    t_grid: int = 200,
    x_grid: int = 200,
) -> float:
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    require_quantlib_american_time(clocks)
    if inp.dividend_yield is not None and inp.dividend_schedule:
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    remaining = _remaining_dividends(inp, inp.valuation_timestamp_ns)
    if inp.dividend_yield is None and not remaining and inp.dividend_assumption_version == "":
        raise PricingRejected("dividend assumption missing")
    dividend_yield = 0.0 if remaining else float(inp.dividend_yield or 0.0)
    if remaining and inp.dividend_yield not in (None, Decimal("0")):
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    evaluation = ny_date(inp.valuation_timestamp_ns)
    expiry = ny_date(inp.contractual_expiration_ns)
    with quantlib_session(evaluation):
        process = _process(inp, evaluation, dividend_yield)
        option = ql.VanillaOption(_payoff(inp), ql.AmericanExercise(_ql_date(evaluation), _ql_date(expiry)))
        engine = ql.FdBlackScholesVanillaEngine(process, _dividend_schedule(remaining), t_grid, x_grid)
        option.setPricingEngine(engine)
        try:
            return float(option.NPV())
        except Exception as exc:
            raise PricingUnavailable(f"QuantLib American NPV failed: {type(exc).__name__}") from exc


def _american_with_bumps(inp: PricingInput) -> dict[str, float | None]:
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    date_level_t = float(clocks.quantlib_date_level_years)

    def pricer(**changes: float) -> float:
        # Date-level QuantLib cannot independently bump remaining calendar time.
        if "time_years" in changes and abs(changes["time_years"] - date_level_t) > 1e-15:
            raise PricingRejected("QuantLib date-level engine cannot bump remaining calendar time independently")
        updated = inp.model_copy(
            update={
                "spot": Decimal(str(changes.get("spot", float(inp.spot)))),
                "iv": Decimal(str(changes.get("volatility", float(inp.iv)))),
                "risk_free_rate": Decimal(str(changes.get("rate", float(inp.risk_free_rate)))),
            }
        )
        return american_price(updated)

    return bump_greeks(
        pricer,
        spot=float(inp.spot),
        strike=float(inp.strike),
        time_years=float(clocks.quantlib_date_level_years),
        rate=float(inp.risk_free_rate),
        volatility=float(inp.iv),
        dividend_yield=float(inp.dividend_yield or 0.0),
    )


def price_american(inp: PricingInput, *, t_grid: int = 200, x_grid: int = 200) -> PricingResult:
    started = time.perf_counter_ns()
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    try:
        require_quantlib_american_time(clocks)
        value = american_price(inp, t_grid=t_grid, x_grid=x_grid)
    except PricingRejected:
        raise
    except PricingUnavailable:
        raise
    evaluation = ny_date(inp.valuation_timestamp_ns)
    expiry = ny_date(inp.contractual_expiration_ns)
    remaining = _remaining_dividends(inp, inp.valuation_timestamp_ns)
    dividend_yield = 0.0 if remaining else float(inp.dividend_yield or 0.0)
    delta = gamma = theta_year = None
    with quantlib_session(evaluation):
        process = _process(inp, evaluation, dividend_yield)
        option = ql.VanillaOption(_payoff(inp), ql.AmericanExercise(_ql_date(evaluation), _ql_date(expiry)))
        option.setPricingEngine(
            ql.FdBlackScholesVanillaEngine(process, _dividend_schedule(remaining), t_grid, x_grid)
        )
        try:
            delta = float(option.delta())
        except Exception:
            delta = None
        try:
            gamma = float(option.gamma())
        except Exception:
            gamma = None
        try:
            theta_year = float(option.theta())
        except Exception:
            theta_year = None
    bumps = _american_with_bumps(inp)
    vega = bumps["vega"]
    rho = bumps["rho"]
    if delta is None:
        delta = bumps["delta"]
    if gamma is None:
        gamma = bumps["gamma"]
    if theta_year is None:
        theta_year = bumps["theta_year"]
    theoretical = money(value)
    if inp.option_type is OptionRight.CALL:
        intrinsic = money(max(float(inp.spot) - float(inp.strike), 0.0))
    else:
        intrinsic = money(max(float(inp.strike) - float(inp.spot), 0.0))
    latency = Decimal(time.perf_counter_ns() - started) / Decimal(1_000_000)

    def labeled(value: float | None, unit: str, source: str) -> LabeledGreek:
        return LabeledGreek(value=None if value is None else money(value), unit=unit, source=source)

    return PricingResult(
        instrument_id=inp.instrument_id,
        theoretical_price=theoretical,
        contract_theoretical_price=contract_money(theoretical, inp.multiplier),
        intrinsic=intrinsic,
        extrinsic=extrinsic_money(theoretical, intrinsic),
        delta=labeled(delta, "per_1.00_underlying", "quantlib_fd_or_bump"),
        gamma=labeled(gamma, "per_1.00_underlying_squared", "quantlib_fd_or_bump"),
        theta_per_calendar_day=labeled(
            None if theta_year is None else theta_year / 365.0, "per_calendar_day", "quantlib_theta_over_365"
        ),
        theta_per_year=labeled(theta_year, "per_year", "quantlib_fd_theta"),
        vega_per_unit_vol=labeled(vega, "per_1.00_volatility", "documented_bump_and_reprice"),
        vega_per_vol_point=labeled(
            None if vega is None else vega * 0.01, "per_0.01_volatility", "documented_bump_and_reprice"
        ),
        rho_per_unit_rate=labeled(rho, "per_1.00_rate", "documented_bump_and_reprice"),
        rho_per_percent=labeled(
            None if rho is None else rho * 0.01, "per_0.01_rate", "documented_bump_and_reprice"
        ),
        pricing_model="quantlib_fd_black_scholes_american",
        engine_version=ENGINE_VERSION,
        engine_role="american_date_level_reference",
        computation_latency_ms=latency,
        valid=True,
        time_to_expiry_years=clocks.economic_maturity_years,
        quantlib_date_level_years=clocks.quantlib_date_level_years,
        limitations=(
            "theoretical mark is not an executable bid or ask",
            "QuantLib Python 1.44 wheel has no intraday Date support",
            "date-level QuantLib American is reference evidence only, not an intraday-faithful structural mark",
            "American maturity uses QuantLib date-level Actual365Fixed; remaining calendar ns is persisted separately",
            "synthetic engineering output",
        ),
    )
