"""Phase 5 numerical, Greek, American, dividend, 0DTE, and scenario tests. Synthetic only."""

from __future__ import annotations

from datetime import date
import math
import threading
import time
from decimal import Decimal
from pathlib import Path

import pytest
import QuantLib as ql
from forecast_support import synthetic_request
from pricing_support import (
    DECISION_END,
    MULTI_DAY_EXPIRY,
    VALUATION,
    ZERO_DTE_EXPIRY,
    american_contract,
    american_input,
    european_input,
    make_pricing_worker,
    observed_inputs,
    pricing_config,
)

from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.schemas import SettlementType
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap
from optionsbeta.intelligence.forecast_types import (
    Forecast,
    InferencePolicy,
    PointKind,
    QuantileKind,
    TargetKind,
)
from optionsbeta.intelligence.forecast_worker import ForecastWorker
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.market_data.sessions import instant
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.greeks import bump_greeks
from optionsbeta.pricing.handoff import take_complete_forecast_batch
from optionsbeta.pricing.opengreeks_engine import price_european
from crr_reference import independent_crr_greeks, independent_crr_price
from optionsbeta.pricing.crr_engine import crr_american_price, price_crr_american
from optionsbeta.pricing.quantlib_engine import american_price, price_american, quantlib_session
from optionsbeta.pricing.reference import black_scholes_merton_greeks, black_scholes_merton_price
from optionsbeta.pricing.router import build_pricing_input, price_contract
from optionsbeta.pricing.scenarios import generate_joint_scenarios
from optionsbeta.pricing.timeconv import actual365_year_fraction, time_to_expiry
from optionsbeta.pricing.dividends import remaining_dividend_schedule, require_v1_trade_eligible_dividends
from optionsbeta.pricing.types import DividendEvent, PricingBatch, PricingInput
from optionsbeta.pricing.worker import PricingWorker
from pydantic import ValidationError
from optionsbeta.pricing.worker import PricingWorker

ROOT = Path(__file__).resolve().parents[1]
HULL = dict(spot=42.0, strike=40.0, time_years=0.5, rate=0.10, volatility=0.20, dividend_yield=0.0)


def test_independent_hull_reference_and_opengreeks_parity() -> None:
    reference = black_scholes_merton_price("c", **HULL)
    assert abs(reference - 4.759422) < 1e-5
    clocks = time_to_expiry(
        valuation_timestamp_ns=VALUATION,
        decision_end_ns=DECISION_END,
        contractual_expiration_ns=MULTI_DAY_EXPIRY,
    )
    result = price_european(european_input(spot="42", strike="40", iv="0.20", risk_free_rate="0.10"))
    # The live fixture uses remaining calendar T, not Hull's 0.5 year example.
    live_ref = black_scholes_merton_price(
        "c",
        42.0,
        40.0,
        float(clocks.economic_maturity_years),
        0.10,
        0.20,
        0.0,
    )
    assert result.valid
    assert abs(float(result.theoretical_price) - live_ref) < 1e-8
    put = black_scholes_merton_price("p", **HULL)
    call = reference
    parity = call - put
    expected = HULL["spot"] * (2.718281828459045 ** (-HULL["dividend_yield"] * HULL["time_years"])) - HULL[
        "strike"
    ] * (2.718281828459045 ** (-HULL["rate"] * HULL["time_years"]))
    assert abs(parity - expected) < 1e-10
    assert call >= max(HULL["spot"] - HULL["strike"], 0.0)
    assert put >= max(HULL["strike"] - HULL["spot"], 0.0)


def test_opengreeks_greeks_match_independent_bumps_and_units() -> None:
    inp = european_input()
    result = price_european(inp)
    ref = black_scholes_merton_greeks(
        "c",
        float(inp.spot),
        float(inp.strike),
        float(inp.economic_maturity_years),
        float(inp.risk_free_rate),
        float(inp.iv),
        0.0,
    )
    bumps = bump_greeks(
        lambda **kw: black_scholes_merton_price("c", kw["spot"], kw["strike"], kw["time_years"], kw["rate"], kw["volatility"], kw["dividend_yield"]),
        spot=float(inp.spot),
        strike=float(inp.strike),
        time_years=float(inp.economic_maturity_years),
        rate=float(inp.risk_free_rate),
        volatility=float(inp.iv),
        dividend_yield=0.0,
    )
    assert result.delta.unit == "per_1.00_underlying"
    assert result.gamma.unit == "per_1.00_underlying_squared"
    assert abs(float(result.delta.value) - ref["delta"]) < 1e-8
    assert abs(float(result.gamma.value) - ref["gamma"]) < 1e-8
    assert abs(float(result.vega_per_unit_vol.value) - ref["vega"]) < 1e-6
    assert abs(float(result.vega_per_vol_point.value) - ref["vega"] * 0.01) < 1e-8
    assert abs(float(result.rho_per_unit_rate.value) - ref["rho"]) < 1e-6
    assert abs(float(result.rho_per_percent.value) - ref["rho"] * 0.01) < 1e-8
    assert abs(float(result.theta_per_year.value) - ref["theta"]) < 1e-5
    assert abs(float(result.theta_per_calendar_day.value) - ref["theta"] / 365.0) < 1e-7
    assert bumps["delta"] is not None and abs(bumps["delta"] - ref["delta"]) < 1e-4
    assert bumps["gamma"] is not None and abs(bumps["gamma"] - ref["gamma"]) < 1e-3
    assert bumps["vega"] is not None and abs(bumps["vega"] - ref["vega"]) < 1e-3
    assert bumps["theta_year"] is not None
    # Passage of time: remaining maturity shrinks, call value falls for this ATM case.
    assert bumps["theta_year"] < 0
    assert ref["theta"] < 0


def test_invalid_iv_and_elapsed_time_fail_closed() -> None:
    with pytest.raises(Exception):
        european_input(iv="0")
    with pytest.raises(PricingRejected, match="decision_end"):
        time_to_expiry(
            valuation_timestamp_ns=DECISION_END,
            decision_end_ns=DECISION_END,
            contractual_expiration_ns=MULTI_DAY_EXPIRY,
        )
    with pytest.raises(PricingRejected, match="elapsed"):
        actual365_year_fraction(VALUATION, VALUATION)


def test_calendar_year_fraction_includes_weekend_not_session_seconds() -> None:
    friday = instant(date(2026, 12, 18), 16, 0)
    monday = instant(date(2026, 12, 21), 16, 0)
    years = actual365_year_fraction(friday, monday)
    assert years == Decimal(3) / Decimal(365)
    session_seconds = Decimal(6 * 3600 + 30 * 60)  # not used
    assert years != session_seconds / Decimal(365 * 24 * 3600)
    clocks = time_to_expiry(
        valuation_timestamp_ns=VALUATION,
        decision_end_ns=DECISION_END,
        contractual_expiration_ns=MULTI_DAY_EXPIRY,
    )
    assert clocks.economic_maturity_years != clocks.remaining_session_proxy_years
    assert clocks.remaining_session_proxy_id.startswith("remaining_session")
    assert clocks.quantlib_date_level_years != clocks.economic_maturity_years


def test_american_bounds_dividends_and_zero_dte_fail_closed() -> None:
    call = price_american(american_input())
    euro = price_european(american_input())
    assert call.valid
    assert call.theoretical_price >= call.intrinsic
    assert call.delta.value is not None
    assert call.gamma.value is not None
    assert call.theta_per_year.value is not None
    assert call.vega_per_unit_vol.value is not None
    assert call.rho_per_unit_rate.value is not None
    assert call.vega_per_unit_vol.source == "documented_bump_and_reprice"
    with quantlib_session(date(2026, 12, 14)):
        spot = ql.SimpleQuote(100.0)
        rate = ql.FlatForward(ql.Date(14, 12, 2026), 0.05, ql.Actual365Fixed())
        dividend = ql.FlatForward(ql.Date(14, 12, 2026), 0.0, ql.Actual365Fixed())
        vol = ql.BlackConstantVol(ql.Date(14, 12, 2026), ql.NullCalendar(), 0.25, ql.Actual365Fixed())
        process = ql.BlackScholesMertonProcess(
            ql.QuoteHandle(spot),
            ql.YieldTermStructureHandle(dividend),
            ql.YieldTermStructureHandle(rate),
            ql.BlackVolTermStructureHandle(vol),
        )
        european = ql.VanillaOption(
            ql.PlainVanillaPayoff(ql.Option.Call, 100.0),
            ql.EuropeanExercise(ql.Date(18, 12, 2026)),
        )
        european.setPricingEngine(ql.AnalyticEuropeanEngine(process))
        ql_european = european.NPV()
    # Same QuantLib date-level maturity: no-dividend American call ≈ European.
    assert abs(float(call.theoretical_price) - ql_european) < 0.01
    # OpenGreeks remaining-calendar T is a different documented convention.
    assert abs(float(call.theoretical_price) - float(euro.theoretical_price)) > 0.01
    assert euro.engine_role == "european_comparison"
    put = price_american(american_input(option_type="PUT", spot="80", strike="100"))
    assert put.theoretical_price >= put.intrinsic
    discrete = american_input(
        dividend_yield=None,
        dividend_schedule=(
            DividendEvent(ex_timestamp_ns=instant(date(2026, 12, 16), 9, 30), amount="1.00"),
        ),
        dividend_schedule_kind="discrete_schedule",
        dividend_assumption_version="synthetic-discrete-v1",
    )
    with_div = price_crr_american(discrete)
    base_crr = price_crr_american(american_input())
    assert with_div.theoretical_price < base_crr.theoretical_price
    payload = discrete.model_dump()
    payload["dividend_yield"] = Decimal("0.01")
    with pytest.raises(ValidationError, match="double-counted"):
        PricingInput.model_validate(payload)
    with pytest.raises(PricingRejected, match="double-counted"):
        price_american(discrete.model_copy(update={"dividend_yield": Decimal("0.01")}))
    zero = american_input(contractual_expiration_ns=ZERO_DTE_EXPIRY)
    clocks = time_to_expiry(
        valuation_timestamp_ns=VALUATION,
        decision_end_ns=DECISION_END,
        contractual_expiration_ns=ZERO_DTE_EXPIRY,
    )
    assert clocks.same_calendar_day
    with pytest.raises(PricingRejected, match="intraday"):
        price_american(zero)
    zero_crr = price_crr_american(zero)
    assert zero_crr.valid
    assert zero_crr.time_to_expiry_years == clocks.economic_maturity_years
    assert zero_crr.engine_role == "american_structural"
    euro_0dte = price_european(
        european_input(
            contractual_expiration_ns=ZERO_DTE_EXPIRY,
            time_to_expiry_years=clocks.economic_maturity_years,
            economic_maturity_years=clocks.economic_maturity_years,
            remaining_session_proxy_years=clocks.remaining_session_proxy_years,
            remaining_session_ns=clocks.remaining_session_ns,
        )
    )
    assert euro_0dte.valid
    assert euro_0dte.engine_role == "european_comparison"


def test_quantlib_settings_restore_and_grid_convergence() -> None:
    before = ql.Settings.instance().evaluationDate
    with pytest.raises(RuntimeError, match="boom"):
        with quantlib_session(date(2026, 12, 14)):
            raise RuntimeError("boom")
    assert ql.Settings.instance().evaluationDate == before
    coarse = american_price(american_input(), t_grid=50, x_grid=50)
    fine = american_price(american_input(), t_grid=200, x_grid=200)
    finer = american_price(american_input(), t_grid=400, x_grid=400)
    assert abs(fine - finer) < abs(coarse - finer) or abs(fine - finer) < 1e-3
    deep = price_american(american_input(spot="150", strike="100"))
    otm = price_american(american_input(spot="50", strike="100"))
    assert deep.theoretical_price >= deep.intrinsic
    assert otm.theoretical_price >= 0
    near_clocks = time_to_expiry(
        valuation_timestamp_ns=VALUATION,
        decision_end_ns=VALUATION + 2_000_000_000,
        contractual_expiration_ns=VALUATION + 3_000_000_000,
    )
    near = price_european(
        european_input(
            contractual_expiration_ns=VALUATION + 3_000_000_000,
            decision_end_ns=VALUATION + 2_000_000_000,
            time_to_expiry_years=near_clocks.economic_maturity_years,
            economic_maturity_years=near_clocks.economic_maturity_years,
            remaining_session_proxy_years=near_clocks.remaining_session_proxy_years,
            remaining_session_ns=near_clocks.remaining_session_ns,
        )
    )
    assert near.valid


def test_router_fail_closed_without_rate_or_dividends() -> None:
    disabled = load_config(ROOT / "config" / "system.yaml").pricing
    with pytest.raises(PricingRejected, match="disabled"):
        build_pricing_input(
            contract=american_contract(),
            spot=Decimal("100"),
            iv=Decimal("0.25"),
            valuation_timestamp_ns=VALUATION,
            config=disabled,
        )
    missing_rate = pricing_config(risk_free_rate=None, rate_assumption_version=None)
    with pytest.raises(PricingRejected, match="rate"):
        build_pricing_input(
            contract=american_contract(),
            spot=Decimal("100"),
            iv=Decimal("0.25"),
            valuation_timestamp_ns=VALUATION,
            config=missing_rate,
        )
    missing_div = pricing_config(
        dividend_assumption="fail_closed",
        dividend_schedule_kind="unknown",
        dividend_yield=None,
        dividend_assumption_version=None,
    )
    with pytest.raises(PricingRejected, match="dividend"):
        build_pricing_input(
            contract=american_contract(),
            spot=Decimal("100"),
            iv=Decimal("0.25"),
            valuation_timestamp_ns=VALUATION,
            config=missing_div,
        )
    known_empty = pricing_config(
        dividend_schedule_kind="discrete_schedule",
        dividend_yield=None,
        dividend_assumption_version="synthetic-empty-discrete-v1",
    )
    empty_inp = build_pricing_input(
        contract=american_contract(),
        spot=Decimal("100"),
        iv=Decimal("0.25"),
        valuation_timestamp_ns=VALUATION,
        config=known_empty,
        dividend_schedule=(),
    )
    assert empty_inp.dividend_schedule_kind == "discrete_schedule"
    assert empty_inp.dividend_schedule == ()
    assert empty_inp.dividend_assumption_version == "synthetic-empty-discrete-v1"
    inp = build_pricing_input(
        contract=american_contract(),
        spot=Decimal("100"),
        iv=Decimal("0.25"),
        valuation_timestamp_ns=VALUATION,
        config=pricing_config(),
    )
    structural, comparison, date_level, date_level_rejection = price_contract(inp)
    assert structural.engine_role == "american_structural"
    assert structural.pricing_model == "crr_american_remaining_calendar"
    assert comparison is not None and comparison.engine_role == "european_comparison"
    assert date_level is not None and date_level.engine_role == "american_date_level_reference"
    assert date_level_rejection is None
    assert structural.contract_theoretical_price == structural.theoretical_price * Decimal(100)
    assert structural.extrinsic == structural.theoretical_price - structural.intrinsic


def _quantile_forecast(request, *, model, target, instrument, horizon, values) -> Forecast:
    from optionsbeta.intelligence.horizons import build_horizon_grid

    grid = build_horizon_grid(
        cutoff_ns=request.cutoff_ns,
        candles=request.candles,
        horizon_seconds=horizon,
        interval_seconds=60,
        expiration_ns=request.option_expiration_ns,
    )
    return Forecast(
        forecast_id=f"{model}-{target.value}-{horizon}",
        model_name=model,
        model_version="synthetic",
        model_revision="synthetic",
        instrument_id=instrument,
        contract_id=request.contract_id,
        target_variable=target,
        generated_timestamp_ns=request.cutoff_ns,
        generated_mono_ns=request.mono_ns,
        inference_policy=InferencePolicy.OPERATIONAL_MAX_PATH,
        max_path_length=15,
        compute_timestamp_ns=request.cutoff_ns,
        compute_mono_ns=request.mono_ns,
        input_cutoff_timestamp_ns=request.cutoff_ns,
        input_bar_end_ns=grid.input_bar_end_ns,
        target_timestamp_ns=grid.target_timestamp_ns,
        horizon_seconds=horizon,
        elapsed_to_target_ns=grid.elapsed_to_target_ns,
        predicted_mean=values[1] if target is TargetKind.UNDERLYING_CLOSE else None,
        predicted_median=values[1],
        predicted_point=values[1],
        point_kind=PointKind.SAMPLE_MEAN if target is TargetKind.UNDERLYING_CLOSE else PointKind.QUANTILE_0_5,
        quantile_levels=(Decimal("0.1"), Decimal("0.5"), Decimal("0.9")),
        quantile_values=values,
        quantile_kind=QuantileKind.UNCALIBRATED_EMPIRICAL
        if target is TargetKind.UNDERLYING_CLOSE
        else QuantileKind.MODEL_QUANTILE,
        inference_latency_ms=Decimal("0"),
        valid_until_ns=grid.target_timestamp_ns,
        valid_until_mono_ns=request.mono_ns + grid.elapsed_to_target_ns,
        input_digest=request.input_digest(),
        device="cpu",
        option_expiration_ns=request.option_expiration_ns,
        iv_unit=request.iv_unit,
        synthetic=True,
    )


def test_joint_scenarios_are_unweighted_and_joined_on_target() -> None:
    request = synthetic_request()
    forecasts = []
    for horizon in (60, 180, 300, 600, 900):
        forecasts.append(
            _quantile_forecast(
                request,
                model="Kronos-mini",
                target=TargetKind.UNDERLYING_CLOSE,
                instrument="SIM",
                horizon=horizon,
                values=(Decimal("99"), Decimal("100"), Decimal("101")),
            )
        )
        forecasts.append(
            _quantile_forecast(
                request,
                model="chronos-2",
                target=TargetKind.IMPLIED_VOLATILITY,
                instrument=request.contract_id,
                horizon=horizon,
                values=(Decimal("0.20"), Decimal("0.25"), Decimal("0.30")),
            )
        )
    scenarios = generate_joint_scenarios(
        tuple(forecasts),
        symbol="SIM",
        contract_id=request.contract_id,
        kronos_model="Kronos-mini",
        chronos_model="chronos-2",
        horizon_seconds=60,
    )
    assert len(scenarios) == 9
    assert all(item.probability_weight is None for item in scenarios)
    assert {item.target_timestamp_ns for item in scenarios} == {forecasts[0].target_timestamp_ns}
    future = american_input(
        valuation_timestamp_ns=scenarios[0].target_timestamp_ns,
        spot=scenarios[0].future_spot,
        iv=scenarios[0].future_iv,
    )
    # Target remains before decision_end and contractual maturity.
    priced = price_crr_american(future)
    assert priced.valid
    remaining = time_to_expiry(
        valuation_timestamp_ns=scenarios[0].target_timestamp_ns,
        decision_end_ns=DECISION_END,
        contractual_expiration_ns=MULTI_DAY_EXPIRY,
    )
    base = time_to_expiry(
        valuation_timestamp_ns=VALUATION,
        decision_end_ns=DECISION_END,
        contractual_expiration_ns=MULTI_DAY_EXPIRY,
    )
    assert remaining.economic_maturity_years < base.economic_maturity_years


def test_pricing_handoff_requires_complete_fresh_batch() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = ForecastHealth(
        epoch=1,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    fence.publish(health)
    worker = ForecastWorker(
        config=forecasting,
        tap=ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000),
        registry=registry,
        health=fence,
        kronos=None,
        chronos=None,
        clock=ReplayClock(request.cutoff_ns),
    )
    forecasts = worker.process_request(request)
    registry.publish_batch(
        forecasts[:-1],
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    with pytest.raises(PricingRejected, match="incomplete"):
        take_complete_forecast_batch(
            registry,
            request,
            forecasting=forecasting,
            pricing=pricing,
            kronos=False,
            chronos=False,
            now_ns=request.cutoff_ns,
            now_mono_ns=request.mono_ns,
        )
    registry.publish_batch(
        forecasts,
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    complete = take_complete_forecast_batch(
        registry,
        request,
        forecasting=forecasting,
        pricing=pricing,
        kronos=False,
        chronos=False,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
    )
    assert len(complete) == len(forecasts)
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=ReplayClock(request.cutoff_ns),
    )
    batch = pricing_worker.price_request(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
        kronos=False,
        chronos=False,
    )
    assert batch.valid
    assert batch.base.valid
    assert batch.european_comparison is not None
    assert batch.scenario_prices == ()
    assert batch.comparisons == ()
    assert batch.base.theoretical_price is not None
    assert published.get(
        batch.batch_id,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        request_mono_ns=request.mono_ns,
    ) is not None


def test_american_greeks_match_independent_bumps() -> None:
    inp = american_input()
    result = price_american(inp)

    def reprice(**kw: float) -> float:
        return american_price(
            inp.model_copy(
                update={
                    "spot": Decimal(str(kw["spot"])),
                    "iv": Decimal(str(kw["volatility"])),
                    "risk_free_rate": Decimal(str(kw["rate"])),
                }
            )
        )

    bumps = bump_greeks(
        reprice,
        spot=float(inp.spot),
        strike=float(inp.strike),
        time_years=float(
            time_to_expiry(
                valuation_timestamp_ns=inp.valuation_timestamp_ns,
                decision_end_ns=inp.decision_end_ns,
                contractual_expiration_ns=inp.contractual_expiration_ns,
            ).quantlib_date_level_years
        ),
        rate=float(inp.risk_free_rate),
        volatility=float(inp.iv),
        dividend_yield=0.0,
    )
    assert bumps["delta"] is not None and abs(float(result.delta.value) - bumps["delta"]) < 5e-3
    assert bumps["gamma"] is not None and abs(float(result.gamma.value) - bumps["gamma"]) < 5e-2
    assert bumps["vega"] is not None and abs(float(result.vega_per_unit_vol.value) - bumps["vega"]) < 1e-6
    assert bumps["rho"] is not None and abs(float(result.rho_per_unit_rate.value) - bumps["rho"]) < 1e-6
    assert float(result.delta.value) > 0
    assert float(result.gamma.value) > 0
    assert float(result.vega_per_unit_vol.value) > 0
    assert float(result.theta_per_year.value) < 0
    assert result.vega_per_vol_point.unit == "per_0.01_volatility"
    assert result.rho_per_percent.unit == "per_0.01_rate"


def test_near_zero_iv_and_american_put_early_exercise() -> None:
    euro = price_european(european_input(iv="0.0001"))
    assert euro.valid
    assert euro.theoretical_price is not None
    american = price_american(american_input(iv="0.0001"))
    assert american.valid
    put = american_input(option_type="PUT", spot="70", strike="100")
    american_put = price_american(put)
    with quantlib_session(date(2026, 12, 14)):
        spot = ql.SimpleQuote(70.0)
        rate = ql.FlatForward(ql.Date(14, 12, 2026), 0.05, ql.Actual365Fixed())
        dividend = ql.FlatForward(ql.Date(14, 12, 2026), 0.0, ql.Actual365Fixed())
        vol = ql.BlackConstantVol(ql.Date(14, 12, 2026), ql.NullCalendar(), 0.25, ql.Actual365Fixed())
        process = ql.BlackScholesMertonProcess(
            ql.QuoteHandle(spot),
            ql.YieldTermStructureHandle(dividend),
            ql.YieldTermStructureHandle(rate),
            ql.BlackVolTermStructureHandle(vol),
        )
        european = ql.VanillaOption(
            ql.PlainVanillaPayoff(ql.Option.Put, 100.0),
            ql.EuropeanExercise(ql.Date(18, 12, 2026)),
        )
        european.setPricingEngine(ql.AnalyticEuropeanEngine(process))
        ql_european_put = european.NPV()
    assert american_put.theoretical_price >= american_put.intrinsic
    assert float(american_put.theoretical_price) + 1e-8 >= ql_european_put


def test_scenario_path_drops_dividends_already_ex_at_target() -> None:
    request = synthetic_request()
    forecasts = []
    for horizon in (60, 180, 300, 600, 900):
        forecasts.append(
            _quantile_forecast(
                request,
                model="Kronos-mini",
                target=TargetKind.UNDERLYING_CLOSE,
                instrument="SIM",
                horizon=horizon,
                values=(Decimal("99"), Decimal("100"), Decimal("101")),
            )
        )
        forecasts.append(
            _quantile_forecast(
                request,
                model="chronos-2",
                target=TargetKind.IMPLIED_VOLATILITY,
                instrument=request.contract_id,
                horizon=horizon,
                values=(Decimal("0.20"), Decimal("0.25"), Decimal("0.30")),
            )
        )
        forecasts.append(
            _quantile_forecast(
                request,
                model="chronos-2",
                target=TargetKind.OBSERVED_MID,
                instrument=request.contract_id,
                horizon=horizon,
                values=(Decimal("1.10"), Decimal("1.20"), Decimal("1.30")),
            )
        )
    scenarios = generate_joint_scenarios(
        tuple(forecasts),
        symbol="SIM",
        contract_id=request.contract_id,
        kronos_model="Kronos-mini",
        chronos_model="chronos-2",
        horizon_seconds=60,
    )
    from optionsbeta.pricing.dividends import remaining_dividend_schedule
    from optionsbeta.pricing.scenarios import direct_comparison

    schedule = (
        DividendEvent(ex_timestamp_ns=VALUATION + 30_000_000_000, amount="1.00"),
        DividendEvent(ex_timestamp_ns=MULTI_DAY_EXPIRY - 1, amount="0.50"),
    )
    remaining_now = remaining_dividend_schedule(schedule, as_of_ns=VALUATION)
    remaining_target = remaining_dividend_schedule(schedule, as_of_ns=scenarios[0].target_timestamp_ns)
    assert len(remaining_now) == 2
    assert remaining_target == (schedule[1],)
    from optionsbeta.pricing.scenarios import median_scenario

    comparison = direct_comparison(
        tuple(forecasts),
        contract_id=request.contract_id,
        chronos_model="chronos-2",
        horizon_seconds=60,
        scenario=median_scenario(scenarios),
        structural=Decimal("1.07"),
    )
    assert comparison.averaged is False
    assert comparison.direct_chronos_premium == Decimal("1.20")
    assert comparison.structural_theoretical == Decimal("1.07")


def test_pricing_publication_rechecks_freshness() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = ForecastHealth(
        epoch=1,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    fence.publish(health)
    worker = ForecastWorker(
        config=forecasting,
        tap=ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000),
        registry=registry,
        health=fence,
        kronos=None,
        chronos=None,
        clock=ReplayClock(request.cutoff_ns),
    )
    registry.publish_batch(
        worker.process_request(request),
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )

    class StepClock:
        def __init__(self, start_utc: int) -> None:
            self._utc = start_utc
            self._mono = 0
            self._calls = 0

        def utc_now_ns(self) -> int:
            self._calls += 1
            if self._calls > 2:
                return self._utc
            return self._utc

        def monotonic_ns(self) -> int:
            self._calls += 1
            if self._calls >= 4:
                return 3_000_000_000
            return 0

    pricing_worker, _published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=StepClock(request.cutoff_ns),
    )
    with pytest.raises(PricingRejected, match="stale"):
        pricing_worker.price_request(
            request,
            american_contract(),
            observed=observed_inputs(request, american_contract()),
            kronos=False,
            chronos=False,
        )


def test_vendor_call_put_parity_and_crr_convergence() -> None:
    call = price_european(european_input())
    put = price_european(european_input(option_type="PUT"))
    clocks = time_to_expiry(
        valuation_timestamp_ns=VALUATION,
        decision_end_ns=DECISION_END,
        contractual_expiration_ns=MULTI_DAY_EXPIRY,
    )
    t = float(clocks.economic_maturity_years)
    expected = 100.0 - 100.0 * (2.718281828459045 ** (-0.05 * t))
    assert abs((float(call.theoretical_price) - float(put.theoretical_price)) - expected) < 1e-8
    coarse = crr_american_price(american_input(), steps=100)
    mid = crr_american_price(american_input(), steps=200)
    fine = crr_american_price(american_input(), steps=400)
    assert abs(mid - fine) < abs(coarse - fine) or abs(mid - fine) < 5e-3
    structural = price_crr_american(american_input())
    later = price_crr_american(
        american_input(valuation_timestamp_ns=VALUATION + 60_000_000_000)
    )
    assert later.time_to_expiry_years < structural.time_to_expiry_years
    assert later.theoretical_price < structural.theoretical_price
    date_level_now = price_american(american_input())
    date_level_later = price_american(american_input(valuation_timestamp_ns=VALUATION + 60_000_000_000))
    assert date_level_now.quantlib_date_level_years == date_level_later.quantlib_date_level_years
    with pytest.raises(Exception):
        european_input(spot="-1")
    from optionsbeta.pricing.convert import money
    from optionsbeta.pricing.errors import PricingUnavailable

    with pytest.raises(PricingUnavailable):
        money(float("nan"))
    with pytest.raises(PricingUnavailable):
        money(float("inf"))


def _greek_close(actual: float | None, expected: float | None, tolerance: float) -> None:
    assert expected is not None
    if actual is None:
        raise AssertionError("supported Greek was unexpectedly null")
    assert abs(actual - expected) < tolerance


def test_crr_greeks_match_independent_reference_and_grid_sweep() -> None:
    inp = american_input()
    clocks = time_to_expiry(
        valuation_timestamp_ns=inp.valuation_timestamp_ns,
        decision_end_ns=inp.decision_end_ns,
        contractual_expiration_ns=inp.contractual_expiration_ns,
    )
    analytic = black_scholes_merton_greeks(
        "c",
        float(inp.spot),
        float(inp.strike),
        float(clocks.economic_maturity_years),
        float(inp.risk_free_rate),
        float(inp.iv),
        0.0,
    )
    assert abs(analytic["gamma"] - 0.142321562647) < 5e-9
    gammas = []
    for steps in (100, 200, 400, 800):
        result = price_crr_american(inp, steps=steps)
        independent = independent_crr_greeks(inp, steps=steps)
        assert independent["gamma"] is not None
        gammas.append(float(result.gamma.value))
        _greek_close(float(result.delta.value), independent["delta"], 1e-8)
        _greek_close(float(result.gamma.value), independent["gamma"], 1e-8)
        _greek_close(float(result.theta_per_year.value), independent["theta_year"], 1e-6)
        _greek_close(float(result.vega_per_unit_vol.value), independent["vega"], 1e-8)
        _greek_close(float(result.rho_per_unit_rate.value), independent["rho"], 1e-8)
        assert abs(float(result.gamma.value) - analytic["gamma"]) < 2e-3
        assert abs(float(result.delta.value) - analytic["delta"]) < 2e-3
        assert abs(float(result.theta_per_year.value) - analytic["theta"]) < 5e-2
        assert abs(float(result.vega_per_unit_vol.value) - analytic["vega"]) < 3e-2
        assert abs(float(result.rho_per_unit_rate.value) - analytic["rho"]) < 5e-3
        assert result.vega_per_unit_vol.source == "crr_reprice_local_converged_bump"
        assert result.gamma.source == "crr_lattice_consistent"
        assert abs(float(result.gamma.value) - 5.631) > 1.0
    assert abs(gammas[-1] - analytic["gamma"]) <= abs(gammas[0] - analytic["gamma"]) + 1e-12
    put = american_input(option_type="PUT")
    put_result = price_crr_american(put, steps=200)
    put_independent = independent_crr_greeks(put, steps=200)
    put_analytic = black_scholes_merton_greeks(
        "p",
        100.0,
        100.0,
        float(clocks.economic_maturity_years),
        0.05,
        0.25,
        0.0,
    )
    assert float(put_result.delta.value) < 0
    _greek_close(float(put_result.gamma.value), put_independent["gamma"], 1e-8)
    assert abs(float(put_result.gamma.value) - put_analytic["gamma"]) < 5e-3
    zero = american_input(contractual_expiration_ns=ZERO_DTE_EXPIRY)
    zero_clocks = time_to_expiry(
        valuation_timestamp_ns=zero.valuation_timestamp_ns,
        decision_end_ns=zero.decision_end_ns,
        contractual_expiration_ns=zero.contractual_expiration_ns,
    )
    zero_result = price_crr_american(zero, steps=200)
    zero_analytic = black_scholes_merton_greeks(
        "c", 100.0, 100.0, float(zero_clocks.economic_maturity_years), 0.05, 0.25, 0.0
    )
    assert abs(float(zero_result.gamma.value) - zero_analytic["gamma"]) < 3e-3
    assert abs(float(zero_result.theta_per_year.value) - zero_analytic["theta"]) < 5e-2
    near = american_input(valuation_timestamp_ns=DECISION_END - 60_000_000_000)
    near_result = price_crr_american(near, steps=200)
    assert near_result.theta_per_year.value is None
    near_clocks = time_to_expiry(
        valuation_timestamp_ns=near.valuation_timestamp_ns,
        decision_end_ns=near.decision_end_ns,
        contractual_expiration_ns=near.contractual_expiration_ns,
    )
    near_analytic = black_scholes_merton_greeks(
        "c", 100.0, 100.0, float(near_clocks.economic_maturity_years), 0.05, 0.25, 0.0
    )
    assert abs(float(near_result.gamma.value) - near_analytic["gamma"]) < 3e-3
    off_grid = DividendEvent(ex_timestamp_ns=VALUATION + 90 * 60 * 1_000_000_000, amount="1.00")
    dividend = american_input(
        dividend_yield=None,
        dividend_schedule=(off_grid,),
        dividend_schedule_kind="discrete_schedule",
        dividend_assumption_version="synthetic-discrete-v1",
    )
    dividend_result = price_crr_american(dividend, steps=200)
    dividend_independent = independent_crr_greeks(dividend, steps=200)
    _greek_close(float(dividend_result.delta.value), dividend_independent["delta"], 1e-8)
    _greek_close(float(dividend_result.gamma.value), dividend_independent["gamma"], 1e-8)
    assert float(dividend_result.gamma.value) > 0
    dividend_gammas = [
        float(price_crr_american(dividend, steps=steps).gamma.value) for steps in (100, 200, 400, 800)
    ]
    assert max(dividend_gammas) - min(dividend_gammas) < 2e-3
    near_ex = american_input(
        spot="110",
        dividend_yield=None,
        dividend_schedule=(
            DividendEvent(ex_timestamp_ns=MULTI_DAY_EXPIRY - 30 * 60 * 1_000_000_000, amount="8.00"),
        ),
        dividend_schedule_kind="discrete_schedule",
        dividend_assumption_version="synthetic-discrete-v1",
    )
    exercise = price_crr_american(near_ex, steps=200)
    assert float(exercise.theoretical_price) + 1e-12 >= float(exercise.intrinsic)
    assert float(exercise.delta.value) > 0.9
    assert float(exercise.gamma.value) >= 0
    assert independent_crr_price(near_ex, steps=200) + 1e-8 >= max(float(near_ex.spot) - float(near_ex.strike), 0.0)
    with pytest.raises(PricingRejected, match="probability"):
        price_crr_american(american_input(iv="0.0001"), steps=200)


def test_crr_local_vega_non_atm_short_dated() -> None:
    cases = (
        (american_input(spot="98", contractual_expiration_ns=ZERO_DTE_EXPIRY), "c", 5e-3, 0.03),
        (american_input(spot="95", contractual_expiration_ns=ZERO_DTE_EXPIRY), "c", 2e-6, 0.20),
        (american_input(spot="102", contractual_expiration_ns=ZERO_DTE_EXPIRY), "c", 5e-3, 0.03),
    )
    for inp, flag, abs_tol, rel_tol in cases:
        clocks = time_to_expiry(
            valuation_timestamp_ns=inp.valuation_timestamp_ns,
            decision_end_ns=inp.decision_end_ns,
            contractual_expiration_ns=inp.contractual_expiration_ns,
        )
        analytic = black_scholes_merton_greeks(
            flag,
            float(inp.spot),
            float(inp.strike),
            float(clocks.economic_maturity_years),
            float(inp.risk_free_rate),
            float(inp.iv),
            0.0,
        )["vega"]
        for steps in (200, 400, 800):
            result = price_crr_american(inp, steps=steps)
            independent = independent_crr_greeks(inp, steps=steps)
            assert result.vega_per_unit_vol.value is not None
            _greek_close(float(result.vega_per_unit_vol.value), independent["vega"], 1e-8)
            actual = float(result.vega_per_unit_vol.value)
            scale = max(abs(analytic), abs(actual), 1e-12)
            assert abs(actual - analytic) <= max(abs_tol, rel_tol * scale)
            if float(inp.spot) == 98.0:
                assert abs(actual - 0.246725848512) > 0.02
            if float(inp.spot) == 95.0:
                assert abs(actual - 0.000440349904) > 1e-4
    put = american_input(spot="98", option_type="PUT", contractual_expiration_ns=ZERO_DTE_EXPIRY)
    put_result = price_crr_american(put, steps=200)
    put_independent = independent_crr_greeks(put, steps=200)
    _greek_close(float(put_result.vega_per_unit_vol.value), put_independent["vega"], 1e-8)
    boundary = american_input(iv="0.004")
    try:
        boundary_result = price_crr_american(boundary, steps=200)
    except PricingRejected:
        return
    assert boundary_result.vega_per_unit_vol.value is None or math.isfinite(float(boundary_result.vega_per_unit_vol.value))


def test_pricing_registry_health_invalidation_and_commit_interleaving() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = ForecastHealth(
        epoch=1,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    fence.publish(health)
    worker = ForecastWorker(
        config=forecasting,
        tap=ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000),
        registry=registry,
        health=fence,
        kronos=None,
        chronos=None,
        clock=ReplayClock(request.cutoff_ns),
    )
    registry.publish_batch(
        worker.process_request(request),
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=ReplayClock(request.cutoff_ns),
    )
    batch = pricing_worker.compute_batch(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
        kronos=False,
        chronos=False,
    )

    def bump_health() -> None:
        fence2.publish(
            ForecastHealth(
                epoch=2,
                generation=request.generation,
                stream_generation=request.stream_generation,
                revision=request.revision,
                clock_ok=True,
                clock_domain=request.clock_domain,
                run_id=request.run_id,
                utc_ns=request.cutoff_ns,
                mono_ns=request.mono_ns,
            )
        )

    published_batch = pricing_worker.publish_batch(
        request, batch, contract=american_contract(), kronos=False, chronos=False
    )
    fence.publish(
        ForecastHealth(
            epoch=2,
            generation=request.generation,
            stream_generation=request.stream_generation,
            revision=request.revision,
            clock_ok=True,
            clock_domain=request.clock_domain,
            run_id="other-run",
            utc_ns=request.cutoff_ns,
            mono_ns=request.mono_ns,
        )
    )
    assert (
        published.get(
            published_batch.batch_id,
            now_ns=request.cutoff_ns,
            now_mono_ns=request.mono_ns,
            request_mono_ns=request.mono_ns,
        )
        is None
    )
    fence2 = ForecastHealthFence()
    registry2 = ForecastRegistry(health=fence2)
    fence2.publish(health)
    worker2 = ForecastWorker(
        config=forecasting,
        tap=ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000),
        registry=registry2,
        health=fence2,
        kronos=None,
        chronos=None,
        clock=ReplayClock(request.cutoff_ns),
    )
    registry2.publish_batch(
        worker2.process_request(request),
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    pricing_worker2, published2 = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry2,
        health=fence2,
        clock=ReplayClock(request.cutoff_ns),
    )
    batch2 = pricing_worker2.compute_batch(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
        kronos=False,
        chronos=False,
    )
    published2._commit_hook = bump_health
    with pytest.raises(PricingRejected, match="health|stale generation"):
        pricing_worker2.publish_batch(
            request, batch2, contract=american_contract(), kronos=False, chronos=False
        )


def _complete_synthetic_batch(request, forecasting):
    from optionsbeta.intelligence.forecast_types import apply_operational_policy, operational_max_path_length

    clock = ReplayClock(request.cutoff_ns)
    baselines = ForecastWorker(
        config=forecasting,
        tap=ForecastTap(max_items=2, max_bytes=1_000_000, max_request_bytes=1_000_000),
        registry=ForecastRegistry(),
        health=ForecastHealthFence(),
        kronos=None,
        chronos=None,
        clock=clock,
    ).process_request(request)
    max_path = operational_max_path_length(forecasting.horizons_seconds, forecasting.candle_interval_seconds)
    records = list(baselines)
    for horizon in forecasting.horizons_seconds:
        records.append(
            apply_operational_policy(
                _quantile_forecast(
                    request,
                    model=forecasting.kronos_model,
                    target=TargetKind.UNDERLYING_CLOSE,
                    instrument=request.symbol,
                    horizon=horizon,
                    values=(Decimal("99"), Decimal("100"), Decimal("101")),
                ),
                request,
                max_path_length=max_path,
            )
        )
        records.append(
            apply_operational_policy(
                _quantile_forecast(
                    request,
                    model=forecasting.chronos_model,
                    target=TargetKind.IMPLIED_VOLATILITY,
                    instrument=request.contract_id,
                    horizon=horizon,
                    values=(Decimal("0.20"), Decimal("0.25"), Decimal("0.30")),
                ),
                request,
                max_path_length=max_path,
            )
        )
        records.append(
            apply_operational_policy(
                _quantile_forecast(
                    request,
                    model=forecasting.chronos_model,
                    target=TargetKind.OBSERVED_MID,
                    instrument=request.contract_id,
                    horizon=horizon,
                    values=(Decimal("1.10"), Decimal("1.20"), Decimal("1.30")),
                ),
                request,
                max_path_length=max_path,
            )
        )
    return tuple(records)


def test_worker_unavailable_does_not_kill_thread_and_close_blocks_admission() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config(max_consecutive_failures=2)
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = ForecastHealth(
        epoch=1,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    fence.publish(health)
    pricing_worker, _published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=ReplayClock(request.cutoff_ns),
    )

    def boom(*_args, **_kwargs):
        from optionsbeta.pricing.errors import PricingUnavailable

        raise PricingUnavailable("synthetic library failure")

    pricing_worker.compute_batch = boom  # type: ignore[method-assign]
    pricing_worker.start()
    assert pricing_worker.try_enqueue(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
    )
    deadline = time.time() + 2
    while pricing_worker.stats.failed < 1 and time.time() < deadline:
        time.sleep(0.01)
    assert pricing_worker.stats.failed >= 1
    assert pricing_worker._thread is not None and pricing_worker._thread.is_alive()
    original = PricingWorker.compute_batch
    calls = {"n": 0}

    def fail_once(self, *args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            from optionsbeta.pricing.errors import PricingUnavailable

            raise PricingUnavailable("synthetic library failure")
        return original(self, *args, **kwargs)

    recovery, published_recovery = make_pricing_worker(
        pricing=pricing_config(max_consecutive_failures=3),
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=ReplayClock(request.cutoff_ns),
    )
    registry.publish_batch(
        _complete_synthetic_batch(request, forecasting),
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    recovery.compute_batch = fail_once.__get__(recovery, PricingWorker)  # type: ignore[method-assign]
    recovery.start()
    assert recovery.try_enqueue(request, american_contract(), observed=observed_inputs(request, american_contract()))
    deadline = time.time() + 2
    while recovery.stats.failed < 1 and time.time() < deadline:
        time.sleep(0.01)
    assert recovery.stats.failed >= 1
    assert recovery._thread is not None and recovery._thread.is_alive()
    assert not recovery._failed_closed
    assert recovery.try_enqueue(request, american_contract(), observed=observed_inputs(request, american_contract()))
    deadline = time.time() + 2
    while recovery.stats.completed < 1 and time.time() < deadline:
        time.sleep(0.01)
    assert recovery.stats.completed >= 1
    assert published_recovery.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns)
    recovery.close()
    pricing_worker.close()
    assert pricing_worker.try_enqueue(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
    ) is False


def test_observed_inputs_and_out_of_maturity_dividends_fail_closed() -> None:
    request = synthetic_request()
    contract = american_contract()
    bad = observed_inputs(request, contract).model_copy(update={"underlying_id": "OTHER"})
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    worker, _published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=ReplayClock(request.cutoff_ns),
    )
    with pytest.raises(PricingRejected, match="underlying"):
        worker.compute_batch(
            request,
            contract,
            observed=bad,
            kronos=False,
            chronos=False,
        )
    from optionsbeta.pricing.dividends import require_supported_dividend_schedule

    with pytest.raises(PricingRejected, match="maturity"):
        require_supported_dividend_schedule(
            (DividendEvent(ex_timestamp_ns=MULTI_DAY_EXPIRY + 1, amount="1.00"),),
            contractual_expiration_ns=MULTI_DAY_EXPIRY,
        )


def test_worker_discrete_schedule_crosses_last_ex_date() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config(
        dividend_schedule_kind="discrete_schedule",
        dividend_yield=None,
        dividend_assumption_version="synthetic-discrete-v1",
    )
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = ForecastHealth(
        epoch=1,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )
    fence.publish(health)
    registry.publish_batch(
        _complete_synthetic_batch(request, forecasting),
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )
    ex_ns = request.cutoff_ns + 30_000_000_000
    schedule = (DividendEvent(ex_timestamp_ns=ex_ns, amount="1.00"),)
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=ReplayClock(request.cutoff_ns),
    )
    batch = pricing_worker.compute_batch(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
        kronos=True,
        chronos=True,
        dividend_schedule=schedule,
    )
    assert not batch.valid
    assert "cash ex-date" in " ".join(batch.rejection_reasons)
    assert batch.dividend_schedule_kind == "discrete_schedule"
    assert batch.dividend_assumption_version == "synthetic-discrete-v1"
    assert batch.base.valid
    assert batch.scenarios
    assert all(item.target_timestamp_ns > ex_ns for item in batch.scenarios)
    assert batch.comparisons
    remaining = remaining_dividend_schedule(schedule, as_of_ns=batch.scenarios[0].target_timestamp_ns)
    assert remaining == ()
    with pytest.raises(PricingRejected, match="diagnostic-only"):
        pricing_worker.publish_batch(
            request, batch, contract=american_contract(), kronos=True, chronos=True
        )
    assert published.get(
        batch.batch_id,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        request_mono_ns=request.mono_ns,
    ) is None
    diagnostic = published.diagnostic_get(batch.batch_id, request_mono_ns=request.mono_ns)
    assert diagnostic is not None
    assert not diagnostic.valid


def _health_for(request) -> ForecastHealth:
    return ForecastHealth(
        epoch=1,
        generation=request.generation,
        stream_generation=request.stream_generation,
        revision=request.revision,
        clock_ok=True,
        clock_domain=request.clock_domain,
        run_id=request.run_id,
        utc_ns=request.cutoff_ns,
        mono_ns=request.mono_ns,
    )


def _publish_complete(request, forecasting, health, fence, registry, clock) -> None:
    fence.publish(health)
    registry.publish_batch(
        _complete_synthetic_batch(request, forecasting),
        health=health,
        now_ns=request.cutoff_ns,
        now_mono_ns=request.mono_ns,
        expected_digest=request.input_digest(),
        request=request,
    )


def test_empty_discrete_schedule_prices_base_comparison() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config(
        dividend_schedule_kind="discrete_schedule",
        dividend_yield=None,
        dividend_assumption_version="synthetic-empty-discrete-v1",
    )
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    clock = ReplayClock(request.cutoff_ns)
    health = _health_for(request)
    _publish_complete(request, forecasting, health, fence, registry, clock)
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=clock,
    )
    batch = pricing_worker.price_request(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
        kronos=True,
        chronos=True,
        dividend_schedule=(),
    )
    assert batch.valid
    assert batch.dividend_schedule_kind == "discrete_schedule"
    assert batch.dividend_schedule == ()
    assert batch.base.valid
    assert batch.european_comparison is not None
    assert batch.european_comparison.valid
    assert all(item.valid for item in batch.scenario_prices)
    assert all(item.structural_theoretical is not None for item in batch.comparisons)
    assert published.get(batch.batch_id, request_mono_ns=request.mono_ns) is not None
    inp = build_pricing_input(
        contract=american_contract(),
        spot=Decimal("100"),
        iv=Decimal("0.25"),
        valuation_timestamp_ns=request.cutoff_ns,
        config=pricing,
        dividend_schedule=(),
    )
    structural, comparison, _date_level, _rejection = price_contract(inp)
    assert structural.valid
    assert comparison is not None and comparison.valid


def test_pricing_identity_changes_with_terms_and_rejects_future_clocks() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    clock = ReplayClock(request.cutoff_ns)
    health = _health_for(request)
    _publish_complete(request, forecasting, health, fence, registry, clock)
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=clock,
    )
    first = pricing_worker.price_request(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
        kronos=True,
        chronos=True,
    )
    changed = american_contract(strike="101")
    second = pricing_worker.price_request(
        request,
        changed,
        observed=observed_inputs(request, changed),
        kronos=True,
        chronos=True,
    )
    assert first.input_identity != second.input_identity
    assert first.batch_id != second.batch_id
    assert first.contract_terms_digest != second.contract_terms_digest
    assert published.get(first.batch_id, request_mono_ns=request.mono_ns) is not None
    clock.advance_to(request.cutoff_ns + 3_000_000_000)
    assert published.get(first.batch_id, request_mono_ns=request.mono_ns) is None
    assert published.snapshot(now_ns=request.cutoff_ns, now_mono_ns=request.mono_ns) == ()
    late_clock = ReplayClock(american_contract().decision_end_ns)
    late_registry, late_store = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=late_clock,
    )
    with pytest.raises(PricingRejected, match="decision_end"):
        late_registry.price_request(
            request,
            american_contract(),
            observed=observed_inputs(request, american_contract()),
            kronos=True,
            chronos=True,
        )
    assert late_store.snapshot() == ()


def test_worker_fail_closed_discards_pending_and_invalidates_cache() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config(max_consecutive_failures=2)
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = _health_for(request)
    clock = ReplayClock(request.cutoff_ns)
    _publish_complete(request, forecasting, health, fence, registry, clock)
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=clock,
    )
    started = threading.Event()
    release = threading.Event()

    def boom(*_args, **_kwargs):
        from optionsbeta.pricing.errors import PricingUnavailable

        started.set()
        release.wait(timeout=2)
        raise PricingUnavailable("synthetic library failure")

    pricing_worker.compute_batch = boom  # type: ignore[method-assign]
    pricing_worker.start()
    assert pricing_worker.try_enqueue(
        request, american_contract(), observed=observed_inputs(request, american_contract())
    )
    assert started.wait(timeout=2)
    reserved_after_dequeue = pricing_worker._queued_bytes
    assert reserved_after_dequeue > 0
    assert pricing_worker._inflight == 1
    assert pricing_worker.try_enqueue(
        request.model_copy(update={"request_id": f"{request.request_id}:queued"}),
        american_contract(instrument_id="SIM-OPT-2", option_symbol="SIM-OPT-2"),
        observed=observed_inputs(
            request.model_copy(update={"request_id": f"{request.request_id}:queued", "contract_id": "SIM-OPT-2"}),
            american_contract(instrument_id="SIM-OPT-2", option_symbol="SIM-OPT-2"),
        ),
    )
    release.set()
    deadline = time.time() + 2
    while pricing_worker.stats.failed < 2 and time.time() < deadline:
        time.sleep(0.01)
    pricing_worker.close()
    assert pricing_worker._failed_closed or pricing_worker.stats.failed >= 2
    assert pricing_worker._queue == pricing_worker._queue.__class__()
    assert pricing_worker._queued_bytes == 0
    assert pricing_worker._inflight == 0
    assert published.snapshot() == ()
    assert pricing_worker.try_enqueue(
        request, american_contract(), observed=observed_inputs(request, american_contract())
    ) is False


def test_close_blocks_commit_racing_admission() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = _health_for(request)
    clock = ReplayClock(request.cutoff_ns)
    _publish_complete(request, forecasting, health, fence, registry, clock)
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=clock,
    )
    started = threading.Event()
    release = threading.Event()
    original = PricingWorker.compute_batch

    def paused(self, *args, **kwargs):
        started.set()
        release.wait(timeout=2)
        return original(self, *args, **kwargs)

    pricing_worker.compute_batch = paused.__get__(pricing_worker, PricingWorker)  # type: ignore[method-assign]
    pricing_worker.start()
    assert pricing_worker.try_enqueue(
        request, american_contract(), observed=observed_inputs(request, american_contract())
    )
    assert started.wait(timeout=2)
    closer = threading.Thread(target=pricing_worker.close)
    closer.start()
    time.sleep(0.05)
    assert (
        pricing_worker.try_enqueue(
            request, american_contract(), observed=observed_inputs(request, american_contract())
        )
        is False
    )
    release.set()
    closer.join(timeout=2)
    assert published.snapshot() == ()
    assert pricing_worker.stats.completed == 0


def test_valid_pricing_batch_requires_complete_joined_marks() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    clock = ReplayClock(request.cutoff_ns)
    health = _health_for(request)
    _publish_complete(request, forecasting, health, fence, registry, clock)
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=clock,
    )
    batch = pricing_worker.compute_batch(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
        kronos=True,
        chronos=True,
    )
    assert batch.valid
    payload = batch.model_dump()
    payload["scenario_prices"] = ()
    with pytest.raises(ValidationError, match="complete scenario prices"):
        PricingBatch.model_validate(payload)
    payload = batch.model_dump()
    payload["scenario_prices"] = batch.model_dump()["scenario_prices"][1:]
    with pytest.raises(ValidationError, match="exact scenario price set"):
        PricingBatch.model_validate(payload)
    payload = batch.model_dump()
    payload["comparisons"] = batch.model_dump()["comparisons"][1:]
    with pytest.raises(ValidationError, match="every scenario horizon"):
        PricingBatch.model_validate(payload)
    payload = batch.model_dump()
    payload["comparisons"] = tuple(
        item.model_copy(update={"direct_chronos_premium": None}) for item in batch.comparisons
    )
    with pytest.raises(ValidationError, match="direct comparison"):
        PricingBatch.model_validate(payload)
    payload = batch.model_dump()
    payload["comparisons"] = tuple(
        item.model_copy(update={"structural_spot": Decimal("99")}) for item in batch.comparisons
    )
    with pytest.raises(ValidationError, match="joined scenario"):
        PricingBatch.model_validate(payload)
    payload = batch.model_dump()
    payload["comparisons"] = tuple(
        item.model_copy(update={"direct_forecast_id": "missing-forecast"}) for item in batch.comparisons
    )
    with pytest.raises(ValidationError, match="direct forecast identity"):
        PricingBatch.model_validate(payload)
    with pytest.raises(PricingRejected, match="revalidation"):
        published.publish(batch, health=health, request_mono_ns=request.mono_ns)
    invalid = PricingBatch.model_validate(
        {
            **batch.model_dump(),
            "valid": False,
            "rejection_reasons": ("required scenario mark invalid",),
            "scenario_prices": tuple(
                item.model_copy(update={"valid": False, "theoretical_premium": None, "rejection_reasons": ("synthetic",)})
                for item in batch.scenario_prices
            ),
        }
    )
    with pytest.raises(PricingRejected, match="diagnostic-only"):
        pricing_worker.publish_batch(
            request, invalid, contract=american_contract(), kronos=True, chronos=True
        )
    assert published.snapshot() == ()
    assert published.diagnostic_get(invalid.batch_id, request_mono_ns=request.mono_ns) is not None


def test_deadline_aware_conservative_admission() -> None:
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    health = _health_for(request)
    clock = ReplayClock(request.cutoff_ns)
    fence.publish(health)
    pricing_worker, _published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=clock,
    )
    first = american_contract(instrument_id="SIM-OPT-A", option_symbol="SIM-OPT-A")
    second = american_contract(instrument_id="SIM-OPT-B", option_symbol="SIM-OPT-B")
    third = american_contract(instrument_id="SIM-OPT-C", option_symbol="SIM-OPT-C")
    first_request = request.model_copy(update={"request_id": "req-b", "contract_id": first.instrument_id})
    second_request = request.model_copy(update={"request_id": "req-a", "contract_id": second.instrument_id})
    third_request = request.model_copy(update={"request_id": "req-c", "contract_id": third.instrument_id})
    assert pricing_worker.try_enqueue(
        first_request, first, observed=observed_inputs(first_request, first)
    )
    assert pricing_worker.try_enqueue(
        second_request, second, observed=observed_inputs(second_request, second)
    )
    assert (
        pricing_worker.try_enqueue(third_request, third, observed=observed_inputs(third_request, third))
        is False
    )
    assert "pricing admission capacity exceeded" in pricing_worker.stats.rejection_reasons
    assert pricing_worker._effective_admission_cap() == 2
    queued_ids = [item.request.request_id for item in pricing_worker._queue]
    assert queued_ids == ["req-b", "req-a"]
    chosen = pricing_worker._next_queued_locked()
    assert chosen.request.request_id == "req-a"
    clock.advance_to(request.cutoff_ns + 1_400_000_000)
    late = american_contract()
    assert (
        pricing_worker.try_enqueue(request, late, observed=observed_inputs(request, late)) is False
    )
    assert "pricing deadline cannot cover remaining work" in pricing_worker.stats.rejection_reasons


def test_crr_and_router_reject_unsupported_pricing_conditions() -> None:
    with pytest.raises(PricingRejected, match="non-American"):
        price_crr_american(european_input())
    with pytest.raises(PricingRejected, match="unsupported risk-free rate"):
        price_crr_american(american_input(risk_free_rate=Decimal("-0.01")))
    with pytest.raises(PricingRejected, match="unsupported settlement"):
        build_pricing_input(
            contract=american_contract(settlement_type=SettlementType.CASH),
            spot=Decimal("100"),
            iv=Decimal("0.25"),
            valuation_timestamp_ns=VALUATION,
            config=pricing_config(),
        )
    with pytest.raises(PricingRejected, match="unsupported contract multiplier"):
        build_pricing_input(
            contract=american_contract(contract_multiplier=10),
            spot=Decimal("100"),
            iv=Decimal("0.25"),
            valuation_timestamp_ns=VALUATION,
            config=pricing_config(),
        )


def _identity_batch():
    forecasting = load_config(ROOT / "config" / "system.yaml").forecasting
    pricing = pricing_config()
    request = synthetic_request()
    fence = ForecastHealthFence()
    registry = ForecastRegistry(health=fence)
    clock = ReplayClock(request.cutoff_ns)
    health = _health_for(request)
    _publish_complete(request, forecasting, health, fence, registry, clock)
    pricing_worker, published = make_pricing_worker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        health=fence,
        clock=clock,
    )
    batch = pricing_worker.compute_batch(
        request,
        american_contract(),
        observed=observed_inputs(request, american_contract()),
        kronos=True,
        chronos=True,
    )
    return forecasting, request, health, clock, pricing_worker, published, batch


def test_valid_batch_rejects_omitted_horizon() -> None:
    _forecasting, _request, _health, _clock, _worker, _published, batch = _identity_batch()
    assert batch.valid
    dropped = batch.expected_horizons[-1]
    payload = batch.model_dump()
    payload["scenarios"] = tuple(item for item in batch.scenarios if item.horizon_seconds != dropped)
    payload["scenario_prices"] = tuple(
        item
        for item in batch.scenario_prices
        if item.scenario_id in {scenario.scenario_id for scenario in payload["scenarios"]}
    )
    payload["comparisons"] = tuple(item for item in batch.comparisons if item.horizon_seconds != dropped)
    with pytest.raises(ValidationError, match="complete expected horizon"):
        PricingBatch.model_validate(payload)


def test_publication_rejects_wrong_existing_direct_forecast() -> None:
    _forecasting, request, health, _clock, pricing_worker, published, batch = _identity_batch()
    wrong_id = next(item for item in batch.forecast_ids if item != batch.comparisons[0].direct_forecast_id)
    mutated = batch.model_copy(
        update={
            "comparisons": tuple(
                item.model_copy(update={"direct_forecast_id": wrong_id}) if item.horizon_seconds == batch.comparisons[0].horizon_seconds else item
                for item in batch.comparisons
            )
        }
    )
    with pytest.raises(PricingRejected, match="direct forecast identity"):
        pricing_worker.publish_batch(
            request, mutated, contract=american_contract(), kronos=True, chronos=True
        )
    assert published.snapshot() == ()
    assert published.get(mutated.batch_id, request_mono_ns=request.mono_ns) is None


def test_publication_rejects_mutated_scenario_quantile_values() -> None:
    _forecasting, request, _health, _clock, pricing_worker, published, batch = _identity_batch()
    non_median = next(
        item
        for item in batch.scenarios
        if not (item.spot_quantile == Decimal("0.5") and item.iv_quantile == Decimal("0.5"))
    )
    mutated = batch.model_copy(
        update={
            "scenarios": tuple(
                item.model_copy(update={"future_spot": item.future_spot + Decimal("1")})
                if item.scenario_id == non_median.scenario_id
                else item
                for item in batch.scenarios
            )
        }
    )
    with pytest.raises(PricingRejected, match="source Kronos quantile"):
        pricing_worker.publish_batch(
            request, mutated, contract=american_contract(), kronos=True, chronos=True
        )
    assert published.snapshot() == ()
    assert published.get(mutated.batch_id, request_mono_ns=request.mono_ns) is None


def test_publication_rejects_self_declared_request_policy() -> None:
    _forecasting, request, _health, _clock, pricing_worker, published, batch = _identity_batch()
    mutated = batch.model_copy(update={"max_path_length": batch.max_path_length + 1})
    with pytest.raises(PricingRejected, match="max path length"):
        pricing_worker.publish_batch(
            request, mutated, contract=american_contract(), kronos=True, chronos=True
        )
    policy = batch.model_copy(update={"inference_policy": InferencePolicy.SINGLE_HORIZON})
    with pytest.raises(PricingRejected, match="inference policy"):
        pricing_worker.publish_batch(
            request, policy, contract=american_contract(), kronos=True, chronos=True
        )
    assert published.snapshot() == ()


def test_v1_trade_eligibility_rejects_remaining_cash_ex_date() -> None:
    schedule = (DividendEvent(ex_timestamp_ns=VALUATION + 30_000_000_000, amount="1.00"),)
    with pytest.raises(PricingRejected, match="cash ex-date"):
        require_v1_trade_eligible_dividends(
            schedule,
            as_of_ns=VALUATION,
            contractual_expiration_ns=MULTI_DAY_EXPIRY,
            schedule_kind="discrete_schedule",
        )
    require_v1_trade_eligible_dividends(
        (),
        as_of_ns=VALUATION,
        contractual_expiration_ns=MULTI_DAY_EXPIRY,
        schedule_kind="discrete_schedule",
    )
    with pytest.raises(PricingRejected, match="unknown"):
        require_v1_trade_eligible_dividends(
            (),
            as_of_ns=VALUATION,
            contractual_expiration_ns=MULTI_DAY_EXPIRY,
            schedule_kind="unknown",
        )
    diagnostic = price_crr_american(
        american_input(
            dividend_yield=None,
            dividend_schedule=schedule,
            dividend_schedule_kind="discrete_schedule",
            dividend_assumption_version="synthetic-discrete-v1",
        )
    )
    assert diagnostic.valid


def _advance_on_final_revalidation(pricing_worker, clock, advance_to_ns: int) -> None:
    original = pricing_worker._revalidate_forecasts

    def wrapped(*args, **kwargs):
        inner = original(*args, **kwargs)
        calls = {"n": 0}

        def check(now_ns: int, now_mono_ns: int):
            calls["n"] += 1
            result = inner(now_ns, now_mono_ns)
            if calls["n"] == 2:
                clock.advance_to(advance_to_ns)
            return result

        return check

    pricing_worker._revalidate_forecasts = wrapped  # type: ignore[method-assign]


def test_publication_rejects_clock_advance_during_final_revalidation() -> None:
    forecasting, request, health, clock, pricing_worker, published, batch = _identity_batch()
    _ = (forecasting, health)
    _advance_on_final_revalidation(pricing_worker, clock, request.cutoff_ns + 2_000_000_001)
    with pytest.raises(PricingRejected, match="stale|decision_end|expired"):
        pricing_worker.publish_batch(
            request, batch, contract=american_contract(), kronos=True, chronos=True
        )
    assert published.snapshot() == ()
    assert published.get(batch.batch_id, request_mono_ns=request.mono_ns) is None


def test_publication_rejects_decision_end_during_final_revalidation() -> None:
    forecasting, request, health, clock, pricing_worker, published, batch = _identity_batch()
    _ = (forecasting, health)
    _advance_on_final_revalidation(pricing_worker, clock, american_contract().decision_end_ns)
    with pytest.raises(PricingRejected, match="stale|decision_end|expired"):
        pricing_worker.publish_batch(
            request, batch, contract=american_contract(), kronos=True, chronos=True
        )
    assert published.snapshot() == ()
    assert published.get(batch.batch_id, request_mono_ns=request.mono_ns) is None

