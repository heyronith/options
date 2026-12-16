"""Contract-appropriate pricing router. American contracts never silently become European."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.config import PricingConfig
from optionsbeta.core.schemas import ExerciseStyle, OptionContract, OptionRight
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.opengreeks_engine import price_european
from optionsbeta.pricing.quantlib_engine import price_american
from optionsbeta.pricing.timeconv import TIME_CONVENTION_ID, REMAINING_SESSION_PROXY_ID, time_to_expiry
from optionsbeta.pricing.types import DividendEvent, PricingInput, PricingResult


def build_pricing_input(
    *,
    contract: OptionContract,
    spot: Decimal,
    iv: Decimal,
    valuation_timestamp_ns: int,
    config: PricingConfig,
    dividend_schedule: tuple[DividendEvent, ...] = (),
    forecast_ids: tuple[str, ...] = (),
    inference_policy_id=None,
    max_path_length: int | None = None,
    contractual_expiration_ns: int | None = None,
) -> PricingInput:
    if not config.enabled:
        raise PricingRejected("pricing is disabled")
    if config.risk_free_rate is None or not config.rate_assumption_version:
        raise PricingRejected("risk-free rate assumption missing")
    if contract.exercise_style is None:
        raise PricingRejected("exercise style missing")
    if contract.contract_multiplier is None:
        raise PricingRejected("contract multiplier missing")
    expiration = contractual_expiration_ns or (
        contract.equity_terms.expiration_ns if contract.equity_terms else contract.expiration_timestamp_ns
    )
    clocks = time_to_expiry(
        valuation_timestamp_ns=valuation_timestamp_ns,
        decision_end_ns=contract.decision_end_ns,
        contractual_expiration_ns=expiration,
    )
    if config.dividend_assumption == "fail_closed" and config.dividend_yield is None and not dividend_schedule:
        raise PricingRejected("dividend assumption missing")
    if config.dividend_assumption == "explicit_synthetic" and config.dividend_yield is None and not dividend_schedule:
        raise PricingRejected("explicit synthetic dividend assumption missing")
    if config.dividend_yield is not None and dividend_schedule:
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    dividend_version = config.dividend_assumption_version or config.dividend_assumption
    return PricingInput(
        instrument_id=contract.instrument_id,
        exercise_style=contract.exercise_style,
        option_type=contract.right,
        spot=spot,
        strike=contract.strike,
        iv=iv,
        valuation_timestamp_ns=valuation_timestamp_ns,
        decision_end_ns=contract.decision_end_ns,
        contractual_expiration_ns=expiration,
        time_to_expiry_years=clocks.economic_maturity_years,
        economic_maturity_years=clocks.economic_maturity_years,
        remaining_session_proxy_years=clocks.remaining_session_proxy_years,
        remaining_session_ns=clocks.remaining_session_ns,
        time_convention_id=TIME_CONVENTION_ID,
        remaining_session_proxy_id=REMAINING_SESSION_PROXY_ID,
        risk_free_rate=config.risk_free_rate,
        rate_assumption_version=config.rate_assumption_version,
        dividend_yield=None if dividend_schedule else config.dividend_yield,
        dividend_schedule=dividend_schedule,
        dividend_assumption_version=dividend_version,
        multiplier=contract.contract_multiplier,
        contract_terms_digest=contract.equity_terms.source_revision if contract.equity_terms else contract.instrument_id,
        forecast_ids=forecast_ids,
        inference_policy_id=inference_policy_id,
        max_path_length=max_path_length,
        synthetic=True,
    )


def price_contract(inp: PricingInput) -> tuple[PricingResult, PricingResult | None]:
    if inp.exercise_style is ExerciseStyle.AMERICAN:
        structural = price_american(inp)
        comparison = None
        if not inp.dividend_schedule:
            comparison = price_european(inp, role="european_comparison")
        return structural, comparison
    if inp.exercise_style is ExerciseStyle.EUROPEAN:
        structural = price_european(inp, role="european_structural")
        return structural, None
    raise PricingRejected("unsupported exercise style")


def rejected_result(instrument_id: str, reasons: tuple[str, ...], model: str) -> PricingResult:
    from optionsbeta.pricing.opengreeks_engine import unavailable_greek

    return PricingResult(
        instrument_id=instrument_id,
        delta=unavailable_greek("per_1.00_underlying", "rejected"),
        gamma=unavailable_greek("per_1.00_underlying_squared", "rejected"),
        theta_per_calendar_day=unavailable_greek("per_calendar_day", "rejected"),
        theta_per_year=unavailable_greek("per_year", "rejected"),
        vega_per_unit_vol=unavailable_greek("per_1.00_volatility", "rejected"),
        vega_per_vol_point=unavailable_greek("per_0.01_volatility", "rejected"),
        rho_per_unit_rate=unavailable_greek("per_1.00_rate", "rejected"),
        rho_per_percent=unavailable_greek("per_0.01_rate", "rejected"),
        pricing_model=model,
        engine_version="none",
        engine_role="rejected",
        computation_latency_ms=Decimal("0"),
        valid=False,
        rejection_reasons=reasons,
    )


_ = OptionRight
