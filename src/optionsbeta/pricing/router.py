"""Contract-appropriate pricing router. American contracts never silently become European."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.config import PricingConfig
from optionsbeta.core.schemas import ExerciseStyle, OptionContract, OptionRight, SettlementType
from optionsbeta.pricing.crr_engine import price_crr_american
from optionsbeta.pricing.dividends import remaining_dividend_schedule, require_supported_dividend_schedule
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.identity import contract_terms_digest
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
    synthetic: bool = True,
) -> PricingInput:
    if not config.enabled:
        raise PricingRejected("pricing is disabled")
    if config.risk_free_rate is None or not config.rate_assumption_version:
        raise PricingRejected("risk-free rate assumption missing")
    if contract.exercise_style is None:
        raise PricingRejected("exercise style missing")
    if contract.settlement_type is not SettlementType.PHYSICAL:
        raise PricingRejected("unsupported settlement type")
    if contract.contract_multiplier != 100:
        raise PricingRejected("unsupported contract multiplier")
    expiration = contractual_expiration_ns or (
        contract.equity_terms.expiration_ns if contract.equity_terms else contract.expiration_timestamp_ns
    )
    clocks = time_to_expiry(
        valuation_timestamp_ns=valuation_timestamp_ns,
        decision_end_ns=contract.decision_end_ns,
        contractual_expiration_ns=expiration,
    )
    if config.dividend_assumption == "fail_closed" or config.dividend_schedule_kind == "unknown":
        raise PricingRejected("dividend assumption missing")
    if not config.dividend_assumption_version:
        raise PricingRejected("dividend assumption version missing")
    if config.dividend_schedule_kind == "continuous_yield" and config.dividend_yield is None:
        raise PricingRejected("continuous yield assumption missing")
    if config.dividend_schedule_kind == "continuous_yield" and dividend_schedule:
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    if config.dividend_schedule_kind == "discrete_schedule" and config.dividend_yield not in (None, Decimal("0")):
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    if config.dividend_yield is not None and dividend_schedule:
        raise PricingRejected("continuous yield and discrete dividends cannot be double-counted")
    require_supported_dividend_schedule(dividend_schedule, contractual_expiration_ns=expiration)
    remaining = remaining_dividend_schedule(dividend_schedule, as_of_ns=valuation_timestamp_ns)
    dividend_version = config.dividend_assumption_version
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
        dividend_yield=None if config.dividend_schedule_kind == "discrete_schedule" else config.dividend_yield,
        dividend_schedule=remaining if config.dividend_schedule_kind == "discrete_schedule" else (),
        dividend_schedule_kind=config.dividend_schedule_kind,
        dividend_assumption_version=dividend_version,
        multiplier=contract.contract_multiplier,
        contract_terms_digest=contract_terms_digest(contract),
        forecast_ids=forecast_ids,
        inference_policy_id=inference_policy_id,
        max_path_length=max_path_length,
        synthetic=synthetic,
    )


def price_contract(
    inp: PricingInput, *, crr_steps: int = 200
) -> tuple[PricingResult, PricingResult | None, PricingResult | None, str | None]:
    if inp.exercise_style is ExerciseStyle.AMERICAN:
        structural = price_crr_american(inp, steps=crr_steps)
        comparison = None
        if inp.dividend_schedule_kind != "discrete_schedule" or not inp.dividend_schedule:
            comparison_input = inp
            if inp.dividend_yield is None:
                comparison_input = inp.model_copy(update={"dividend_yield": Decimal("0")})
            comparison = price_european(comparison_input, role="european_comparison")
        date_level = None
        date_level_rejection = None
        try:
            date_level = price_american(inp)
        except PricingRejected as exc:
            date_level_rejection = str(exc)
        return structural, comparison, date_level, date_level_rejection
    if inp.exercise_style is ExerciseStyle.EUROPEAN:
        structural = price_european(inp, role="european_structural")
        return structural, None, None, None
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
