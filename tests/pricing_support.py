"""Labeled synthetic pricing fixtures. Not observed market records."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from conftest import contract

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.core.schemas import EquityTerms, ExerciseStyle, OptionContract, OptionRight, SettlementType
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.health import ForecastHealthFence
from optionsbeta.market_data.sessions import instant
from optionsbeta.pricing.registry import PricingRegistry
from optionsbeta.pricing.timeconv import time_to_expiry
from optionsbeta.pricing.types import ObservedPricingInputs, PricingInput
from optionsbeta.pricing.worker import PricingWorker

SESSION = date(2026, 12, 14)
VALUATION = instant(SESSION, 10, 0)
DECISION_END = instant(SESSION, 16, 0)
MULTI_DAY_EXPIRY = instant(date(2026, 12, 18), 23, 59)
ZERO_DTE_EXPIRY = instant(SESSION, 23, 59)


def pricing_config(**changes) -> PricingConfig:
    payload = dict(
        enabled=True,
        risk_free_rate=Decimal("0.05"),
        rate_assumption_version="synthetic-rate-v1",
        dividend_assumption="explicit_synthetic",
        dividend_schedule_kind="continuous_yield",
        dividend_yield=Decimal("0"),
        dividend_assumption_version="synthetic-zero-yield-v1",
    )
    payload.update(changes)
    return PricingConfig(**payload)


def american_contract(**changes) -> OptionContract:
    terms = EquityTerms(
        source_revision="synthetic-american-v1",
        underlying_id="SIM",
        clearing_method="PHYSICAL",
        effective_ns=instant(SESSION, 0),
        last_regular_ns=DECISION_END,
        last_curb_ns=DECISION_END + 15 * 60 * 1_000_000_000,
        expiration_ns=MULTI_DAY_EXPIRY,
        low_tick="0.01",
        high_tick="0.05",
        threshold="3",
    )
    fields = dict(
        instrument_id="SIM-OPT",
        option_symbol="SIM-OPT",
        underlying="SIM",
        strike="100",
        expiration_timestamp_ns=MULTI_DAY_EXPIRY,
        right=OptionRight.CALL,
        exercise_style=ExerciseStyle.AMERICAN,
        settlement_type=SettlementType.PHYSICAL,
        contract_multiplier=100,
        equity_terms=terms,
        tradable=True,
    )
    fields.update(changes)
    return OptionContract(**fields)


def european_input(**changes) -> PricingInput:
    clocks = time_to_expiry(
        valuation_timestamp_ns=VALUATION,
        decision_end_ns=DECISION_END,
        contractual_expiration_ns=MULTI_DAY_EXPIRY,
    )
    payload = dict(
        instrument_id="SIM-EU",
        exercise_style="EUROPEAN",
        option_type="CALL",
        spot="100",
        strike="100",
        iv="0.25",
        valuation_timestamp_ns=VALUATION,
        decision_end_ns=DECISION_END,
        contractual_expiration_ns=MULTI_DAY_EXPIRY,
        time_to_expiry_years=clocks.economic_maturity_years,
        economic_maturity_years=clocks.economic_maturity_years,
        remaining_session_proxy_years=clocks.remaining_session_proxy_years,
        remaining_session_ns=clocks.remaining_session_ns,
        time_convention_id=clocks.time_convention_id,
        remaining_session_proxy_id=clocks.remaining_session_proxy_id,
        risk_free_rate="0.05",
        rate_assumption_version="synthetic-rate-v1",
        dividend_yield="0",
        dividend_schedule_kind="continuous_yield",
        dividend_assumption_version="synthetic-zero-yield-v1",
        multiplier=100,
        contract_terms_digest="synthetic-european-v1",
        synthetic=True,
    )
    payload.update(changes)
    return PricingInput(**payload)


def american_input(**changes) -> PricingInput:
    base = european_input(
        instrument_id="SIM-OPT",
        exercise_style="AMERICAN",
        contract_terms_digest="synthetic-american-v1",
    )
    return base.model_copy(update=changes)


def observed_inputs(request, contract, *, spot="100", iv="0.25") -> ObservedPricingInputs:
    return ObservedPricingInputs(
        cutoff_ns=request.cutoff_ns,
        underlying_id=request.symbol,
        contract_id=contract.instrument_id,
        spot=spot,
        spot_timestamp_ns=request.cutoff_ns,
        spot_available_ns=request.cutoff_ns,
        iv=iv,
        iv_timestamp_ns=request.cutoff_ns,
        iv_available_ns=request.cutoff_ns,
        synthetic=True,
    )


def make_pricing_worker(
    *,
    pricing: PricingConfig,
    forecasting: ForecastingConfig,
    registry: ForecastRegistry,
    health: ForecastHealthFence,
    clock,
) -> tuple[PricingWorker, PricingRegistry]:
    published = PricingRegistry(
        health=health,
        max_items=max(pricing.cache_max_items, 1),
        request_max_age_ms=pricing.request_max_age_ms,
        clock=clock,
    )
    worker = PricingWorker(
        pricing=pricing,
        forecasting=forecasting,
        registry=registry,
        published=published,
        health=health,
        clock=clock,
    )
    return worker, published


_ = contract
