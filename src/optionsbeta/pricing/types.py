"""Internal pricing and scenario snapshots. Theoretical marks are not executable quotes."""

from __future__ import annotations

from decimal import Decimal

from pydantic import Field, model_validator

from optionsbeta.core.schemas import (
    DecimalValue,
    ExerciseStyle,
    ImmutableModel,
    NonNegativeDecimal,
    OptionRight,
    PositiveDecimal,
    TimestampNs,
)
from optionsbeta.intelligence.forecast_types import InferencePolicy


class DividendEvent(ImmutableModel):
    ex_timestamp_ns: TimestampNs
    amount: NonNegativeDecimal


class PricingInput(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    exercise_style: ExerciseStyle
    option_type: OptionRight
    spot: PositiveDecimal
    strike: PositiveDecimal
    iv: PositiveDecimal
    valuation_timestamp_ns: TimestampNs
    decision_end_ns: TimestampNs
    contractual_expiration_ns: TimestampNs
    time_to_expiry_years: PositiveDecimal
    economic_maturity_years: PositiveDecimal
    remaining_session_proxy_years: NonNegativeDecimal
    remaining_session_ns: int = Field(strict=True, ge=0)
    time_convention_id: str = Field(min_length=1)
    remaining_session_proxy_id: str = Field(min_length=1)
    risk_free_rate: DecimalValue
    rate_assumption_version: str = Field(min_length=1)
    dividend_yield: NonNegativeDecimal | None = None
    dividend_schedule: tuple[DividendEvent, ...] = ()
    dividend_assumption_version: str = Field(min_length=1)
    multiplier: int = Field(strict=True, gt=0)
    contract_terms_digest: str = Field(min_length=1)
    forecast_ids: tuple[str, ...] = ()
    inference_policy_id: InferencePolicy | None = None
    max_path_length: int | None = Field(default=None, strict=True, ge=1)
    synthetic: bool = True

    @model_validator(mode="after")
    def synthetic_and_dividends(self) -> PricingInput:
        if not self.synthetic:
            raise ValueError("Phase 5 pricing inputs must be marked synthetic")
        if self.dividend_yield is not None and self.dividend_schedule:
            raise ValueError("continuous yield and discrete dividends cannot be double-counted")
        if any(not isinstance(item, DividendEvent) for item in self.dividend_schedule):
            raise ValueError("dividend schedule items must be DividendEvent records")
        if self.valuation_timestamp_ns >= self.decision_end_ns:
            raise ValueError("no price at or after decision_end")
        return self


class LabeledGreek(ImmutableModel):
    value: DecimalValue | None
    unit: str = Field(min_length=1)
    source: str = Field(min_length=1)


class PricingResult(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    theoretical_price: DecimalValue | None = None
    contract_theoretical_price: DecimalValue | None = None
    intrinsic: DecimalValue | None = None
    extrinsic: DecimalValue | None = None
    delta: LabeledGreek
    gamma: LabeledGreek
    theta_per_calendar_day: LabeledGreek
    theta_per_year: LabeledGreek
    vega_per_unit_vol: LabeledGreek
    vega_per_vol_point: LabeledGreek
    rho_per_unit_rate: LabeledGreek
    rho_per_percent: LabeledGreek
    pricing_model: str = Field(min_length=1)
    engine_version: str = Field(min_length=1)
    engine_role: str = Field(min_length=1)
    computation_latency_ms: NonNegativeDecimal
    valid: bool
    rejection_reasons: tuple[str, ...] = ()
    time_to_expiry_years: DecimalValue | None = None
    quantlib_date_level_years: DecimalValue | None = None
    limitations: tuple[str, ...] = (
        "theoretical mark is not an executable bid or ask",
        "synthetic engineering output",
        "not a calibrated signal",
    )

    @model_validator(mode="after")
    def theoretical_is_not_a_quote(self) -> PricingResult:
        if self.valid and self.theoretical_price is None:
            raise ValueError("valid pricing result requires a theoretical price")
        return self


class JointScenario(ImmutableModel):
    scenario_id: str = Field(min_length=1)
    forecast_ids: tuple[str, ...]
    as_of_ns: TimestampNs
    target_timestamp_ns: TimestampNs
    horizon_seconds: int = Field(strict=True, gt=0)
    future_spot: PositiveDecimal
    future_iv: PositiveDecimal
    spot_quantile: DecimalValue
    iv_quantile: DecimalValue
    dependence_model_version: str = Field(min_length=1)
    probability_weight: DecimalValue | None = None
    assumptions_version: str = Field(min_length=1)
    synthetic: bool = True

    @model_validator(mode="after")
    def unweighted_sensitivity_only(self) -> JointScenario:
        if not self.synthetic:
            raise ValueError("Phase 5 scenarios must be marked synthetic")
        if self.probability_weight is not None:
            raise ValueError("probability_weight stays unset until a calibrated dependence model exists")
        return self


class ScenarioPrice(ImmutableModel):
    scenario_id: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    theoretical_premium: DecimalValue | None = None
    estimated_future_bid: DecimalValue | None = None
    estimated_future_ask: DecimalValue | None = None
    assumptions_version: str = Field(min_length=1)
    valid: bool
    rejection_reasons: tuple[str, ...] = ()

    @model_validator(mode="after")
    def bids_stay_null(self) -> ScenarioPrice:
        if self.estimated_future_bid is not None or self.estimated_future_ask is not None:
            raise ValueError("Phase 5 does not invent executable future bid/ask")
        return self


class StructuralDirectComparison(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    horizon_seconds: int = Field(strict=True, gt=0)
    structural_theoretical: DecimalValue | None = None
    direct_chronos_premium: DecimalValue | None = None
    averaged: bool = False
    notes: tuple[str, ...] = (
        "structural reprice and direct Chronos observed-mid remain separate",
        "direct observed-mid is not executable premium",
    )

    @model_validator(mode="after")
    def no_average(self) -> StructuralDirectComparison:
        if self.averaged:
            raise ValueError("structural and direct forecasts are not averaged")
        return self
