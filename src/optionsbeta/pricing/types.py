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

SCENARIO_GRID = (Decimal("0.1"), Decimal("0.5"), Decimal("0.9"))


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
    dividend_schedule_kind: str = Field(min_length=1)
    dividend_assumption_version: str = Field(min_length=1)
    multiplier: int = Field(strict=True, gt=0)
    contract_terms_digest: str = Field(min_length=1)
    forecast_ids: tuple[str, ...] = ()
    inference_policy_id: InferencePolicy | None = None
    max_path_length: int | None = Field(default=None, strict=True, ge=1)
    synthetic: bool = True

    @model_validator(mode="after")
    def synthetic_and_dividends(self) -> PricingInput:
        if not isinstance(self.synthetic, bool):
            raise ValueError("pricing input synthetic flag must be boolean")
        if self.dividend_schedule_kind not in {"unknown", "continuous_yield", "discrete_schedule"}:
            raise ValueError("unsupported dividend schedule kind")
        if self.dividend_schedule_kind == "unknown":
            raise ValueError("unknown dividend schedule fails closed")
        if self.dividend_schedule_kind == "continuous_yield" and self.dividend_yield is None:
            raise ValueError("continuous yield assumption requires a yield")
        if self.dividend_schedule_kind == "continuous_yield" and self.dividend_schedule:
            raise ValueError("continuous yield and discrete dividends cannot be double-counted")
        if self.dividend_schedule_kind == "discrete_schedule" and self.dividend_yield not in (None, Decimal("0")):
            raise ValueError("continuous yield and discrete dividends cannot be double-counted")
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
        if not isinstance(self.synthetic, bool):
            raise ValueError("scenario synthetic flag must be boolean")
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


class ObservedPricingInputs(ImmutableModel):
    cutoff_ns: TimestampNs
    underlying_id: str = Field(min_length=1)
    contract_id: str = Field(min_length=1)
    spot: PositiveDecimal
    spot_timestamp_ns: TimestampNs
    spot_available_ns: TimestampNs
    iv: PositiveDecimal
    iv_timestamp_ns: TimestampNs
    iv_available_ns: TimestampNs
    synthetic: bool = True

    @model_validator(mode="after")
    def bound_to_cutoff(self) -> ObservedPricingInputs:
        if not isinstance(self.synthetic, bool):
            raise ValueError("observed pricing synthetic flag must be boolean")
        for stamp, available, name in (
            (self.spot_timestamp_ns, self.spot_available_ns, "spot"),
            (self.iv_timestamp_ns, self.iv_available_ns, "iv"),
        ):
            if available < stamp:
                raise ValueError(f"{name} availability cannot precede the observation timestamp")
            if stamp > self.cutoff_ns or available > self.cutoff_ns:
                raise ValueError(f"{name} observation leaks past the pricing cutoff")
        return self


class StructuralDirectComparison(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    horizon_seconds: int = Field(strict=True, gt=0)
    target_timestamp_ns: TimestampNs
    comparison_kind: str = Field(min_length=1)
    structural_scenario_id: str = Field(min_length=1)
    direct_forecast_id: str = Field(min_length=1)
    structural_spot: PositiveDecimal
    structural_iv: PositiveDecimal
    structural_theoretical: DecimalValue | None = None
    direct_chronos_premium: DecimalValue | None = None
    averaged: bool = False
    notes: tuple[str, ...] = (
        "structural reprice and direct Chronos observed-mid remain separate",
        "median-spot/median-IV scenario is a labeled comparison, not an expected premium",
        "direct observed-mid is not executable premium",
    )

    @model_validator(mode="after")
    def no_average(self) -> StructuralDirectComparison:
        if self.averaged:
            raise ValueError("structural and direct forecasts are not averaged")
        if self.comparison_kind != "median_spot_median_iv_scenario_v1":
            raise ValueError("unsupported structural comparison kind")
        return self


class PricingBatch(ImmutableModel):
    batch_id: str = Field(min_length=1)
    request_id: str = Field(min_length=1)
    request_digest: str = Field(min_length=64, max_length=64)
    contract_id: str = Field(min_length=1)
    underlying_id: str = Field(min_length=1)
    contract_terms_digest: str = Field(min_length=1)
    forecast_ids: tuple[str, ...]
    kronos_model: str = Field(min_length=1)
    chronos_model: str = Field(min_length=1)
    expected_horizons: tuple[int, ...] = ()
    inference_policy: InferencePolicy
    max_path_length: int = Field(strict=True, ge=1)
    cutoff_ns: TimestampNs
    request_mono_ns: int = Field(strict=True, ge=0)
    health_epoch: int = Field(strict=True, ge=0)
    run_id: str = Field(min_length=1)
    clock_domain: str = Field(min_length=1)
    generation: int = Field(strict=True, ge=0)
    stream_generation: int = Field(strict=True, ge=0)
    revision: int = Field(strict=True, ge=0)
    observed: ObservedPricingInputs
    rate_assumption_version: str = Field(min_length=1)
    dividend_assumption: str = Field(min_length=1)
    dividend_schedule_kind: str = Field(min_length=1)
    dividend_assumption_version: str = Field(min_length=1)
    input_identity: str = Field(min_length=64, max_length=64)
    decision_end_ns: TimestampNs
    contractual_expiration_ns: TimestampNs
    earliest_forecast_valid_until_ns: TimestampNs
    earliest_forecast_valid_until_mono_ns: int = Field(strict=True, ge=0)
    engine_steps: int = Field(strict=True, ge=1)
    risk_free_rate: DecimalValue
    dividend_yield: NonNegativeDecimal | None = None
    dividend_schedule: tuple[DividendEvent, ...] = ()
    base: PricingResult
    european_comparison: PricingResult | None = None
    date_level_reference: PricingResult | None = None
    date_level_reference_rejection: str | None = None
    scenarios: tuple[JointScenario, ...] = ()
    scenario_prices: tuple[ScenarioPrice, ...] = ()
    comparisons: tuple[StructuralDirectComparison, ...] = ()
    compute_timestamp_ns: TimestampNs
    compute_mono_ns: int = Field(strict=True, ge=0)
    publication_timestamp_ns: TimestampNs | None = None
    publication_mono_ns: int | None = Field(default=None, strict=True, ge=0)
    valid: bool
    rejection_reasons: tuple[str, ...] = ()
    synthetic: bool = True

    @model_validator(mode="after")
    def complete_and_synthetic(self) -> PricingBatch:
        if not isinstance(self.synthetic, bool):
            raise ValueError("pricing batch synthetic flag must be boolean")
        if (self.publication_timestamp_ns is None) != (self.publication_mono_ns is None):
            raise ValueError("publication timestamps must both be present or both absent")
        if self.decision_end_ns > self.contractual_expiration_ns:
            raise ValueError("decision_end cannot follow contractual expiration")
        scenario_ids = [item.scenario_id for item in self.scenarios]
        if len(scenario_ids) != len(set(scenario_ids)):
            raise ValueError("scenario IDs must be unique")
        priced_ids = [item.scenario_id for item in self.scenario_prices]
        if len(priced_ids) != len(set(priced_ids)):
            raise ValueError("scenario price IDs must be unique")
        horizons = {item.horizon_seconds for item in self.scenarios}
        comparison_horizons = [item.horizon_seconds for item in self.comparisons]
        if comparison_horizons and set(comparison_horizons) != horizons:
            raise ValueError("comparisons must cover every scenario horizon")
        if len(comparison_horizons) != len(set(comparison_horizons)):
            raise ValueError("comparisons must have unique horizons")
        prices_by_id = {item.scenario_id: item for item in self.scenario_prices}
        for comparison in self.comparisons:
            matches = [
                item
                for item in self.scenarios
                if item.scenario_id == comparison.structural_scenario_id
            ]
            if len(matches) != 1:
                raise ValueError("comparison scenario ID is not in the priced set")
            scenario = matches[0]
            if scenario.target_timestamp_ns != comparison.target_timestamp_ns:
                raise ValueError("comparison target does not match the scenario target")
            if scenario.horizon_seconds != comparison.horizon_seconds:
                raise ValueError("comparison horizon does not match the scenario horizon")
            if comparison.structural_spot != scenario.future_spot or comparison.structural_iv != scenario.future_iv:
                raise ValueError("comparison inputs must match the joined scenario")
            if comparison.direct_forecast_id not in self.forecast_ids:
                raise ValueError("comparison direct forecast identity is not in the priced forecast set")
            if comparison.instrument_id != self.contract_id:
                raise ValueError("comparison contract identity mismatch")
            priced = prices_by_id.get(scenario.scenario_id)
            if (
                self.valid
                and priced is not None
                and priced.theoretical_premium != comparison.structural_theoretical
            ):
                raise ValueError("comparison structural mark must match the median scenario price")
        if not self.valid:
            if not self.rejection_reasons and self.base.valid and all(item.valid for item in self.scenario_prices):
                raise ValueError("invalid pricing batch requires an explicit invalid status")
            return self
        if not self.base.valid or self.base.theoretical_price is None:
            raise ValueError("valid pricing batch requires a valid base mark")
        if self.scenarios:
            if not self.expected_horizons:
                raise ValueError("valid scenario batch requires the expected horizon set")
            if set(horizons) != set(self.expected_horizons) or tuple(sorted(self.expected_horizons)) != self.expected_horizons:
                raise ValueError("valid pricing batch requires the complete expected horizon set")
            if not self.scenario_prices or not self.comparisons:
                raise ValueError("valid scenario batch requires complete scenario prices and comparisons")
            if set(priced_ids) != set(scenario_ids) or len(priced_ids) != len(scenario_ids):
                raise ValueError("valid pricing batch requires the exact scenario price set")
            expected_grid = {(spot, iv) for spot in SCENARIO_GRID for iv in SCENARIO_GRID}
            for horizon in self.expected_horizons:
                horizon_scenarios = [item for item in self.scenarios if item.horizon_seconds == horizon]
                grid = {(item.spot_quantile, item.iv_quantile) for item in horizon_scenarios}
                if len(horizon_scenarios) != len(SCENARIO_GRID) * len(SCENARIO_GRID) or grid != expected_grid:
                    raise ValueError("valid pricing batch requires the complete scenario grid")
                for scenario in horizon_scenarios:
                    if len(scenario.forecast_ids) != 2 or any(item not in self.forecast_ids for item in scenario.forecast_ids):
                        raise ValueError("scenario source forecast IDs must be the priced Kronos and Chronos records")
            if any(not item.valid or item.theoretical_premium is None for item in self.scenario_prices):
                raise ValueError("valid pricing batch requires every required scenario mark")
            if len(self.comparisons) != len(horizons):
                raise ValueError("valid pricing batch requires a comparison for every scenario horizon")
            if any(
                item.structural_theoretical is None or item.direct_chronos_premium is None
                for item in self.comparisons
            ):
                raise ValueError("valid pricing batch requires every structural and direct comparison mark")
            for comparison in self.comparisons:
                medians = [
                    item
                    for item in self.scenarios
                    if item.horizon_seconds == comparison.horizon_seconds
                    and item.spot_quantile == Decimal("0.5")
                    and item.iv_quantile == Decimal("0.5")
                ]
                if len(medians) != 1 or comparison.structural_scenario_id != medians[0].scenario_id:
                    raise ValueError("comparison must use the median spot/IV scenario")
        remaining_cash = tuple(
            item
            for item in self.dividend_schedule
            if self.cutoff_ns < item.ex_timestamp_ns <= self.contractual_expiration_ns
        )
        if remaining_cash:
            raise ValueError(
                "valid pricing batch cannot include a scheduled cash ex-date in remaining contractual life"
            )
        return self

