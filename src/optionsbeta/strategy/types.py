"""Identity-bound research types. Marks are not executable prices."""

from __future__ import annotations

from decimal import Decimal
from enum import StrEnum

from pydantic import Field

from optionsbeta.core.schemas import (
    DecimalValue,
    ImmutableModel,
    NonNegativeDecimal,
    NonNegativeInt,
    PositiveDecimal,
    TimestampNs,
)


class DecisionKind(StrEnum):
    ABSTAIN = "ABSTAIN"
    RESEARCH_PAPER_CANDIDATE = "RESEARCH_PAPER_CANDIDATE"
    NO_TRADE = "NO_TRADE"


class FillStatus(StrEnum):
    FILLED = "filled"
    PARTIAL = "partial"
    UNFILLED = "unfilled"
    TIMEOUT = "timeout"
    REJECTED = "rejected"
    CANCELLED = "cancelled"
    NO_QUOTE_EVIDENCE = "no_quote_evidence"
    UNRESOLVED_EXIT = "unresolved_exit"


class ExitReason(StrEnum):
    TIME_LIMIT = "TIME_LIMIT"
    SESSION_CLOSE = "SESSION_CLOSE"
    RISK_LIMIT = "RISK_LIMIT"
    FORECAST_REVERSAL = "FORECAST_REVERSAL"
    EDGE_DECAY = "EDGE_DECAY"
    EMERGENCY = "EMERGENCY"


class Side(StrEnum):
    BUY = "BUY"
    SELL = "SELL"


class ResearchBook(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    bid: PositiveDecimal
    ask: PositiveDecimal
    bid_size: NonNegativeInt
    ask_size: NonNegativeInt
    source_ns: TimestampNs
    quote_time_ns: TimestampNs
    request_ns: TimestampNs | None = None
    receipt_ns: TimestampNs
    available_ns: TimestampNs
    clock_domain_id: str = Field(min_length=1)
    observation_kind: str = Field(min_length=1)
    observational_fresh: bool
    observational_skew_ok: bool

    @property
    def spread(self) -> Decimal:
        return self.ask - self.bid

    def liquidity_identity(self) -> tuple[object, ...]:
        """Source-change identity. Reobservation of unchanged BBO+quote_time shares it."""
        return (
            self.instrument_id,
            self.quote_time_ns,
            format(self.bid, "f"),
            format(self.ask, "f"),
            self.bid_size,
            self.ask_size,
        )


class ResearchContract(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    underlying: str = Field(min_length=1)
    right: str = Field(min_length=1)
    multiplier: int = Field(strict=True, gt=0)
    decision_end_ns: TimestampNs
    session_decision_end_ns: TimestampNs
    dated_aapl_monthly: bool
    terms_valid: bool


class ResearchGates(ImmutableModel):
    forecast_batch_complete: bool
    forecast_unexpired: bool
    pricing_consumable: bool
    diagnostic_pricing: bool
    dividend_eligible: bool
    observed_iv_present: bool
    rate_assumption_version: str | None = None
    risk_free_rate: DecimalValue | None = None
    cost_assumption_version: str | None = None
    cash: NonNegativeDecimal
    settled_cash: NonNegativeDecimal
    open_positions: NonNegativeInt
    daily_loss: NonNegativeDecimal
    starting_equity: PositiveDecimal


class ComparisonMarks(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    horizon_seconds: int = Field(strict=True, gt=0)
    direct_chronos_observed_mid: DecimalValue
    structural_crr_median_mark: DecimalValue
    averaged: bool = False
    forecast_ids: tuple[str, ...] = ()
    pricing_batch_id: str = ""
    target_timestamp_ns: TimestampNs | None = None
    request_id: str = ""
    request_digest: str = ""
    run_id: str = ""
    clock_domain: str = ""
    observed_iv: DecimalValue | None = None
    baseline_no_change: DecimalValue | None = None
    baseline_drift: DecimalValue | None = None
    current_iv_mark: DecimalValue | None = None


class ResearchDecision(ImmutableModel):
    kind: DecisionKind
    instrument_id: str | None = None
    horizon_seconds: int | None = None
    buy_limit: PositiveDecimal | None = None
    valid_until_ns: TimestampNs | None = None
    quantity: NonNegativeInt = 0
    all_in_reserve: NonNegativeDecimal | None = None
    ranking_score: None = None
    probability_of_profit: None = None
    reasons: tuple[str, ...] = ()
    candidate_log: tuple[str, ...] = ()
    policy_id: str = "research_paper_v1"
    fill_model: str = "conservative_limit_v1"
    clock_domain_id: str = "synth-domain"


class LimitIntent(ImmutableModel):
    intent_id: str = Field(min_length=1)
    side: Side
    instrument_id: str = Field(min_length=1)
    quantity: int = Field(strict=True, gt=0)
    limit_price: PositiveDecimal
    submit_ns: TimestampNs
    latency_ns: NonNegativeInt
    timeout_ns: TimestampNs
    decision_end_ns: TimestampNs
    cancelled: bool = False
    eligible: bool = True
    clock_domain_id: str = Field(default="synth-domain", min_length=1)
    valid_until_ns: TimestampNs | None = None

    @property
    def arrival_ns(self) -> int:
        return self.submit_ns + self.latency_ns


class FillResult(ImmutableModel):
    status: FillStatus
    filled_qty: NonNegativeInt = 0
    remaining_qty: NonNegativeInt = 0
    fill_price: PositiveDecimal | None = None
    liquidity_identity: tuple[object, ...] | None = None
    reason: str = Field(min_length=1)


class UnresolvedExit(ImmutableModel):
    instrument_id: str = Field(min_length=1)
    reason: str = Field(min_length=1)
    halt_new_entries: bool = True
    persisted: bool = False
