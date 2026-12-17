"""Phase 7 operational types. Paper/mock only; not broker account state."""

from __future__ import annotations

from enum import StrEnum

from pydantic import Field

from optionsbeta.core.schemas import ImmutableModel, NonNegativeDecimal, TimestampNs


class SupervisorState(StrEnum):
    STARTING = "STARTING"
    WARMING_UP = "WARMING_UP"
    READY = "READY"
    TRADING = "TRADING"
    DEGRADED = "DEGRADED"
    HALTED = "HALTED"
    RECONCILING = "RECONCILING"


class ControlEventKind(StrEnum):
    TRADING_START = "trading_start"
    GRACEFUL_STOP = "graceful_stop"
    EMERGENCY_STOP = "emergency_stop"
    RISK_BREACH = "risk_breach"
    SESSION_END = "session_end"
    STALE_DATA = "stale_data"
    DISCONNECT = "disconnect"
    OVERFLOW = "overflow"
    CLOCK_SKEW = "clock_skew"
    UNKNOWN_ORDER = "unknown_order"
    UNKNOWN_SETTLEMENT = "unknown_settlement"
    MODEL_ERROR = "model_error"


class ClockSample(ImmutableModel):
    utc_ns: TimestampNs
    mono_ns: int = Field(strict=True, ge=0)
    clock_domain_id: str = Field(min_length=1)


class HealthSample(ImmutableModel):
    utc_ns: TimestampNs
    mono_ns: int = Field(strict=True, ge=0)
    clock_domain_id: str = Field(min_length=1)
    ready: bool
    reasons: tuple[str, ...] = ()


class ControlEvent(ImmutableModel):
    kind: ControlEventKind
    utc_ns: TimestampNs
    mono_ns: int = Field(strict=True, ge=0)
    clock_domain_id: str = Field(min_length=1)
    reason: str = Field(min_length=1)


class FillIdentity(ImmutableModel):
    fill_id: str = Field(min_length=1)
    order_id: str = Field(min_length=1)
    instrument_id: str = Field(min_length=1)
    quantity: int = Field(strict=True, gt=0)
    price: NonNegativeDecimal
    consideration: NonNegativeDecimal
    utc_ns: TimestampNs
    liquidity_identity: tuple[object, ...] | None = None
