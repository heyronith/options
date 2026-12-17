"""Validated, versioned session trading configuration."""

from __future__ import annotations

from decimal import Decimal

from pydantic import Field, model_validator

from optionsbeta.core.schemas import ImmutableModel, NonNegativeDecimal, PositiveDecimal

HARD_RISK_PCT = Decimal("5")
STARTING_EQUITY = Decimal("100.00")


class SessionConfigError(ValueError):
    """Session configuration is missing, inconsistent, or weaker than hard limits."""


class SessionTradingConfig(ImmutableModel):
    version: int = Field(strict=True, ge=1)
    allocated_capital: PositiveDecimal
    max_risk_per_trade: PositiveDecimal
    max_daily_loss: PositiveDecimal
    daily_net_realized_profit_target: NonNegativeDecimal | None = None
    trading_start_ns: int | None = Field(default=None, strict=True, gt=0)
    graceful_stop: bool = False
    emergency_stop: bool = False

    @model_validator(mode="after")
    def hard_limits_remain_binding(self) -> SessionTradingConfig:
        hard_cap = (STARTING_EQUITY * HARD_RISK_PCT) / Decimal("100")
        if self.allocated_capital > STARTING_EQUITY:
            raise ValueError("allocated capital cannot exceed simulated starting equity")
        if self.max_risk_per_trade > hard_cap or self.max_daily_loss > hard_cap:
            raise ValueError("session risk cannot exceed the binding 5 percent caps")
        if self.max_risk_per_trade > self.allocated_capital:
            raise ValueError("max risk per trade cannot exceed allocated capital")
        if self.max_daily_loss > self.allocated_capital:
            raise ValueError("max daily loss cannot exceed allocated capital")
        if (
            self.daily_net_realized_profit_target is not None
            and self.daily_net_realized_profit_target <= 0
        ):
            raise ValueError("profit target must be omitted or positive")
        return self


def default_session_config() -> SessionTradingConfig:
    hard_cap = (STARTING_EQUITY * HARD_RISK_PCT) / Decimal("100")
    return SessionTradingConfig(
        version=1,
        allocated_capital=STARTING_EQUITY,
        max_risk_per_trade=hard_cap,
        max_daily_loss=hard_cap,
        daily_net_realized_profit_target=None,
        trading_start_ns=None,
        graceful_stop=False,
        emergency_stop=False,
    )


def validate_session_config(
    proposed: SessionTradingConfig,
    *,
    current: SessionTradingConfig | None = None,
    settled_cash: Decimal,
) -> SessionTradingConfig:
    checked = SessionTradingConfig.model_validate(proposed.model_dump())
    if checked.allocated_capital > settled_cash:
        raise SessionConfigError("allocated capital cannot exceed simulated settled cash")
    if current is not None and checked.version != current.version + 1:
        raise SessionConfigError("session config version must increment by one")
    if current is None and checked.version != 1:
        raise SessionConfigError("initial session config version must be 1")
    return checked
