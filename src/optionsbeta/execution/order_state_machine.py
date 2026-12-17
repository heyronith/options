"""Atomic paper order states. Timeout is not a fill or a cancel."""

from __future__ import annotations

from enum import StrEnum


class OrderState(StrEnum):
    CREATED = "CREATED"
    RISK_APPROVED = "RISK_APPROVED"
    SUBMITTING = "SUBMITTING"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    WORKING = "WORKING"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCEL_PENDING = "CANCEL_PENDING"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"
    UNKNOWN = "UNKNOWN"


_ALLOWED: dict[OrderState, frozenset[OrderState]] = {
    OrderState.CREATED: frozenset({OrderState.RISK_APPROVED, OrderState.REJECTED, OrderState.UNKNOWN}),
    OrderState.RISK_APPROVED: frozenset(
        {OrderState.SUBMITTING, OrderState.REJECTED, OrderState.CANCELED, OrderState.UNKNOWN}
    ),
    OrderState.SUBMITTING: frozenset(
        {OrderState.ACKNOWLEDGED, OrderState.REJECTED, OrderState.UNKNOWN, OrderState.CANCEL_PENDING}
    ),
    OrderState.ACKNOWLEDGED: frozenset(
        {OrderState.WORKING, OrderState.REJECTED, OrderState.UNKNOWN, OrderState.CANCEL_PENDING}
    ),
    OrderState.WORKING: frozenset(
        {
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.CANCEL_PENDING,
            OrderState.UNKNOWN,
        }
    ),
    OrderState.PARTIALLY_FILLED: frozenset(
        {OrderState.PARTIALLY_FILLED, OrderState.FILLED, OrderState.CANCEL_PENDING, OrderState.UNKNOWN}
    ),
    OrderState.CANCEL_PENDING: frozenset(
        {
            OrderState.CANCELED,
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.UNKNOWN,
        }
    ),
    OrderState.UNKNOWN: frozenset(
        {
            OrderState.WORKING,
            OrderState.PARTIALLY_FILLED,
            OrderState.FILLED,
            OrderState.CANCELED,
            OrderState.REJECTED,
        }
    ),
    OrderState.FILLED: frozenset(),
    OrderState.CANCELED: frozenset(),
    OrderState.REJECTED: frozenset(),
}


class OrderTransitionError(ValueError):
    """Illegal or conflicting order-state transition."""


class OrderStateMachine:
    def __init__(self, state: OrderState = OrderState.CREATED) -> None:
        self.state = state

    @classmethod
    def restore(cls, state: OrderState) -> OrderStateMachine:
        return cls(state)

    def transition(self, target: OrderState) -> OrderState:
        if target is self.state and self.state is OrderState.PARTIALLY_FILLED:
            return self.state
        allowed = _ALLOWED[self.state]
        if target not in allowed:
            raise OrderTransitionError(f"{self.state.value} cannot transition to {target.value}")
        self.state = target
        return self.state

    @property
    def terminal(self) -> bool:
        return self.state in {OrderState.FILLED, OrderState.CANCELED, OrderState.REJECTED}

    @property
    def working(self) -> bool:
        return self.state in {
            OrderState.SUBMITTING,
            OrderState.ACKNOWLEDGED,
            OrderState.WORKING,
            OrderState.PARTIALLY_FILLED,
            OrderState.CANCEL_PENDING,
            OrderState.UNKNOWN,
        }
