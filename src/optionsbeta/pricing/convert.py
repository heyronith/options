"""Convert library floats to persisted Decimal money and labeled Greeks."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation

from optionsbeta.pricing.errors import PricingUnavailable

MONEY_PLACES = Decimal("0.00000001")


def finite_float(value: object) -> float:
    if isinstance(value, bool) or value is None:
        raise PricingUnavailable("non-finite pricing value")
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise PricingUnavailable("non-finite pricing value") from exc
    if number != number or number in (float("inf"), float("-inf")):
        raise PricingUnavailable("non-finite pricing value")
    return number


def money(value: object) -> Decimal:
    number = finite_float(value)
    try:
        result = Decimal(str(number))
    except (InvalidOperation, ValueError) as exc:
        raise PricingUnavailable("non-finite pricing value") from exc
    if not result.is_finite():
        raise PricingUnavailable("non-finite pricing value")
    return result


def maybe_money(value: object | None) -> Decimal | None:
    if value is None:
        return None
    return money(value)


def contract_money(per_share: Decimal, multiplier: int) -> Decimal:
    if multiplier <= 0:
        raise PricingUnavailable("contract multiplier must be positive")
    result = per_share * Decimal(multiplier)
    if not result.is_finite():
        raise PricingUnavailable("non-finite pricing value")
    return result


def extrinsic_money(theoretical: Decimal, intrinsic: Decimal) -> Decimal:
    result = theoretical - intrinsic
    if not result.is_finite():
        raise PricingUnavailable("non-finite pricing value")
    return result
