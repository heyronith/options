"""Numeric conversion that rejects non-finite model outputs."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation

from optionsbeta.intelligence.errors import ForecastUnavailable


def finite_decimal(value: object) -> Decimal:
    if isinstance(value, bool) or value is None:
        raise ForecastUnavailable("non-finite forecast value")
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ForecastUnavailable("non-finite forecast value") from exc
    if not number.is_finite():
        raise ForecastUnavailable("non-finite forecast value")
    return number
