"""Fail-closed pricing errors. No silent engine substitution."""

from __future__ import annotations


class PricingError(RuntimeError):
    """Pricing refused the request or could not complete safely."""


class PricingRejected(PricingError):
    """Input, clock, assumption, or engine limitation failed closed."""


class PricingUnavailable(PricingError):
    """Library, convergence, or numerical output was unusable."""
