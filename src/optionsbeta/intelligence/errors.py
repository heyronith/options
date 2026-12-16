"""Fail-closed forecast errors. No silent substitution."""

from __future__ import annotations


class ForecastError(RuntimeError):
    """Forecasting refused the request or could not complete safely."""


class ForecastRejected(ForecastError):
    """Input, horizon, leakage, or freshness check failed."""


class ForecastUnavailable(ForecastError):
    """Weights, device, timeout, or model output were unusable."""
