"""Separate decision computation time from observation and execution freshness.

Configuration version 3 sets a 5000 ms end-to-end decision compute budget.
The budget covers forecast, pricing, scoring, and queue and publication
overhead from immutable decision admission. It is one budget for the whole
decision, not 5000 ms for each worker.

Observation freshness stays at 2000 ms for underlying and option books at
capture and for the executable quote at submission. Cross-instrument skew
stays at 1000 ms, and the clock-uncertainty bound stays at 150 ms.

Internal computation checks measure age from the request timestamp. That age
includes the observation age that existed at admission, which is at most
2000 ms. Those checks therefore use the compute budget plus the observation
freshness limit as an upper bound. The decision path enforces the 5000 ms
budget itself from the admission clock.

Post-compute invalidation rule
------------------------------
The original forecast keeps its input cutoff, horizon, and target timestamps.
After computation, the owner compares the fresh post-compute observations with
the observations used by pricing. Pricing uses the underlying bid as its spot,
so the fresh underlying bid is compared with that same input:

    impact = abs(delta) * abs(fresh_underlying_bid - pricing_spot)
           + abs(vega_per_unit_vol) * abs(fresh_iv - pricing_iv)

The prediction is invalidated, and the decision abstains, when:

- delta or vega is unavailable and the corresponding input changed;
- the fresh implied volatility is unavailable and cannot be compared;
- the estimated impact is greater than the fresh option bid-ask spread;
- the contract identity or terms differ from the computed contract; or
- continuity, membership, or configuration changed during the decision.

The comparison uses the fresh spread, which is the same scale used by the
existing model-disagreement check. No weights are fitted.
"""

from __future__ import annotations

from decimal import Decimal

OBSERVATION_FRESHNESS_MS = 2000
APPROVED_COMPUTE_BUDGET_MS = 5000
SKEW_MS = 1000
CLOCK_UNCERTAINTY_MS = 150
NS_PER_MS = 1_000_000


def separated_compute(config: object) -> bool:
    return getattr(config, "decision_compute_budget_ms", None) == APPROVED_COMPUTE_BUDGET_MS


def computation_age_limit_ms(config: object) -> int:
    """Upper bound for age measured from the request timestamp during computation."""
    request_limit = int(getattr(config, "request_max_age_ms", OBSERVATION_FRESHNESS_MS))
    budget = getattr(config, "decision_compute_budget_ms", None)
    if budget is None:
        return request_limit
    return int(budget) + OBSERVATION_FRESHNESS_MS


def age_within(age_ns: int, limit_ms: int) -> bool:
    return 0 <= age_ns <= limit_ms * NS_PER_MS


def compute_elapsed_ns(*, admission_mono_ns: int, now_mono_ns: int) -> int:
    return now_mono_ns - admission_mono_ns


def compute_budget_exceeded(*, admission_mono_ns: int, now_mono_ns: int, budget_ms: int = APPROVED_COMPUTE_BUDGET_MS) -> str | None:
    elapsed = compute_elapsed_ns(admission_mono_ns=admission_mono_ns, now_mono_ns=now_mono_ns)
    if elapsed < 0:
        return "decision computation clock moved backwards"
    if elapsed > budget_ms * NS_PER_MS:
        return f"decision computation exceeded the {budget_ms} ms end-to-end compute budget"
    return None


def book_observation_ns(book: object) -> int:
    request_ns = getattr(book, "request_ns", None)
    if request_ns is not None:
        return int(request_ns)
    return int(getattr(book, "receipt_ns"))


def paired_budget_exceeded(
    *,
    admission_mono_ns: int,
    admission_utc_ns: int,
    now_mono_ns: int,
    now_utc_ns: int,
    budget_ms: int = APPROVED_COMPUTE_BUDGET_MS,
) -> str | None:
    mono_reason = compute_budget_exceeded(
        admission_mono_ns=admission_mono_ns,
        now_mono_ns=now_mono_ns,
        budget_ms=budget_ms,
    )
    if mono_reason is not None:
        return mono_reason
    utc_elapsed = now_utc_ns - admission_utc_ns
    if utc_elapsed < 0:
        return "decision computation UTC clock moved backwards"
    if utc_elapsed > budget_ms * NS_PER_MS:
        return f"decision computation exceeded the {budget_ms} ms end-to-end compute budget"
    return None


def input_age_reason(book: object, *, capture_ns: int) -> str | None:
    available = int(getattr(book, "available_ns"))
    if available > capture_ns + CLOCK_UNCERTAINTY_MS * NS_PER_MS:
        return "input observation is available after decision admission"
    age = capture_ns - book_observation_ns(book)
    if age < -CLOCK_UNCERTAINTY_MS * NS_PER_MS:
        return "input observation timestamp is in the future"
    if age > OBSERVATION_FRESHNESS_MS * NS_PER_MS:
        return "input observation age at capture exceeds 2 s"
    return None


def input_change_invalidation(
    *,
    pricing_spot: Decimal,
    pricing_iv: Decimal | None,
    fresh_underlying_bid: Decimal,
    fresh_iv: Decimal | None,
    delta: Decimal | None,
    vega_per_unit_vol: Decimal | None,
    fresh_option_spread: Decimal,
) -> str | None:
    """Return a reason when post-compute input changes invalidate the prediction."""
    if pricing_iv is None:
        return "pricing input implied volatility is unavailable for post-compute comparison"
    if fresh_iv is None:
        return "fresh post-compute implied volatility is unavailable"
    spot_change = abs(fresh_underlying_bid - pricing_spot)
    iv_change = abs(fresh_iv - pricing_iv)
    if spot_change == 0 and iv_change == 0:
        return None
    if spot_change != 0 and delta is None:
        return "underlying changed and pricing delta is unavailable"
    if iv_change != 0 and vega_per_unit_vol is None:
        return "implied volatility changed and pricing vega is unavailable"
    impact = abs(delta or Decimal(0)) * spot_change + abs(vega_per_unit_vol or Decimal(0)) * iv_change
    if impact > fresh_option_spread:
        return (
            "post-compute underlying or implied-volatility change invalidates the input-dependent prediction"
        )
    return None


def fresh_quote_valid_until_ns(
    *,
    option_book: object,
    underlying_book: object,
    forecast_valid_until_ns: int,
    contract_end_ns: int,
    session_end_ns: int,
    deadline_ns: int | None = None,
) -> int:
    """Bind decision validity to the fresh quote, forecast expiry, and session limits."""
    quote_limit = min(book_observation_ns(option_book), book_observation_ns(underlying_book))
    limits = [
        quote_limit + OBSERVATION_FRESHNESS_MS * NS_PER_MS,
        forecast_valid_until_ns,
        contract_end_ns,
        session_end_ns,
    ]
    if deadline_ns is not None:
        limits.append(deadline_ns)
    return min(limits)
