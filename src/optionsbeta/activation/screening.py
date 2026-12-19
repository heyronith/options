"""Deterministic AAPL screening before warming. No invented weights or quotes."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING

from optionsbeta.activation.scope import MAX_MONITORED_CONTRACTS, UNDERLYING
from optionsbeta.core.schemas import OptionContract
from optionsbeta.market_data.temporal import DEFAULT_TEMPORAL

if TYPE_CHECKING:
    from optionsbeta.strategy.costs import VerifiedFeeSchedule

SCREENING_CONFIG_VERSION = "screening_aapl_v1_20261219"
CLOCK_UNCERTAINTY_NS = DEFAULT_TEMPORAL.max_clock_uncertainty_ns


class ScreenReject(StrEnum):
    NOT_AAPL = "not_aapl"
    MISSING_BBO = "missing_two_sided_bbo"
    NONPOSITIVE_BBO = "nonpositive_bbo_or_size"
    CROSSED = "crossed_book"
    STALE_OR_SKEWED = "stale_or_skewed"
    WIDE_SPREAD = "relative_spread_above_threshold"
    MISSING_IV = "missing_valid_iv"
    UNKNOWN_TERMS = "unknown_or_nonstandard_terms"
    UNAFFORDABLE = "unaffordable_vs_cash_risk"
    INSUFFICIENT_HEADROOM = "insufficient_horizon_or_exit_headroom"


@dataclass(frozen=True, slots=True)
class ScreeningThresholds:
    """Exact units and missing-field behavior for cheap screening.

    Relative spread is (ask-bid)/ask when ask>0. Volume/OI are tie-break only when
    genuinely present; missing volume/OI never invents liquidity and never alone
    admits a contract. Affordability gates entry candidates only — held/exit
    monitoring must not depend on this gate.
    """

    config_version: str = SCREENING_CONFIG_VERSION
    max_monitored: int = MAX_MONITORED_CONTRACTS
    max_relative_spread: Decimal = Decimal("0.35")
    max_observational_age_ns: int = 2_000_000_000
    max_observational_skew_ns: int = 1_000_000_000
    min_exit_headroom_ns: int = 5 * 60 * 1_000_000_000
    max_all_in_premium: Decimal = Decimal("50.00")
    # Hysteresis: prefer keeping already-warm monitored ids unless they fail hard gates.
    replace_spread_improvement: Decimal = Decimal("0.05")


@dataclass(frozen=True, slots=True)
class ScreenQuote:
    """Observational BBO inputs for screening. Synthetic fixtures must be labeled upstream."""

    bid: Decimal
    ask: Decimal
    bid_size: int
    ask_size: int
    iv: Decimal | None
    quote_age_ns: int | None
    skew_ns: int | None
    volume: int | None = None
    open_interest: int | None = None
    spot: Decimal | None = None


@dataclass(frozen=True, slots=True)
class ScreenedCandidate:
    contract: OptionContract
    relative_spread: Decimal
    ask: Decimal
    reasons: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ScreenResult:
    admitted: tuple[ScreenedCandidate, ...]
    rejected: tuple[tuple[str, ScreenReject, str], ...]
    thresholds: ScreeningThresholds
    held_reserved: tuple[str, ...]


def relative_spread(*, bid: Decimal, ask: Decimal) -> Decimal | None:
    if ask <= 0:
        return None
    return (ask - bid) / ask


def observational_screen_quote(
    item: object,
    *,
    spot: Decimal | None,
    now_ns: int,
    underlying_obs_ns: int | None,
    max_clock_uncertainty_ns: int = CLOCK_UNCERTAINTY_NS,
) -> ScreenQuote | None:
    """Build a ScreenQuote from a state observation using observational age/skew.

    Observation time is ``available_ns`` (else ``received_ns``) — never Webull
    ``quote_time``. Age is ``now - observation``. Skew is absolute option vs
    underlying observation time. Stamps that lead ``now`` beyond the justified
    clock-uncertainty bound are rejected (age/skew left unset → STALE_OR_SKEWED);
    they are never clamped to zero for acceptance.
    """
    quote = getattr(item, "quote", None)
    if quote is None:
        return None
    bid = getattr(quote, "bid", None)
    ask = getattr(quote, "ask", None)
    bid_size = getattr(quote, "bid_size", None)
    ask_size = getattr(quote, "ask_size", None)
    if bid is None or ask is None or bid_size is None or ask_size is None:
        return None
    available = getattr(item, "available_ns", None)
    received = getattr(item, "received_ns", None)
    obs_ns = available if available is not None else received
    if obs_ns is None:
        return None
    obs_ns = int(obs_ns)
    # Future beyond uncertainty → unset age so evaluate_candidate rejects STALE_OR_SKEWED.
    if obs_ns > now_ns + max_clock_uncertainty_ns:
        age: int | None = None
        skew: int | None = None
    else:
        age = max(0, now_ns - obs_ns)
        skew = None if underlying_obs_ns is None else abs(obs_ns - int(underlying_obs_ns))
    iv = getattr(quote, "implied_volatility", None)
    if iv is None:
        aux = getattr(item, "auxiliary", None)
        iv = getattr(aux, "implied_volatility", None) if aux is not None else None
    return ScreenQuote(
        bid=Decimal(str(bid)),
        ask=Decimal(str(ask)),
        bid_size=int(bid_size),
        ask_size=int(ask_size),
        iv=None if iv is None else Decimal(str(iv)),
        quote_age_ns=age,
        skew_ns=skew,
        volume=getattr(quote, "volume", None),
        open_interest=getattr(quote, "open_interest", None),
        spot=spot,
    )


def all_in_premium(
    *,
    ask: Decimal,
    multiplier: int,
    fees: "VerifiedFeeSchedule | None",
) -> Decimal:
    premium = ask * Decimal(multiplier)
    if fees is None:
        return premium
    return premium + fees.round_trip_total(1)


def evaluate_candidate(
    contract: OptionContract,
    quote: ScreenQuote,
    *,
    now_ns: int,
    cash: Decimal,
    thresholds: ScreeningThresholds,
    require_affordability: bool,
    fees: "VerifiedFeeSchedule | None" = None,
) -> ScreenReject | None:
    if contract.underlying != UNDERLYING:
        return ScreenReject.NOT_AAPL
    if contract.equity_terms is None:
        return ScreenReject.UNKNOWN_TERMS
    if quote.bid <= 0 or quote.ask <= 0 or quote.bid_size <= 0 or quote.ask_size <= 0:
        return ScreenReject.NONPOSITIVE_BBO
    if quote.bid >= quote.ask:
        return ScreenReject.CROSSED
    if quote.quote_age_ns is None or quote.skew_ns is None:
        return ScreenReject.STALE_OR_SKEWED
    if quote.quote_age_ns > thresholds.max_observational_age_ns or quote.skew_ns > thresholds.max_observational_skew_ns:
        return ScreenReject.STALE_OR_SKEWED
    if quote.iv is None or quote.iv <= 0:
        return ScreenReject.MISSING_IV
    if contract.decision_end_ns - now_ns < thresholds.min_exit_headroom_ns:
        return ScreenReject.INSUFFICIENT_HEADROOM
    if require_affordability:
        all_in = all_in_premium(
            ask=quote.ask,
            multiplier=int(contract.contract_multiplier or 100),
            fees=fees,
        )
        if all_in > thresholds.max_all_in_premium or all_in > cash:
            return ScreenReject.UNAFFORDABLE
    spread = relative_spread(bid=quote.bid, ask=quote.ask)
    if spread is None:
        return ScreenReject.MISSING_BBO
    if spread > thresholds.max_relative_spread:
        return ScreenReject.WIDE_SPREAD
    return None


def _tie_key(
    candidate: ScreenedCandidate,
    quote: ScreenQuote,
) -> tuple:
    """Transparent deterministic tie-break: spread, then |strike-spot|, then expiry, then id.

    Volume/OI used only when present (higher preferred); missing sorts after present.
    """
    spot = quote.spot
    proximity = abs(candidate.contract.strike - spot) if spot is not None else Decimal("Infinity")
    vol = quote.volume if quote.volume is not None else -1
    oi = quote.open_interest if quote.open_interest is not None else -1
    return (
        candidate.relative_spread,
        proximity,
        candidate.contract.expiration_timestamp_ns,
        -vol,
        -oi,
        candidate.contract.instrument_id,
    )


def screen_membership(
    contracts: tuple[OptionContract, ...],
    quotes: dict[str, ScreenQuote],
    *,
    now_ns: int,
    cash: Decimal,
    thresholds: ScreeningThresholds | None = None,
    held_ids: tuple[str, ...] = (),
    pending_ids: tuple[str, ...] = (),
    prior_monitored: tuple[str, ...] = (),
    fees: "VerifiedFeeSchedule | None" = None,
) -> ScreenResult:
    """Select up to max_monitored contracts. Held/pending reserved first; never drop them for affordability."""
    thr = thresholds or ScreeningThresholds()
    rejected: list[tuple[str, ScreenReject, str]] = []
    reserved: list[ScreenedCandidate] = []
    reserved_ids: list[str] = []
    by_id = {c.instrument_id: c for c in contracts}

    for instrument_id in (*held_ids, *pending_ids):
        contract = by_id.get(instrument_id)
        if contract is None:
            rejected.append((instrument_id, ScreenReject.UNKNOWN_TERMS, "held/pending contract missing from chain"))
            continue
        quote = quotes.get(instrument_id)
        if quote is None:
            # Held/pending stay monitored without entry affordability; quote faults are DEGRADED upstream.
            reserved.append(ScreenedCandidate(contract=contract, relative_spread=Decimal("1"), ask=Decimal("0")))
            reserved_ids.append(instrument_id)
            continue
        fault = evaluate_candidate(
            contract,
            quote,
            now_ns=now_ns,
            cash=cash,
            thresholds=thr,
            require_affordability=False,
            fees=fees,
        )
        if fault in {ScreenReject.MISSING_BBO, ScreenReject.NONPOSITIVE_BBO, ScreenReject.CROSSED, ScreenReject.UNKNOWN_TERMS}:
            rejected.append((instrument_id, fault, fault.value))
            # Still reserve held/pending slot so exit monitoring is not dropped on reselection.
            reserved.append(ScreenedCandidate(contract=contract, relative_spread=Decimal("1"), ask=quote.ask))
            reserved_ids.append(instrument_id)
            continue
        spread = relative_spread(bid=quote.bid, ask=quote.ask) or Decimal("1")
        reserved.append(ScreenedCandidate(contract=contract, relative_spread=spread, ask=quote.ask))
        reserved_ids.append(instrument_id)

    pool: list[tuple[ScreenedCandidate, ScreenQuote]] = []
    for contract in contracts:
        if contract.instrument_id in reserved_ids:
            continue
        quote = quotes.get(contract.instrument_id)
        if quote is None:
            rejected.append((contract.instrument_id, ScreenReject.MISSING_BBO, "no quote for screening"))
            continue
        fault = evaluate_candidate(
            contract,
            quote,
            now_ns=now_ns,
            cash=cash,
            thresholds=thr,
            require_affordability=True,
            fees=fees,
        )
        if fault is not None:
            rejected.append((contract.instrument_id, fault, fault.value))
            continue
        spread = relative_spread(bid=quote.bid, ask=quote.ask)
        assert spread is not None
        pool.append((ScreenedCandidate(contract=contract, relative_spread=spread, ask=quote.ask), quote))

    pool.sort(key=lambda item: _tie_key(item[0], item[1]))

    # Hysteresis: keep prior monitored that remain eligible; displace only with clear spread improvement.
    prior_set = set(prior_monitored)
    keep: list[ScreenedCandidate] = []
    rest: list[ScreenedCandidate] = []
    for candidate, _quote in pool:
        if candidate.contract.instrument_id in prior_set:
            keep.append(candidate)
        else:
            rest.append(candidate)
    capacity = max(0, thr.max_monitored - len(reserved))
    ordered = list(keep)
    for challenger in rest:
        if len(ordered) < capacity:
            ordered.append(challenger)
            continue
        # Replace the worst kept name only when the challenger improves spread by the configured margin.
        worst_i = max(range(len(ordered)), key=lambda i: ordered[i].relative_spread)
        if challenger.relative_spread + thr.replace_spread_improvement < ordered[worst_i].relative_spread:
            ordered[worst_i] = challenger
    admitted = tuple(reserved + ordered[:capacity])
    return ScreenResult(
        admitted=admitted,
        rejected=tuple(rejected),
        thresholds=thr,
        held_reserved=tuple(reserved_ids),
    )
