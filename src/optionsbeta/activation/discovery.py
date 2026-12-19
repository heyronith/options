"""Discovery preflight can freeze a 1–MAX_MONITORED membership. Scope does not auto-roll."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from typing import TYPE_CHECKING

from optionsbeta.activation.scope import (
    MAX_MONITORED_CONTRACTS,
    MIN_READY_FOR_ENTRY,
    RULE_SCOPE_ID,
    ScopeRejected,
    require_rule_scope,
)
from optionsbeta.activation.screening import ScreenQuote, ScreeningThresholds, screen_membership
from optionsbeta.core.schemas import OptionContract
from optionsbeta.market_data.sdk import ProviderError
from optionsbeta.market_data.webull_contracts import MAX_DTE, MIN_DTE, RULE_REVISION

if TYPE_CHECKING:
    from optionsbeta.market_data.runtime import MarketRuntime


@dataclass(frozen=True, slots=True)
class DiscoveryResult:
    shortlist: tuple[str, ...]
    contracts: tuple[OptionContract, ...]
    frozen: bool
    screened: bool = False
    rejected_count: int = 0


def _screen_quote_from_observation(item: object, *, spot: Decimal | None, now_ns: int) -> ScreenQuote | None:
    quote = getattr(item, "quote", None)
    if quote is None:
        return None
    bid = getattr(quote, "bid", None)
    ask = getattr(quote, "ask", None)
    bid_size = getattr(quote, "bid_size", None)
    ask_size = getattr(quote, "ask_size", None)
    if bid is None or ask is None or bid_size is None or ask_size is None:
        return None
    stamp = getattr(quote, "timestamp_ns", None)
    received = getattr(item, "received_ns", None) or getattr(item, "available_ns", None)
    age = None if stamp is None else max(0, now_ns - int(stamp))
    skew = None if received is None or stamp is None else abs(int(received) - int(stamp))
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


def discover_shortlist(
    runtime: "MarketRuntime",
    *,
    now_ns: int,
    now_mono_ns: int | None = None,
    capacity: int = MAX_MONITORED_CONTRACTS,
    cash: Decimal = Decimal("100.00"),
    prior_monitored: tuple[str, ...] = (),
) -> DiscoveryResult:
    """Screened membership when option BBOs are present; else nearest-strike fallback."""
    require_rule_scope(now_ns=now_ns)
    if capacity < MIN_READY_FOR_ENTRY or capacity > MAX_MONITORED_CONTRACTS:
        raise ScopeRejected(
            f"discovery capacity must be {MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS}"
        )
    universe = runtime.universe
    if universe is None:
        raise ScopeRejected("discovery has not produced a contract universe")
    if len(universe.contracts) < MIN_READY_FOR_ENTRY:
        raise ScopeRejected("discovery universe does not contain any eligible contracts")
    policy = runtime.poller.policy
    mono = runtime.clock.monotonic_ns() if now_mono_ns is None else now_mono_ns
    spots: dict[str, Decimal] = {}
    for symbol in runtime.config.tickers:
        item = runtime.state.latest(
            symbol,
            now_ns,
            policy.max_observation_age_ns,
            now_mono_ns=mono,
        )
        bid = None if item is None else item.quote.bid
        if bid is None or bid <= 0:
            raise ScopeRejected("current underlying observation unavailable; shortlist not selected")
        spots[symbol] = bid

    held = runtime.position
    held_ids = () if held is None else (held,)
    quotes: dict[str, ScreenQuote] = {}
    for contract in universe.contracts:
        item = runtime.state.latest(
            contract.instrument_id,
            now_ns,
            policy.max_observation_age_ns,
            now_mono_ns=mono,
        )
        if item is None:
            continue
        built = _screen_quote_from_observation(item, spot=spots.get(contract.underlying), now_ns=now_ns)
        if built is not None:
            quotes[contract.instrument_id] = built

    screened = False
    rejected_count = 0
    if len(quotes) >= MIN_READY_FOR_ENTRY:
        result = screen_membership(
            universe.contracts,
            quotes,
            now_ns=now_ns,
            cash=cash,
            thresholds=ScreeningThresholds(max_monitored=capacity),
            held_ids=held_ids,
            prior_monitored=prior_monitored,
        )
        selected = tuple(item.contract for item in result.admitted)
        screened = True
        rejected_count = len(result.rejected)
        if len(selected) < MIN_READY_FOR_ENTRY:
            raise ScopeRejected(
                "deterministic screening admitted zero trade-ready contracts; abstain (no force)"
            )
    else:
        # Bounded discovery without option BBOs: nearest-strike only; not a fabricated screen pass.
        try:
            selected = universe.shortlist(spots, capacity, runtime.position)
        except (ProviderError, ValueError) as exc:
            raise ScopeRejected("shortlist selection failed against the discovered universe") from exc
        if len(selected) < MIN_READY_FOR_ENTRY:
            raise ScopeRejected("discovery universe does not contain any eligible contracts")

    if not runtime.state.synthetic:
        identities = runtime._identities
        for contract in selected:
            terms = contract.equity_terms
            if terms is None or terms.underlying_id != identities.get(contract.underlying):
                raise ScopeRejected("shortlisted contract underlying identity is unverified")
    shortlist = tuple(item.instrument_id for item in selected)
    require_rule_scope(now_ns=now_ns, shortlist=shortlist, contracts=selected)
    return DiscoveryResult(
        shortlist=shortlist,
        contracts=selected,
        frozen=False,
        screened=screened,
        rejected_count=rejected_count,
    )


def freeze_shortlist(path: Path, discovery: DiscoveryResult) -> DiscoveryResult:
    if len(discovery.shortlist) < MIN_READY_FOR_ENTRY or len(discovery.shortlist) > MAX_MONITORED_CONTRACTS:
        raise ScopeRejected(
            f"frozen membership must contain {MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS} contracts"
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(discovery.shortlist) + "\n", encoding="utf-8")
    return DiscoveryResult(
        shortlist=discovery.shortlist,
        contracts=discovery.contracts,
        frozen=True,
        screened=discovery.screened,
        rejected_count=discovery.rejected_count,
    )


def next_rule_scope_procedure() -> dict[str, object]:
    return {
        "current_scope": RULE_SCOPE_ID,
        "rule_revision": RULE_REVISION,
        "min_dte": MIN_DTE,
        "max_dte": MAX_DTE,
        "max_monitored": MAX_MONITORED_CONTRACTS,
        "auto_roll": False,
        "parameterization": (
            "Use activation.scope.parameterized_next_rule_scope(scope_id, rule_revision, ...) "
            "only after independent G5 review accepts a replacement rule. The active "
            f"{RULE_SCOPE_ID} rule stays closed until then."
        ),
        "procedure": (
            "Eligible contracts are Webull-discovered AAPL CALL/PUT standard American "
            f"physical ×100 within {MIN_DTE}–{MAX_DTE} calendar DTE. Daily membership is "
            f"screened when BBOs exist and capped at {MAX_MONITORED_CONTRACTS}. Do not expand "
            "tickers or silently widen DTE. Prior dated monthly revisions must not be reused."
        ),
    }


def next_dated_monthly_procedure() -> dict[str, object]:
    """Compatibility alias; dated monthly procedure is superseded by the rule scope."""
    return next_rule_scope_procedure()
