"""Discovery preflight can freeze a SHORTLIST_SIZE contract shortlist. Scope does not auto-roll."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from typing import TYPE_CHECKING

from optionsbeta.activation.scope import SHORTLIST_SIZE, ScopeRejected, require_dated_scope
from optionsbeta.core.schemas import OptionContract
from optionsbeta.market_data.sdk import ProviderError
from optionsbeta.market_data.webull_contracts import EXPIRY

if TYPE_CHECKING:
    from optionsbeta.market_data.runtime import MarketRuntime


@dataclass(frozen=True, slots=True)
class DiscoveryResult:
    shortlist: tuple[str, ...]
    contracts: tuple[OptionContract, ...]
    frozen: bool


def discover_shortlist(
    runtime: "MarketRuntime",
    *,
    now_ns: int,
    now_mono_ns: int | None = None,
) -> DiscoveryResult:
    """Same nearest-strike ranking as ``MarketRuntime._select``, at one owner cutoff."""
    require_dated_scope(now_ns=now_ns)
    universe = runtime.universe
    if universe is None:
        raise ScopeRejected("discovery has not produced a contract universe")
    if len(universe.contracts) < SHORTLIST_SIZE:
        raise ScopeRejected("discovery universe does not contain five eligible contracts")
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
    try:
        selected = universe.shortlist(spots, SHORTLIST_SIZE, runtime.position)
    except (ProviderError, ValueError) as exc:
        raise ScopeRejected("shortlist selection failed against the discovered universe") from exc
    if len(selected) != SHORTLIST_SIZE:
        raise ScopeRejected("discovery universe does not contain five eligible contracts")
    if not runtime.state.synthetic:
        identities = runtime._identities
        for contract in selected:
            terms = contract.equity_terms
            if terms is None or terms.underlying_id != identities.get(contract.underlying):
                raise ScopeRejected("shortlisted contract underlying identity is unverified")
    shortlist = tuple(item.instrument_id for item in selected)
    require_dated_scope(now_ns=now_ns, shortlist=shortlist, contracts=selected)
    return DiscoveryResult(shortlist=shortlist, contracts=selected, frozen=False)


def freeze_shortlist(path: Path, discovery: DiscoveryResult) -> DiscoveryResult:
    if len(discovery.shortlist) != SHORTLIST_SIZE:
        raise ScopeRejected("frozen shortlist must contain exactly five contracts")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(discovery.shortlist) + "\n", encoding="utf-8")
    return DiscoveryResult(shortlist=discovery.shortlist, contracts=discovery.contracts, frozen=True)


def next_dated_monthly_procedure() -> dict[str, object]:
    return {
        "current_scope": "dated_aapl_monthly_20261218",
        "current_expiry": EXPIRY.isoformat(),
        "auto_roll": False,
        "parameterization": (
            "Use activation.scope.parameterized_next_dated_scope(scope_id, expiry, "
            "rule_revision, shortlist) only after independent G5 review accepts the "
            "replacement dated AAPL monthly. The active Dec 18 scope stays closed."
        ),
        "procedure": (
            "After the reviewed AAPL 2026-12-18 monthly expires or terms change, "
            "stop the session, keep the current scope closed, and submit the next "
            "eligible dated monthly for independent G5 review before any discovery "
            "or paper use. Do not expand tickers, expirations, or contract terms automatically."
        ),
    }
