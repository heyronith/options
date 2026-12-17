"""Discovery preflight can freeze a five-contract shortlist. Scope does not auto-roll."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from typing import TYPE_CHECKING

from optionsbeta.activation.scope import SHORTLIST_SIZE, ScopeRejected, require_dated_scope
from optionsbeta.core.schemas import OptionContract
from optionsbeta.market_data.webull_contracts import EXPIRY

if TYPE_CHECKING:
    from optionsbeta.market_data.runtime import MarketRuntime


@dataclass(frozen=True, slots=True)
class DiscoveryResult:
    shortlist: tuple[str, ...]
    contracts: tuple[OptionContract, ...]
    frozen: bool


def discover_shortlist(runtime: "MarketRuntime", *, now_ns: int) -> DiscoveryResult:
    require_dated_scope(now_ns=now_ns)
    if runtime.universe is None:
        raise ScopeRejected("discovery has not produced a contract universe")
    contracts = tuple(runtime.universe.contracts)
    if len(contracts) < SHORTLIST_SIZE:
        raise ScopeRejected("discovery universe does not contain five eligible contracts")
    selected = contracts[:SHORTLIST_SIZE]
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
