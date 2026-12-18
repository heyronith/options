"""Dated AAPL monthly activation scope. Expired or changed scope fails closed."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

from optionsbeta.core.schemas import OptionContract
from optionsbeta.market_data.sessions import regular_session
from optionsbeta.market_data.state import standard
from optionsbeta.market_data.webull_contracts import EXPIRY, RULE_REVISION

DATED_SCOPE_ID = "dated_aapl_monthly_20261218"
# Dec 18 session: four healthy contracts after excluding illiquid 1044606927 (zero bid/size).
SHORTLIST_SIZE = 4
UNDERLYING = "AAPL"


class ScopeRejected(ValueError):
    """Dated activation scope is expired, incomplete, or changed."""


@dataclass(frozen=True, slots=True)
class DatedAaplScope:
    scope_id: str
    expiry: date
    rule_revision: str
    shortlist: tuple[str, ...]
    frozen: bool


def dated_scope_valid(*, now_ns: int) -> bool:
    session = regular_session(EXPIRY)
    return session is not None and now_ns < session.close_ns


def load_frozen_shortlist(path: str | Path | None) -> tuple[str, ...]:
    if path is None or str(path).strip() == "":
        return ()
    shortlist_path = Path(path)
    if not shortlist_path.is_file():
        return ()
    symbols = tuple(
        line.strip()
        for line in shortlist_path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    )
    return symbols


def require_dated_scope(
    *,
    now_ns: int,
    shortlist: tuple[str, ...] = (),
    contracts: tuple[OptionContract, ...] = (),
) -> DatedAaplScope:
    if not dated_scope_valid(now_ns=now_ns):
        raise ScopeRejected("dated AAPL monthly scope is expired or outside reviewed hours; G5 review required")
    if shortlist and len(shortlist) != SHORTLIST_SIZE:
        raise ScopeRejected(f"frozen shortlist must contain exactly {SHORTLIST_SIZE} contracts")
    if len(set(shortlist)) != len(shortlist):
        raise ScopeRejected("frozen shortlist identities must be unique")
    if contracts:
        if len(contracts) != SHORTLIST_SIZE:
            raise ScopeRejected(
                f"admitted contracts must match the frozen {SHORTLIST_SIZE}-contract shortlist"
            )
        ids = tuple(item.instrument_id for item in contracts)
        if shortlist and ids != shortlist:
            raise ScopeRejected("admitted contracts do not match the frozen shortlist")
        for contract in contracts:
            if contract.underlying != UNDERLYING:
                raise ScopeRejected("activation scope admits AAPL only")
            if contract.equity_terms is None or contract.equity_terms.source_revision != RULE_REVISION:
                raise ScopeRejected("contract terms revision is outside reviewed dated AAPL monthly scope")
            if not standard(contract):
                raise ScopeRejected("contract is not a standard American physically settled multiplier-100 AAPL option")
    return DatedAaplScope(
        scope_id=DATED_SCOPE_ID,
        expiry=EXPIRY,
        rule_revision=RULE_REVISION,
        shortlist=shortlist,
        frozen=len(shortlist) == SHORTLIST_SIZE,
    )


def parameterized_next_dated_scope(
    *,
    scope_id: str,
    expiry: date,
    rule_revision: str,
    shortlist: tuple[str, ...] = (),
) -> DatedAaplScope:
    """Reviewed next-scope parameterization. Does not auto-roll the active scope."""
    if scope_id == DATED_SCOPE_ID and expiry == EXPIRY and rule_revision == RULE_REVISION:
        raise ScopeRejected("next dated scope must differ from the currently reviewed Dec 18 scope")
    if not scope_id.startswith("dated_aapl_monthly_"):
        raise ScopeRejected("next dated scope id must remain a dated AAPL monthly identifier")
    if shortlist and len(shortlist) != SHORTLIST_SIZE:
        raise ScopeRejected("next dated shortlist must contain exactly five contracts")
    return DatedAaplScope(
        scope_id=scope_id,
        expiry=expiry,
        rule_revision=rule_revision,
        shortlist=shortlist,
        frozen=len(shortlist) == SHORTLIST_SIZE,
    )


def reject_shortlist_change(frozen: tuple[str, ...], observed: tuple[str, ...]) -> None:
    if frozen and observed != frozen:
        raise ScopeRejected("observed shortlist identities do not match the frozen five-contract shortlist")
