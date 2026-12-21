"""Rule-based AAPL activation scope (0–14 calendar DTE). Expired or changed scope fails closed."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from optionsbeta.core.schemas import OptionContract
from optionsbeta.market_data.sessions import market_date, regular_session
from optionsbeta.market_data.state import standard
from optionsbeta.market_data.webull_contracts import RULE_REVISION, dte_calendar_days, rule_revision_for_expiry

# Reviewed rule identity (separate from any single contract series identity).
RULE_SCOPE_ID = "aapl_rule_v1_0_14_dte"
# Compatibility alias for authorization/readiness parsers still keyed as "scope".
DATED_SCOPE_ID = RULE_SCOPE_ID

UNDERLYING = "AAPL"
MIN_DTE = 0
MAX_DTE = 14
MAX_MONITORED_CONTRACTS = 5
MIN_READY_FOR_ENTRY = 1
# Historical name retained for call sites that mean "max monitored capacity".
SHORTLIST_SIZE = MAX_MONITORED_CONTRACTS


class ScopeRejected(ValueError):
    """Rule-based activation scope is expired, incomplete, or changed."""


@dataclass(frozen=True, slots=True)
class RuleAaplScope:
    scope_id: str
    rule_revision: str
    min_dte: int
    max_dte: int
    max_monitored: int
    shortlist: tuple[str, ...]
    session_date: date
    frozen: bool


# Back-compat name used across readiness/discovery.
DatedAaplScope = RuleAaplScope


def rule_scope_valid(*, now_ns: int) -> bool:
    """Rule scope is valid on any regular US equity session day (not tied to one expiry)."""
    day = market_date(now_ns)
    session = regular_session(day)
    return session is not None and now_ns < session.close_ns


def dated_scope_valid(*, now_ns: int) -> bool:
    return rule_scope_valid(now_ns=now_ns)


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


def _validate_membership(shortlist: tuple[str, ...]) -> None:
    if len(shortlist) > MAX_MONITORED_CONTRACTS:
        raise ScopeRejected(f"monitored membership cannot exceed {MAX_MONITORED_CONTRACTS} contracts")
    if len(set(shortlist)) != len(shortlist):
        raise ScopeRejected("monitored membership identities must be unique")


def _validate_contract(contract: OptionContract, *, now_ns: int) -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    if contract.underlying != UNDERLYING:
        raise ScopeRejected("activation scope admits AAPL only")
    if not standard(contract):
        raise ScopeRejected("contract is not a standard American physically settled multiplier-100 AAPL option")
    terms = contract.equity_terms
    if terms is None:
        raise ScopeRejected("contract terms are missing")
    expiry = datetime.fromtimestamp(contract.expiration_timestamp_ns // 10**9, ZoneInfo("America/New_York")).date()
    dte = dte_calendar_days(session_day=market_date(now_ns), expiry=expiry)
    if dte < MIN_DTE or dte > MAX_DTE:
        raise ScopeRejected(f"contract DTE {dte} is outside reviewed {MIN_DTE}–{MAX_DTE} calendar-day range")
    expected = rule_revision_for_expiry(expiry)
    if terms.source_revision != expected:
        raise ScopeRejected("contract terms revision is outside reviewed AAPL rule scope")


def require_rule_scope(
    *,
    now_ns: int,
    shortlist: tuple[str, ...] = (),
    contracts: tuple[OptionContract, ...] = (),
) -> RuleAaplScope:
    if not rule_scope_valid(now_ns=now_ns):
        raise ScopeRejected("AAPL rule scope is outside a regular session; G5 review required for next-day reuse")
    _validate_membership(shortlist)
    if contracts:
        if shortlist and tuple(item.instrument_id for item in contracts) != shortlist:
            raise ScopeRejected("admitted contracts do not match the monitored membership")
        if not shortlist and len(contracts) > MAX_MONITORED_CONTRACTS:
            raise ScopeRejected(f"admitted contracts cannot exceed {MAX_MONITORED_CONTRACTS}")
        for contract in contracts:
            _validate_contract(contract, now_ns=now_ns)
    session_day = market_date(now_ns)
    return RuleAaplScope(
        scope_id=RULE_SCOPE_ID,
        rule_revision=RULE_REVISION,
        min_dte=MIN_DTE,
        max_dte=MAX_DTE,
        max_monitored=MAX_MONITORED_CONTRACTS,
        shortlist=shortlist,
        session_date=session_day,
        frozen=bool(shortlist),
    )


def require_dated_scope(
    *,
    now_ns: int,
    shortlist: tuple[str, ...] = (),
    contracts: tuple[OptionContract, ...] = (),
) -> RuleAaplScope:
    """Compatibility wrapper; dated Dec-18 monthly scope is superseded by the rule scope."""
    return require_rule_scope(now_ns=now_ns, shortlist=shortlist, contracts=contracts)


def parameterized_next_rule_scope(
    *,
    scope_id: str,
    rule_revision: str,
    min_dte: int = MIN_DTE,
    max_dte: int = MAX_DTE,
    shortlist: tuple[str, ...] = (),
) -> RuleAaplScope:
    """Reviewed next-scope parameterization. Does not auto-roll the active scope."""
    if scope_id == RULE_SCOPE_ID and rule_revision == RULE_REVISION and min_dte == MIN_DTE and max_dte == MAX_DTE:
        raise ScopeRejected("next rule scope must differ from the currently reviewed AAPL 0–14 DTE rule")
    if not scope_id.startswith("aapl_rule_"):
        raise ScopeRejected("next rule scope id must remain an aapl_rule_* identifier")
    if shortlist:
        _validate_membership(shortlist)
    return RuleAaplScope(
        scope_id=scope_id,
        rule_revision=rule_revision,
        min_dte=min_dte,
        max_dte=max_dte,
        max_monitored=MAX_MONITORED_CONTRACTS,
        shortlist=shortlist,
        session_date=date.today(),
        frozen=bool(shortlist),
    )


def parameterized_next_dated_scope(
    *,
    scope_id: str,
    expiry: date,
    rule_revision: str,
    shortlist: tuple[str, ...] = (),
) -> RuleAaplScope:
    """Legacy helper: maps a dated parameterization onto the rule-scope object."""
    del expiry  # expiry is contract identity, not rule identity
    return parameterized_next_rule_scope(
        scope_id=scope_id if scope_id.startswith("aapl_rule_") else f"aapl_rule_{scope_id}",
        rule_revision=rule_revision,
        shortlist=shortlist,
    )


def reject_shortlist_change(frozen: tuple[str, ...], observed: tuple[str, ...]) -> None:
    if frozen and observed != frozen:
        raise ScopeRejected("observed membership identities do not match the frozen monitored set")


def eligible_expiry_window(*, now_ns: int) -> tuple[date, date]:
    day = market_date(now_ns)
    return day + timedelta(days=MIN_DTE), day + timedelta(days=MAX_DTE)
