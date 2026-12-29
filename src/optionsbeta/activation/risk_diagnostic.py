"""Routing-disabled risk/OMS diagnostic for preflight.

Exercises the accepted PaperRuntime admission, risk sizing, and single-position
gates on LABELED GATED TEST-DOUBLE books (not market data) in a throwaway
operational store. The PaperAdapter cannot route to a broker. A pass records
that the risk path was exercised; it is not paper-session authorization and
not evidence about any real quote.
"""

from __future__ import annotations

import tempfile
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from optionsbeta.risk.types import ClockSample, HealthSample
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import DecisionKind, ResearchBook, ResearchContract, ResearchDecision

DIAGNOSTIC_CLOCK_DOMAIN = "risk-diagnostic-gated-double"
DIAGNOSTIC_LABEL = "gated_test_double_books_not_market_data"
DESIRED_DIAGNOSTIC_DTE = 3
FIXTURE_EXPIRY_UNSUPPORTED = "diagnostic fixture expiry is unsupported"
SETTLEMENT_DATE_UNSUPPORTED = "diagnostic settlement date is unsupported"


@dataclass(frozen=True, slots=True)
class RiskDiagnostic:
    exercised: bool
    positive_approved: bool
    negatives_rejected: dict[str, bool] = field(default_factory=dict)
    reasons: tuple[str, ...] = ()
    label: str = DIAGNOSTIC_LABEL
    live_routing: bool = False

    @property
    def passed(self) -> bool:
        return (
            self.exercised
            and self.positive_approved
            and bool(self.negatives_rejected)
            and all(self.negatives_rejected.values())
            and not self.live_routing
        )

    def dump(self) -> dict[str, object]:
        return {
            "risk_diagnostic_exercised": self.exercised,
            "risk_diagnostic_passed": self.passed,
            "positive_approved": self.positive_approved,
            "negatives_rejected": dict(self.negatives_rejected),
            "reasons": list(self.reasons),
            "label": self.label,
            "live_routing": self.live_routing,
        }


def _book(instrument_id: str, *, ask: str, now_ns: int) -> ResearchBook:
    return ResearchBook(
        instrument_id=instrument_id,
        bid="0.01",
        ask=ask,
        bid_size=5,
        ask_size=5,
        source_ns=now_ns,
        quote_time_ns=now_ns,
        request_ns=now_ns,
        receipt_ns=now_ns,
        available_ns=now_ns,
        clock_domain_id=DIAGNOSTIC_CLOCK_DOMAIN,
        observation_kind="http_request",
        observational_fresh=True,
        observational_skew_ok=True,
    )


def _decision(instrument_id: str, *, ask: str, now_ns: int) -> ResearchDecision:
    from decimal import Decimal

    return ResearchDecision(
        kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
        instrument_id=instrument_id,
        horizon_seconds=60,
        buy_limit=Decimal(ask),
        valid_until_ns=now_ns + 5_000_000_000,
        quantity=1,
        clock_domain_id=DIAGNOSTIC_CLOCK_DOMAIN,
    )


def _failed_diagnostic(reason: str) -> RiskDiagnostic:
    return RiskDiagnostic(exercised=False, positive_approved=False, reasons=(reason,))


def _expiry_has_horizon(expiry: date, *, now_ns: int) -> bool:
    from optionsbeta.market_data.sessions import regular_session

    session = regular_session(expiry)
    return session is not None and now_ns < session.close_ns


def select_diagnostic_expiry(*, session_day: date, now_ns: int) -> date | None:
    """Bounded 0–14 DTE fixture expiry. Prefer 3-DTE, else a supported remaining session.

    Search is limited to the approved rule window. Unsupported years and missing
    sessions return None rather than walking past ``datetime.date.max``.
    """
    from datetime import timedelta

    from optionsbeta.activation.scope import MAX_DTE, MIN_DTE
    from optionsbeta.market_data.sessions import regular_session

    window_end = session_day + timedelta(days=MAX_DTE)
    desired = session_day + timedelta(days=DESIRED_DIAGNOSTIC_DTE)
    if MIN_DTE <= DESIRED_DIAGNOSTIC_DTE <= MAX_DTE and _expiry_has_horizon(desired, now_ns=now_ns):
        return desired
    cursor = desired + timedelta(days=1)
    while cursor <= window_end:
        if _expiry_has_horizon(cursor, now_ns=now_ns):
            return cursor
        cursor += timedelta(days=1)
    # Year-end remainder: later desired/forward sessions may be outside the verified calendar.
    remaining = None
    cursor = session_day + timedelta(days=MIN_DTE)
    while cursor <= window_end:
        if regular_session(cursor) is not None and _expiry_has_horizon(cursor, now_ns=now_ns):
            remaining = cursor
        cursor += timedelta(days=1)
    return remaining


def _settlement_supported(session_day: date) -> bool:
    from optionsbeta.risk.settlement import SettlementUnknown, next_regular_session_day

    try:
        next_regular_session_day(session_day)
    except SettlementUnknown:
        return False
    return True


def run_risk_diagnostic(*, fees: VerifiedFeeSchedule, now_ns: int) -> RiskDiagnostic:
    """Positive and negative admission scenarios. ``now_ns`` must be inside a regular session."""
    from optionsbeta.execution.paper_runtime import PaperRuntime
    from optionsbeta.execution.real_source import gated_aapl_contract
    from optionsbeta.market_data.sessions import in_session
    from optionsbeta.storage.factory import make_fence
    from optionsbeta.storage.sqlite_store import SqliteOperationalStore
    from optionsbeta.strategy.engine import _research_contract

    if not in_session(now_ns):
        return RiskDiagnostic(exercised=False, positive_approved=False, reasons=("diagnostic clock is outside the regular session",))
    clock = ClockSample(utc_ns=now_ns, mono_ns=1, clock_domain_id=DIAGNOSTIC_CLOCK_DOMAIN)
    ready = HealthSample(utc_ns=now_ns, mono_ns=1, clock_domain_id=DIAGNOSTIC_CLOCK_DOMAIN, ready=True, reasons=())
    stale = HealthSample(
        utc_ns=now_ns, mono_ns=1, clock_domain_id=DIAGNOSTIC_CLOCK_DOMAIN, ready=False, reasons=("diagnostic stale health",)
    )
    base = gated_aapl_contract()
    from optionsbeta.core.schemas import EquityTerms
    from optionsbeta.market_data.sessions import instant, market_date, regular_session
    from optionsbeta.market_data.webull_contracts import rule_revision_for_expiry

    session_day = market_date(now_ns)
    if not _settlement_supported(session_day):
        return _failed_diagnostic(SETTLEMENT_DATE_UNSUPPORTED)
    if base.equity_terms is not None and now_ns >= base.equity_terms.last_regular_ns:
        # The fixed gated contract expires before later sessions. Use a labeled
        # diagnostic contract whose expiry is inside the 0–14 DTE rule window.
        expiry = select_diagnostic_expiry(session_day=session_day, now_ns=now_ns)
        session = None if expiry is None else regular_session(expiry)
        if expiry is None or session is None:
            return _failed_diagnostic(FIXTURE_EXPIRY_UNSUPPORTED)
        decision_end = session.close_ns
        expiry_ns = instant(expiry, 23, 59)
        symbol = f"AAPL{expiry:%y%m%d}C00100000"
        terms = EquityTerms(
            source_revision=rule_revision_for_expiry(expiry),
            underlying_id="AAPL",
            clearing_method="PHYSICAL",
            effective_ns=instant(session_day, 0),
            last_regular_ns=decision_end,
            last_curb_ns=decision_end + 15 * 60 * 1_000_000_000,
            expiration_ns=expiry_ns,
            low_tick="0.01",
            high_tick="0.05",
            threshold="3",
        )
        base = base.model_copy(
            update={
                "instrument_id": symbol,
                "option_symbol": symbol,
                "expiration_timestamp_ns": expiry_ns,
                "equity_terms": terms,
            }
        )
    contract: ResearchContract = _research_contract(base, cutoff_ns=now_ns)
    diagnostic_id = base.instrument_id
    negatives: dict[str, bool] = {}
    reasons: list[str] = []
    with tempfile.TemporaryDirectory(prefix="optionsbeta-risk-diag-") as tmp:
        path = Path(tmp) / "risk-diagnostic.sqlite"
        store = SqliteOperationalStore(path, fence=make_fence(path.with_suffix(".catalog.json")))
        store.open()
        runtime = PaperRuntime(store, fees=fees, paper_submission_enabled=True, live_trading_enabled=False)
        try:
            runtime.recover()
            runtime.reconcile(clock, health=ready)
            runtime.start(clock)

            def attempt(order_id: str, *, ask: str, health: HealthSample, instrument_id: str = diagnostic_id):
                risk, _order = runtime.try_entry(
                    order_id=order_id,
                    clock=clock,
                    decision=_decision(instrument_id, ask=ask, now_ns=now_ns),
                    contract=contract,
                    book=_book(diagnostic_id, ask=ask, now_ns=now_ns),
                    health=health,
                    cost_assumption_version=fees.version,
                )
                return risk

            def rejected_for(risk, marker: str) -> bool:
                return not risk.approved and any(marker in item for item in risk.reasons)

            negatives["stale_health_rejected"] = rejected_for(
                attempt("diag-stale", ask="0.02", health=stale), "paired current health"
            )
            negatives["identity_mismatch_rejected"] = rejected_for(
                attempt("diag-identity", ask="0.02", health=ready, instrument_id="AAPL261218P00095000"),
                "identity mismatch",
            )
            negatives["trade_cap_rejected"] = rejected_for(
                attempt("diag-cap", ask="0.50", health=ready), "cannot fund one contract"
            )
            positive = attempt("diag-positive", ask="0.02", health=ready)
            if not positive.approved:
                reasons.extend(positive.reasons)
            negatives["second_position_rejected"] = rejected_for(
                attempt("diag-second", ask="0.02", health=ready), "one open or pending position"
            )
        finally:
            runtime.close()
            store.close()
    return RiskDiagnostic(
        exercised=True,
        positive_approved=bool(positive.approved),
        negatives_rejected=negatives,
        reasons=tuple(reasons),
    )
