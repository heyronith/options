"""Verified 2027 calendar support for review 8199168934.

Offline only. No authentication, orders, or market-data persistence.
"""

from __future__ import annotations

from datetime import date

from optionsbeta.activation.risk_diagnostic import run_risk_diagnostic, select_diagnostic_expiry
from optionsbeta.market_data.sessions import (
    CALENDAR_VERSION,
    instant,
    m1_follows,
    next_regular_session,
    previous_regular_session,
    regular_session,
)
from optionsbeta.risk.settlement import SettlementUnknown, next_regular_session_day
from optionsbeta.strategy.costs import VerifiedFeeSchedule

APPROVED_COST = "owner-approved-conservative-simulated-cost-20261221-v1"


def _fees() -> VerifiedFeeSchedule:
    return VerifiedFeeSchedule(
        version=APPROVED_COST,
        per_contract_open="0.55",
        per_contract_close="0.55",
        synthetic=False,
    )


def test_calendar_version_and_preserved_2026_sessions() -> None:
    assert CALENDAR_VERSION == "us_regular_session_calendar_v2_20261229"
    assert regular_session(date(2026, 12, 24)).close_ns == instant(date(2026, 12, 24), 13)
    assert regular_session(date(2026, 12, 25)) is None
    assert regular_session(date(2026, 11, 27)).close_ns == instant(date(2026, 11, 27), 13)


def test_2027_holidays_early_close_and_ordinary_session() -> None:
    closed = (
        date(2027, 1, 1),
        date(2027, 1, 18),
        date(2027, 2, 15),
        date(2027, 3, 26),
        date(2027, 5, 31),
        date(2027, 6, 18),
        date(2027, 7, 5),
        date(2027, 9, 6),
        date(2027, 11, 25),
        date(2027, 12, 24),
    )
    for day in closed:
        assert regular_session(day) is None
    assert regular_session(date(2027, 1, 4)).close_ns == instant(date(2027, 1, 4), 16)
    assert regular_session(date(2027, 11, 26)).close_ns == instant(date(2027, 11, 26), 13)
    assert regular_session(date(2027, 12, 31)).close_ns == instant(date(2027, 12, 31), 16)
    assert regular_session(date(2027, 1, 2)) is None  # Saturday


def test_year_boundary_settlement_m1_and_fail_closed_2028() -> None:
    assert next_regular_session_day(date(2026, 12, 31)) == date(2027, 1, 4)
    assert next_regular_session(date(2026, 12, 31)).day == date(2027, 1, 4)
    assert previous_regular_session(date(2027, 1, 4)).day == date(2026, 12, 31)
    assert m1_follows(
        regular_session(date(2026, 12, 31)).close_ns,
        regular_session(date(2027, 1, 4)).open_ns,
    )
    assert next_regular_session(date(2027, 12, 31)) is None
    try:
        next_regular_session_day(date(2027, 12, 31))
    except SettlementUnknown:
        pass
    else:
        raise AssertionError("end-of-2027 settlement must fail closed")
    assert regular_session(date(2028, 1, 3)) is None


def test_dst_offsets_and_dec30_diagnostic() -> None:
    # 2027-03-14 spring forward; 2027-11-07 fall back.
    assert regular_session(date(2027, 3, 15)).open_ns == instant(date(2027, 3, 15), 9, 30)
    assert regular_session(date(2027, 11, 8)).open_ns == instant(date(2027, 11, 8), 9, 30)
    now_ns = instant(date(2026, 12, 30), 11, 0)
    assert select_diagnostic_expiry(session_day=date(2026, 12, 30), now_ns=now_ns) == date(2027, 1, 4)
    result = run_risk_diagnostic(fees=_fees(), now_ns=now_ns)
    assert result.passed and result.live_routing is False
    jan = run_risk_diagnostic(fees=_fees(), now_ns=instant(date(2027, 1, 4), 11, 0))
    assert jan.passed and jan.live_routing is False
