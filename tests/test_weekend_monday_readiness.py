"""Integrated fixtures for weekend brief: rule scope, lifecycle, screening, atomic warmup."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from types import SimpleNamespace

from optionsbeta.activation.contract_lifecycle import ContractPhase, evaluate_membership
from optionsbeta.activation.full_preflight import SUSTAINED_BATCHES_REQUIRED
from optionsbeta.activation.scope import (
    MAX_MONITORED_CONTRACTS,
    MIN_READY_FOR_ENTRY,
    RULE_SCOPE_ID,
    require_rule_scope,
    rule_scope_valid,
)
from optionsbeta.activation.screening import ScreenQuote, ScreeningThresholds, screen_membership
from optionsbeta.activation.warmup import WarmupState, warmup_diagnostics
from optionsbeta.core.schemas import EquityTerms, OptionContract
from optionsbeta.market_data.sessions import instant
from optionsbeta.market_data.webull_contracts import RULE_REVISION, rule_revision_for_expiry

SESSION = date(2026, 12, 21)
EXPIRY = date(2026, 12, 24)


def _contract(instrument_id: str, strike: str = "100") -> OptionContract:
    expiry_ns = instant(EXPIRY, 23, 59)
    session = instant(EXPIRY, 16, 0)
    terms = EquityTerms(
        clearing_method="PHYSICAL",
        source_revision=rule_revision_for_expiry(EXPIRY),
        underlying_id="AAPL",
        effective_ns=instant(SESSION, 0),
        last_regular_ns=session,
        last_curb_ns=session + 15 * 60 * 10**9,
        expiration_ns=expiry_ns,
        low_tick="0.01",
        high_tick="0.05",
        threshold="3",
    )
    return OptionContract(
        instrument_id=instrument_id,
        underlying="AAPL",
        option_symbol=f"AAPL{EXPIRY:%y%m%d}C{int(Decimal(strike) * 1000):08d}",
        strike=strike,
        expiration_timestamp_ns=expiry_ns,
        right="CALL",
        exercise_style="AMERICAN",
        settlement_type="PHYSICAL",
        contract_multiplier=100,
        equity_terms=terms,
        tradable=True,
        deliverable="100 shares AAPL",
    )


def test_rule_scope_valid_on_monday_not_weekend() -> None:
    assert rule_scope_valid(now_ns=instant(SESSION, 10, 0))
    assert not rule_scope_valid(now_ns=instant(date(2026, 12, 19), 10, 0))
    scope = require_rule_scope(now_ns=instant(SESSION, 10, 0), shortlist=("a", "b"))
    assert scope.scope_id == RULE_SCOPE_ID
    assert scope.rule_revision == RULE_REVISION
    assert scope.max_monitored == MAX_MONITORED_CONTRACTS


def test_sustained_batches_independent_of_membership() -> None:
    assert SUSTAINED_BATCHES_REQUIRED == 5
    assert SUSTAINED_BATCHES_REQUIRED != 1
    assert MAX_MONITORED_CONTRACTS == 5
    assert MIN_READY_FOR_ENTRY == 1


def test_unknown_underlying_is_warming_not_session_insufficient() -> None:
    now = instant(SESSION, 10, 0)
    status = warmup_diagnostics(
        now_ns=now,
        underlying_bars=0,
        option_points={"c1": 10},
        shortlist=("c1",),
        underlying_known=False,
    )
    assert status.state is WarmupState.WARMING_UP
    assert status.underlying_known is False


def test_one_ready_contract_is_session_ready_despite_cold_sibling() -> None:
    now = instant(SESSION, 10, 0)
    status = warmup_diagnostics(
        now_ns=now,
        underlying_bars=256,
        option_points={"ready": 32, "cold": 2},
        shortlist=("ready", "cold"),
        underlying_known=True,
    )
    assert status.state is WarmupState.READY
    assert "still warming" in " ".join(status.reasons)


def test_cold_sibling_does_not_block_ready() -> None:
    health = evaluate_membership(
        shortlist=("ready", "cold", "illiquid"),
        iv_points={"ready": 32, "cold": 2, "illiquid": 0},
        mid_points={"ready": 32, "cold": 2, "illiquid": 0},
        underlying_bars=256,
        context_bars_required=256,
        underlying_known=True,
        degraded={"illiquid"},
        min_option_points=32,
    )
    assert health.ready_ids == ("ready",)
    assert "cold" in health.warming_ids
    assert health.degraded_ids == ("illiquid",)
    phases = {c.instrument_id: c.phase for c in health.contracts}
    assert phases["ready"] is ContractPhase.READY
    assert phases["cold"] is ContractPhase.WARMING


def test_screening_rejects_zero_bid_and_reserves_held() -> None:
    contracts = (_contract("held"), _contract("fresh", strike="101"), _contract("illiquid", strike="102"))
    quotes = {
        "held": ScreenQuote(
            bid=Decimal("0.40"),
            ask=Decimal("0.45"),
            bid_size=1,
            ask_size=1,
            iv=Decimal("0.2"),
            quote_age_ns=100_000_000,
            skew_ns=50_000_000,
            spot=Decimal("100"),
        ),
        "fresh": ScreenQuote(
            bid=Decimal("0.30"),
            ask=Decimal("0.35"),
            bid_size=2,
            ask_size=2,
            iv=Decimal("0.25"),
            quote_age_ns=100_000_000,
            skew_ns=50_000_000,
            spot=Decimal("100"),
            volume=10,
        ),
        "illiquid": ScreenQuote(
            bid=Decimal("0"),
            ask=Decimal("0.50"),
            bid_size=0,
            ask_size=1,
            iv=Decimal("0.25"),
            quote_age_ns=100_000_000,
            skew_ns=50_000_000,
            spot=Decimal("100"),
        ),
    }
    result = screen_membership(
        contracts,
        quotes,
        now_ns=instant(SESSION, 10, 0),
        cash=Decimal("100"),
        thresholds=ScreeningThresholds(max_monitored=5),
        held_ids=("held",),
        prior_monitored=("held",),
    )
    ids = tuple(item.contract.instrument_id for item in result.admitted)
    assert "held" in ids
    assert "fresh" in ids
    assert "illiquid" not in ids
    assert any(item[1].value == "nonpositive_bbo_or_size" for item in result.rejected)


def test_atomic_warmup_status_empty_view_is_unknown_not_insufficient() -> None:
    from optionsbeta.execution.real_source import WebullReadOnlySource
    from optionsbeta.market_data.runtime import SampleView

    now = instant(SESSION, 10, 0)
    empty = SampleView(
        coverage=SimpleNamespace(cutoff_ns=now),  # type: ignore[arg-type]
        candle_tails=(),
        state_generation=1,
        stream_generation=1,
        revision=1,
        stock_generation=1,
        synthetic=False,
        position=None,
    )
    source = WebullReadOnlySource(shortlist=("c1",))
    source.last_view = empty
    status = source.warmup_status(now_ns=now)
    assert status.underlying_known is False
    assert status.state is not WarmupState.SESSION_INSUFFICIENT
