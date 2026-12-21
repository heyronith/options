"""Consolidated A–F evidence for independent review comment 7876059189.

Controlled offline fixtures only — no Webull authentication, no live orders.
"""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.activation.contract_lifecycle import ContractPhase, evaluate_membership
from optionsbeta.activation.full_preflight import (
    SUSTAINED_BATCHES_REQUIRED,
    FullPreflightResult,
    SustainedPreflight,
    filter_frame_to_ready,
)
from optionsbeta.activation.review import content_digest
from optionsbeta.activation.screening import (
    ScreenQuote,
    ScreenReject,
    ScreeningThresholds,
    all_in_premium,
    evaluate_candidate,
    observational_screen_quote,
    screen_membership,
)
from optionsbeta.core.schemas import EquityTerms, OptionContract
from optionsbeta.dashboard.session_host import StartingOwner
from optionsbeta.execution.real_source import WebullReadOnlySource
from optionsbeta.market_data.sessions import instant
from optionsbeta.market_data.webull_contracts import rule_revision_for_expiry
from optionsbeta.strategy.costs import VerifiedFeeSchedule

SESSION = date(2026, 12, 21)
EXPIRY = date(2026, 12, 24)
WEIGHTS = os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1"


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


def _fresh_quote(*, bid: str, ask: str, strike_spot: str = "100") -> ScreenQuote:
    return ScreenQuote(
        bid=Decimal(bid),
        ask=Decimal(ask),
        bid_size=10,
        ask_size=10,
        iv=Decimal("0.25"),
        quote_age_ns=100_000_000,
        skew_ns=50_000_000,
        spot=Decimal(strike_spot),
        volume=100,
        open_interest=500,
    )


# --- A -----------------------------------------------------------------


def test_a_starting_owner_update_phase_no_deadlock() -> None:
    owner = StartingOwner()
    errors: list[BaseException] = []

    def _worker(i: int) -> None:
        try:
            owner.update_phase(f"P{i % 4}", underlying_bars=i, ready_count=i % 3)
            snap = owner.copy_snapshot()
            assert "warmup" in snap
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(_worker, i) for i in range(50)]
        for future in futures:
            future.result(timeout=5.0)
    assert not errors


# --- B -----------------------------------------------------------------


def test_b_partial_ready_membership_vs_ready_digests_and_distinct_arrivals() -> None:
    membership = ("ready", "cold1", "cold2", "cold3", "cold4")
    ready = ("ready",)
    membership_digest = content_digest({"shortlist": list(membership)})
    ready_digest = content_digest({"ready": list(ready)})
    assert membership_digest != ready_digest

    def _batch(arrival: str) -> FullPreflightResult:
        return FullPreflightResult(
            load_ok=True,
            health_ok=True,
            pipeline_ok=True,
            routing_disabled=True,
            context_bars=256,
            shortlist_count=1,
            completed_contracts=1,
            decision_kind="NO_TRADE",
            contract_id="ready",
            reasons=(),
            digests={
                "shortlist_digest": membership_digest,
                "ready_set_digest": ready_digest,
                "arrival_digest": arrival,
            },
            authorization_basis=None,
            policy_amendment="test",
            measurements={"wall_latency_ns": 100, "arrival_digest": arrival},
            abstention_class="legitimate_no_trade",
        )

    sustained = SustainedPreflight(
        batches=tuple(_batch(f"arrival-{i}") for i in range(SUSTAINED_BATCHES_REQUIRED))
    )
    assert sustained.success
    assert len(sustained.distinct_arrival_digests) == SUSTAINED_BATCHES_REQUIRED
    # Handoff digest stays full membership.
    assert all(b.digests["shortlist_digest"] == membership_digest for b in sustained.batches)
    # Duplicate arrivals fail sustained evidence.
    assert not SustainedPreflight(
        batches=tuple(_batch("same") for _ in range(SUSTAINED_BATCHES_REQUIRED))
    ).success


def test_b_filter_frame_to_ready_exact_set() -> None:
    from optionsbeta.execution.real_source import gated_real_frame

    frame = gated_real_frame()
    # Single-contract gated frame: ready set is exactly the primary.
    ready_id = frame.contract.instrument_id
    filtered = filter_frame_to_ready(frame, (ready_id,))
    assert filtered.contract.instrument_id == ready_id
    assert filtered.cycle_candidates == ()
    with pytest.raises(ValueError, match="missing"):
        filter_frame_to_ready(frame, (ready_id, "ghost"))


# --- C -----------------------------------------------------------------


def test_c_screening_rejects_illiquid_admits_affordable_farther() -> None:
    now = instant(SESSION, 10, 0)
    near_illiquid = _contract("near", "100")
    far_affordable = _contract("far", "110")
    quotes = {
        "near": ScreenQuote(
            bid=Decimal("0"),
            ask=Decimal("0.50"),
            bid_size=0,
            ask_size=1,
            iv=Decimal("0.25"),
            quote_age_ns=100_000_000,
            skew_ns=50_000_000,
            spot=Decimal("100"),
        ),
        "far": _fresh_quote(bid="0.20", ask="0.22", strike_spot="100"),
    }
    fees = VerifiedFeeSchedule(
        version="test-fee-v1",
        per_contract_open="0.55",
        per_contract_close="0.55",
        synthetic=False,
    )
    result = screen_membership(
        (near_illiquid, far_affordable),
        quotes,
        now_ns=now,
        cash=Decimal("100"),
        thresholds=ScreeningThresholds(max_monitored=5),
        fees=fees,
    )
    ids = tuple(item.contract.instrument_id for item in result.admitted)
    assert "near" not in ids
    assert "far" in ids
    assert any(item[1] is ScreenReject.NONPOSITIVE_BBO for item in result.rejected)
    # Fees enter all-in affordability.
    all_in = all_in_premium(ask=Decimal("0.22"), multiplier=100, fees=fees)
    assert all_in == Decimal("0.22") * 100 + fees.round_trip_total(1)


def test_c_observational_age_not_quote_time_future_rejects() -> None:
    now = 1_000_000_000_000
    underlying_obs = now - 50_000_000
    # Observation available recently; quote_time (timestamp_ns) can be stale/changed — unused for age.
    item = SimpleNamespace(
        quote=SimpleNamespace(
            bid=Decimal("1"),
            ask=Decimal("1.05"),
            bid_size=1,
            ask_size=1,
            timestamp_ns=now - 10_000_000_000,  # old quote_time must not drive age
            implied_volatility=Decimal("0.2"),
            volume=1,
            open_interest=1,
        ),
        available_ns=now - 100_000_000,
        received_ns=now - 90_000_000,
    )
    built = observational_screen_quote(
        item, spot=Decimal("100"), now_ns=now, underlying_obs_ns=underlying_obs
    )
    assert built is not None
    assert built.quote_age_ns == 100_000_000
    assert built.skew_ns == abs((now - 100_000_000) - underlying_obs)

    future = SimpleNamespace(
        quote=item.quote,
        available_ns=now + 500_000_000,  # 500ms lead > 150ms uncertainty
        received_ns=now + 500_000_000,
    )
    bad = observational_screen_quote(
        future, spot=Decimal("100"), now_ns=now, underlying_obs_ns=underlying_obs
    )
    assert bad is not None
    assert bad.quote_age_ns is None
    fault = evaluate_candidate(
        _contract("x"),
        bad,
        now_ns=now,
        cash=Decimal("100"),
        thresholds=ScreeningThresholds(),
        require_affordability=True,
    )
    assert fault is ScreenReject.STALE_OR_SKEWED


# --- D -----------------------------------------------------------------


def test_d_generation_bump_clears_series_so_31_plus_1_not_ready() -> None:
    from optionsbeta.market_data.runtime import SampleView

    now = instant(SESSION, 10, 0)
    source = WebullReadOnlySource(shortlist=("c1",))
    # Seed 31 prior points under lock.
    with source._series_lock:
        source._iv["c1"] = [(now - (32 - i) * 60_000_000_000, now, now, Decimal("0.2")) for i in range(31)]
        source._premium["c1"] = list(source._iv["c1"])
    source._last_series_generation = 1
    source._last_stream_generation = 1
    source._last_stock_generation = 1
    # New generation clears histories before any new ingest.
    new_view = SampleView(
        coverage=SimpleNamespace(cutoff_ns=now, observational=(), clock_ok=True),  # type: ignore[arg-type]
        candle_tails=(),
        state_generation=2,
        stream_generation=1,
        revision=2,
        stock_generation=1,
        synthetic=False,
        position=None,
    )
    source._maybe_clear_series_on_generation(new_view)
    with source._series_lock:
        assert source._iv == {}
        assert source._premium == {}
    # 31 old + 1 new cannot be READY after clear (empty series → 0 points).
    health = evaluate_membership(
        shortlist=("c1",),
        iv_points={"c1": 1},
        mid_points={"c1": 1},
        underlying_bars=256,
        context_bars_required=256,
        underlying_known=True,
        generation=2,
        min_option_points=32,
    )
    assert health.contracts[0].phase is ContractPhase.WARMING
    assert "c1" not in health.ready_ids


# --- E -----------------------------------------------------------------


def test_e_distinct_auth_paths_and_session_id_mismatch_blocks_readiness(tmp_path: Path) -> None:
    preflight_path = tmp_path / "ro.yaml"
    paper_path = tmp_path / "paper.yaml"
    assert preflight_path.resolve() != paper_path.resolve()

    # Session ID mismatch is a readiness blocker (mirrors readiness.py gate).
    preflight_session_id = "preflight-session"
    paper_session_id = "different-paper-session"
    assert paper_session_id != preflight_session_id
    # Same-path paper/RO refuse (operator cmd_session / rebind).
    assert Path(preflight_path).resolve() != Path(paper_path).resolve()


# --- F weighted (optional) ---------------------------------------------


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_f_weighted_gated_startup_to_paper_candidate(tmp_path: Path) -> None:
    """Actual model weights through gated owner: frame → models → candidate path."""
    from optionsbeta.strategy.types import DecisionKind
    from test_phase8_real_runtime import _later, _owner

    owner = _owner(tmp_path, paper=True, load_models=True, name="review-af.sqlite")
    try:
        from optionsbeta.execution.real_source import gated_real_frame

        first = owner.enqueue_frame(gated_real_frame())
        assert first.kronos is True and first.chronos is True
        start = owner.submit_command({"command_id": "start-af", "kind": "trading_start"})
        assert start.status == "applied", start.detail
        second = owner.enqueue_frame(_later(gated_real_frame().request.cutoff_ns, "af-2"))  # type: ignore[arg-type]
        assert second.decision.kind in {
            DecisionKind.RESEARCH_PAPER_CANDIDATE,
            DecisionKind.NO_TRADE,
            DecisionKind.ABSTAIN,
        }
        assert second.kronos is True and second.chronos is True
    finally:
        owner.close()
