"""Behavior-level evidence for review 7876059189 B–E through production entry points.

Offline stubs and labeled gated test doubles only (synthetic). No Webull access,
no authentication, no live orders. The unweighted preflight test runs the real
``run_full_load_preflight`` digest code without models and overrides only the
pipeline outcome fields; the weighted test runs it end to end with real models.
"""

from __future__ import annotations

import json
import os
from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.activation import full_preflight as full_preflight_module
from optionsbeta.activation import review as review_module
from optionsbeta.activation import risk_diagnostic as risk_module
from optionsbeta.activation.contract_lifecycle import ContractPhase, evaluate_membership
from optionsbeta.activation.full_preflight import SUSTAINED_BATCHES_REQUIRED, SustainedPreflight
from optionsbeta.activation.review import content_digest, current_git_head, parse_preflight_report, write_preflight_report
from optionsbeta.activation.risk_diagnostic import RiskDiagnostic
from optionsbeta.activation.scope import DATED_SCOPE_ID
from optionsbeta.activation.screening import ScreenQuote, ScreenReject, ScreeningThresholds, screen_membership
from optionsbeta.activation.warmup import warmup_diagnostics
from optionsbeta.config import PricingConfig, load_config
from optionsbeta.core.schemas import Candle, DataQuality, EquityTerms, OptionContract
from optionsbeta.execution.real_source import (
    GATED_CONTRACT_ID,
    SourceRejected,
    WebullReadOnlySource,
    gated_real_frame,
    restamp_gated_frame,
)
from optionsbeta.market_data.runtime import MarketRuntime, SampleView
from optionsbeta.market_data.sessions import MINUTE, instant, regular_session
from optionsbeta.market_data.state import CandleObservation
from optionsbeta.market_data.webull_contracts import rule_revision_for_expiry
from optionsbeta.operator import __main__ as operator_module
from optionsbeta.strategy.costs import VerifiedFeeSchedule

WEIGHTS = os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1"
SESSION = date(2026, 12, 21)
PRIOR_SESSION = date(2026, 12, 18)
EXPIRY = date(2026, 12, 24)
COLD = ("COLD-1", "COLD-2", "COLD-3", "COLD-4")
MEMBERSHIP = (GATED_CONTRACT_ID, *COLD)
READY = (GATED_CONTRACT_ID,)
FAR_FUTURE = "2099-01-01T00:00:00Z"


def _fees() -> VerifiedFeeSchedule:
    return VerifiedFeeSchedule(
        version="gated-test-fee-not-live-v1",
        per_contract_open="0.55",
        per_contract_close="0.55",
        synthetic=False,
    )


def _pricing() -> PricingConfig:
    return PricingConfig(
        enabled=True,
        risk_free_rate=Decimal("0.05"),
        rate_assumption_version="gated-test-rate-not-live-v1",
        dividend_assumption="explicit_verified",
        dividend_schedule_kind="continuous_yield",
        dividend_yield=Decimal("0"),
        dividend_assumption_version="gated-test-dividend-not-live-v1",
    )


def _attestation(path: Path) -> Path:
    path.write_text(
        "\n".join(
            [
                "OPTIONSBETA_OWNER_ATTESTATION",
                "owner_statement: synthetic test attestation; no Webull access",
                "policy_amendment: 7818703537",
                "mode: no_market_data_retention",
                f"scope: {DATED_SCOPE_ID}",
                "authorization_basis: owner_confirmed_webull_licensing_processing_retention",
                f"expires_utc: {FAR_FUTURE}",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def _inputs(path: Path) -> Path:
    path.write_text(
        "\n".join(
            [
                "fee_version: gated-test-fee-not-live-v1",
                "fee_per_contract_open: 0.55",
                "fee_per_contract_close: 0.55",
                "rate_assumption_version: gated-test-rate-not-live-v1",
                "risk_free_rate: 0.05",
                "dividend_assumption_version: gated-test-dividend-not-live-v1",
                "dividend_schedule_kind: continuous_yield",
                "dividend_yield: 0",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def _auth_file(path: Path, *, session_id: str, mode: str) -> Path:
    path.write_text(
        "\n".join(
            [
                "OPTIONSBETA_SESSION_AUTHORIZATION",
                f"session_id: {session_id}",
                f"mode: {mode}",
                f"scope: {DATED_SCOPE_ID}",
                f"expires_utc: {FAR_FUTURE}",
                "owner_statement: synthetic test authorization; no Webull access",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def _contract(instrument_id: str, strike: str) -> OptionContract:
    expiry_ns = instant(EXPIRY, 23, 59)
    close = instant(EXPIRY, 16, 0)
    terms = EquityTerms(
        clearing_method="PHYSICAL",
        source_revision=rule_revision_for_expiry(EXPIRY),
        underlying_id="AAPL",
        effective_ns=instant(SESSION, 0),
        last_regular_ns=close,
        last_curb_ns=close + 15 * 60 * 10**9,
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


def _quote(bid: str, ask: str, *, size: int = 10) -> ScreenQuote:
    return ScreenQuote(
        bid=Decimal(bid),
        ask=Decimal(ask),
        bid_size=size,
        ask_size=size,
        iv=Decimal("0.25"),
        quote_age_ns=100_000_000,
        skew_ns=50_000_000,
        spot=Decimal("100"),
    )


# --- B: partial-ready handoff through the operator preflight loop ---------


class _PartialReadySource:
    """Synthetic 5-member source: one READY contract plus four cold siblings.

    Every capture replaces ``last_view`` with a distinct opaque token so the test
    can prove which capture graded the ready set of each scored batch.
    """

    def __init__(self, *, frames: list, start_ns: int) -> None:
        self._runtime = SimpleNamespace()
        self.shortlist: tuple[str, ...] = ()
        self.last_view: object | None = None
        self._frames = frames
        self._start_ns = start_ns
        self.samples = 0
        self.captures = 0
        self.graded_views: list[object] = []
        self.sample_views: list[object] = []

    def _capture(self, label: str) -> str:
        self.captures += 1
        self.last_view = f"{label}-{self.captures}"
        return self.last_view

    def require_authorized_session(self) -> None:
        return None

    def sample(self, *, now_ns: int, now_mono_ns: int):
        frame = self._frames[min(self.samples, len(self._frames) - 1)]
        self.samples += 1
        self.sample_views.append(self._capture("sample"))
        cold = tuple(
            replace(frame, contract=frame.contract.model_copy(update={"instrument_id": cid}))
            for cid in COLD
        )
        return replace(frame, cycle_candidates=cold)

    def warmup_status(self, *, now_ns: int, min_option_points: int = 32, view: object | None = None):
        if view is None:
            self._capture("warmup")
        return warmup_diagnostics(
            now_ns=instant(SESSION, 9, 30) + 33 * MINUTE,
            underlying_bars=256,
            option_points={GATED_CONTRACT_ID: 32, **{cid: 3 for cid in COLD}},
            shortlist=MEMBERSHIP,
        )

    def membership_health(self, *, now_ns: int, min_option_points: int = 32, view: object | None = None):
        if view is None:
            view = self._capture("health")
        self.graded_views.append(view)
        return evaluate_membership(
            shortlist=MEMBERSHIP,
            iv_points={GATED_CONTRACT_ID: 32, **{cid: 3 for cid in COLD}},
            mid_points={GATED_CONTRACT_ID: 32, **{cid: 3 for cid in COLD}},
            underlying_bars=256,
            context_bars_required=256,
            underlying_known=True,
            min_option_points=min_option_points,
        )

    def capture_postcompute_books(
        self,
        *,
        now_ns: int,
        now_mono_ns: int,
        ready: tuple[str, ...],
        min_option_points: int = 32,
    ) -> dict[str, object]:
        from optionsbeta.execution.real_pipeline import BookUpdate

        del now_ns, now_mono_ns, min_option_points
        self._capture("refresh")
        frame = self._frames[min(max(self.samples - 1, 0), len(self._frames) - 1)]
        members = {
            frame.contract.instrument_id: frame,
            **{item.contract.instrument_id: item for item in frame.cycle_candidates},
        }
        books = {}
        for contract_id in ready:
            item = members.get(contract_id, frame)
            books[contract_id] = BookUpdate(
                contract=item.contract,
                option_book=item.option_book,
                underlying_book=item.underlying_book,
                source_kind=item.source_kind,
                observed_iv=item.observed_iv,
                observed_iv_known=item.observed_iv is not None,
            )
        return {"books": books, "ready_ids": ready, "capture_epoch": getattr(self, "capture_epoch", None)}

    def field_presence_report(self) -> dict[str, object]:
        return {"samples": self.samples, "note": "counts only"}


def _distinct_frames(count: int) -> list:
    base = gated_real_frame()
    return [
        restamp_gated_frame(
            base,
            now_ns=base.request.cutoff_ns + (index + 1) * MINUTE,
            now_mono_ns=(index + 1) * MINUTE,
            generation=index + 1,
        )
        for index in range(count)
    ]


def _run_operator_preflight(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, frames: list):
    attestation = _attestation(tmp_path / "attestation.txt")
    inputs_path = _inputs(tmp_path / "inputs.txt")
    report = tmp_path / "preflight_report.txt"
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(attestation))
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setattr(operator_module, "PREFLIGHT_POLL_S", 0.0)
    clock = iter(range(instant(SESSION, 11, 0), instant(SESSION, 12, 0), 1_000_000))
    monkeypatch.setattr(operator_module, "_now_ns", lambda: next(clock))
    monkeypatch.setattr(review_module, "git_tree_clean", lambda: True)
    monkeypatch.setattr(
        risk_module,
        "run_risk_diagnostic",
        lambda **_: RiskDiagnostic(exercised=True, positive_approved=True, negatives_rejected={"synthetic": True}),
    )
    calls: list[dict[str, object]] = []
    real = full_preflight_module.run_full_load_preflight

    def _recording(frame, **kwargs):
        calls.append(
            {
                "frame_ids": (frame.contract.instrument_id, *(c.contract.instrument_id for c in frame.cycle_candidates)),
                "shortlist": kwargs["shortlist"],
                "membership": kwargs["membership_shortlist"],
            }
        )
        # Real digests/coverage over the filtered frame; models absent, so only the
        # pipeline outcome is overridden (labeled synthetic evidence).
        result = real(frame, **{**kwargs, "kronos": None, "chronos": None, "load_models": False})
        return replace(
            result,
            load_ok=True,
            health_ok=True,
            pipeline_ok=True,
            completed_contracts=result.shortlist_count,
            decision_kind="NO_TRADE",
            abstention_class="legitimate_no_trade",
            reasons=(),
        )

    monkeypatch.setattr(full_preflight_module, "run_full_load_preflight", _recording)
    config = load_config("config/system.yaml")
    forecasting = config.forecasting.model_copy(
        update={"enabled": True, "context_bars": len(frames[0].request.candles)}
    )
    source = _PartialReadySource(frames=frames, start_ns=instant(SESSION, 11, 0))
    inputs = SimpleNamespace(pricing=_pricing(), fees=_fees(), source_path=str(inputs_path))
    auth = SimpleNamespace(expires_utc=datetime(2099, 1, 1, tzinfo=timezone.utc), session_id="shared-session")
    run = lambda: operator_module._preflight_on_source(  # noqa: E731
        source,
        auth=auth,
        inputs=inputs,
        shortlist=MEMBERSHIP,
        config=config,
        forecasting=forecasting,
        kronos=object(),
        chronos=object(),
    )
    return run, source, calls, report


def test_operator_preflight_scores_ready_subset_and_binds_full_membership(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, source, calls, report = _run_operator_preflight(
        tmp_path, monkeypatch, _distinct_frames(2 * (SUSTAINED_BATCHES_REQUIRED + 1))
    )
    payload = run()
    assert payload["success"] is True and payload["live_routing"] is False
    assert len(calls) == SUSTAINED_BATCHES_REQUIRED
    for call in calls:
        assert call["frame_ids"] == READY, "cold siblings are filtered out of the scored cycle"
        assert call["shortlist"] == READY
        assert call["membership"] == MEMBERSHIP
    # Each scored batch is graded from the capture behind its own sample.
    # Post-compute refresh captures books independently and does not resample a forecast frame.
    batch_grades = source.graded_views[-SUSTAINED_BATCHES_REQUIRED:]
    assert batch_grades == source.sample_views[-SUSTAINED_BATCHES_REQUIRED:]
    assert len(batch_grades) == SUSTAINED_BATCHES_REQUIRED
    assert all(str(view).startswith("sample-") for view in batch_grades)
    assert payload["sustained"]["distinct_arrival_digests"] == SUSTAINED_BATCHES_REQUIRED

    parsed = parse_preflight_report(report, git_head=current_git_head(), scope=DATED_SCOPE_ID)
    # Readiness compares this to content_digest({"shortlist": frozen membership}).
    assert parsed.shortlist_digest == content_digest({"shortlist": list(MEMBERSHIP)})
    assert parsed.completed_contracts == len(READY)
    detail = json.loads(report.with_suffix(".full.json").read_text(encoding="utf-8"))
    assert detail["digests"]["shortlist_digest"] == parsed.shortlist_digest
    assert detail["digests"]["ready_set_digest"] == content_digest({"ready": list(READY)})
    assert detail["measurements"]["membership_shortlist"] == list(MEMBERSHIP)
    assert detail["measurements"]["ready_set"] == list(READY)


def test_operator_preflight_fails_closed_on_duplicate_arrivals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    same = _distinct_frames(1)
    run, _source, calls, report = _run_operator_preflight(tmp_path, monkeypatch, same)
    with pytest.raises(SystemExit) as exc:
        run()
    assert exc.value.code == 2
    assert len(calls) == SUSTAINED_BATCHES_REQUIRED, "each batch individually passed"
    failed = json.loads(report.with_suffix(".failed.json").read_text(encoding="utf-8"))
    assert failed["detail"]["sustained"]["distinct_arrival_digests"] == 1
    assert not report.exists(), "duplicate arrivals never leave a success report"


def test_filter_frame_to_ready_drops_cold_siblings_and_rejects_missing_ready() -> None:
    from optionsbeta.activation.full_preflight import filter_frame_to_ready

    frame = _PartialReadySource(frames=_distinct_frames(1), start_ns=0).sample(now_ns=0, now_mono_ns=0)
    assert {frame.contract.instrument_id, *(c.contract.instrument_id for c in frame.cycle_candidates)} == set(MEMBERSHIP)
    filtered = filter_frame_to_ready(frame, READY)
    assert (filtered.contract.instrument_id, *(c.contract.instrument_id for c in filtered.cycle_candidates)) == READY
    reordered = filter_frame_to_ready(frame, ("COLD-2", GATED_CONTRACT_ID))
    assert (reordered.contract.instrument_id, *(c.contract.instrument_id for c in reordered.cycle_candidates)) == (
        "COLD-2",
        GATED_CONTRACT_ID,
    )
    with pytest.raises(ValueError):
        filter_frame_to_ready(frame, (GATED_CONTRACT_ID, "GHOST"))
    with pytest.raises(ValueError):
        filter_frame_to_ready(frame, ())


# --- C: screening through the runtime selection path ----------------------


def test_screening_prefers_affordable_farther_strike_over_wide_nearer() -> None:
    near, far = _contract("near", "100"), _contract("far", "105")
    result = screen_membership(
        (near, far),
        {"near": _quote("0.10", "0.40"), "far": _quote("0.20", "0.22")},
        now_ns=instant(SESSION, 10, 0),
        cash=Decimal("100"),
        thresholds=ScreeningThresholds(max_monitored=5),
        fees=_fees(),
    )
    assert tuple(item.contract.instrument_id for item in result.admitted) == ("far",)
    assert ("near", ScreenReject.WIDE_SPREAD, ScreenReject.WIDE_SPREAD.value) in result.rejected


def test_screening_affordability_includes_round_trip_fees() -> None:
    # $49.00 premium passes the $50 cap alone; +$1.10 round-trip fees does not.
    contract = _contract("edge", "100")
    quotes = {"edge": _quote("0.48", "0.49")}
    now = instant(SESSION, 10, 0)
    with_fees = screen_membership((contract,), quotes, now_ns=now, cash=Decimal("100"), fees=_fees())
    assert with_fees.admitted == ()
    assert with_fees.rejected[0][1] is ScreenReject.UNAFFORDABLE
    without_fees = screen_membership((contract,), quotes, now_ns=now, cash=Decimal("100"))
    assert [item.contract.instrument_id for item in without_fees.admitted] == ["edge"]


class _ScreenRuntime:
    """Minimal synthetic stand-in for MarketRuntime selection state."""

    def __init__(self, contracts: tuple[OptionContract, ...], observations: dict[str, object], *, position: str | None = None):
        self.nearest_calls = 0
        outer = self

        class _Universe:
            def __init__(self) -> None:
                self.contracts = contracts

            def shortlist(self, spots, limit, position):
                outer.nearest_calls += 1
                return contracts[:limit]

        self.universe = _Universe()
        self.poller = SimpleNamespace(policy=SimpleNamespace(max_observation_age_ns=2_000_000_000), contracts={})
        self.state = SimpleNamespace(latest=lambda key, now, age, now_mono_ns=None: observations.get(key))
        self.position = position
        self.admission = SimpleNamespace(limit=5)
        self.screening_cash = None
        self.screening_fees = _fees()


def _observation(bid: str, ask: str, *, now: int, size: int = 10) -> object:
    return SimpleNamespace(
        quote=SimpleNamespace(
            bid=Decimal(bid),
            ask=Decimal(ask),
            bid_size=size,
            ask_size=size,
            implied_volatility=Decimal("0.25"),
            volume=None,
            open_interest=None,
        ),
        available_ns=now - 100_000_000,
        received_ns=now - 100_000_000,
    )


def test_runtime_selection_screens_and_never_forces_nearest_on_zero_admits() -> None:
    now = instant(SESSION, 10, 0)
    near, far = _contract("near", "100"), _contract("far", "105")
    screened = _ScreenRuntime(
        (near, far), {"near": _observation("0", "0.50", now=now, size=0), "far": _observation("0.20", "0.22", now=now)}
    )
    picked = MarketRuntime._screened_or_nearest(screened, {"AAPL": Decimal("100")}, {"AAPL": now - 50_000_000}, now=now, mono=0)  # type: ignore[arg-type]
    assert tuple(c.instrument_id for c in picked) == ("far",) and screened.nearest_calls == 0

    dead = _ScreenRuntime((near, far), {"near": _observation("0", "0.50", now=now, size=0), "far": _observation("0", "0.40", now=now, size=0)})
    assert MarketRuntime._screened_or_nearest(dead, {"AAPL": Decimal("100")}, {"AAPL": now}, now=now, mono=0) == ()  # type: ignore[arg-type]
    assert dead.nearest_calls == 0, "quotes present and none admitted: no nearest-strike force"

    held = _ScreenRuntime((near, far), {"near": _observation("0", "0.50", now=now, size=0)}, position="near")
    kept = MarketRuntime._screened_or_nearest(held, {"AAPL": Decimal("100")}, {"AAPL": now}, now=now, mono=0)  # type: ignore[arg-type]
    assert tuple(c.instrument_id for c in kept) == ("near",), "held position stays monitored"

    unquoted = _ScreenRuntime((near, far), {})
    MarketRuntime._screened_or_nearest(unquoted, {"AAPL": Decimal("100")}, {"AAPL": now}, now=now, mono=0)  # type: ignore[arg-type]
    assert unquoted.nearest_calls == 1, "no option quotes yet: bounded nearest-strike bootstrap"


# --- D: generation bump clears series through the source warmup path -------


def _bar(start: int) -> CandleObservation:
    candle = Candle(
        instrument_id="AAPL",
        start_ns=start,
        end_ns=start + MINUTE,
        open=Decimal("100"),
        high=Decimal("100"),
        low=Decimal("100"),
        close=Decimal("100"),
        volume=Decimal("1"),
        is_complete=True,
        data_quality=DataQuality.COMPLETE_FIELDS,
    )
    return CandleObservation(candle, start + MINUTE, start + MINUTE, "gated-test-double", "aapl", SESSION, 1)


def _view(*, generation: int, cutoff: int, bars: tuple[CandleObservation, ...]) -> SampleView:
    return SampleView(
        coverage=SimpleNamespace(cutoff_ns=cutoff, observational=(), clock_ok=True),  # type: ignore[arg-type]
        candle_tails=(("AAPL", bars),),
        state_generation=generation,
        stream_generation=1,
        revision=generation,
        stock_generation=1,
        synthetic=False,
        position=None,
    )


def _ingest(source: WebullReadOnlySource, end_ns: int) -> None:
    from optionsbeta.execution.real_source import _ingest_raw

    with source._series_lock:
        for store, value in ((source._iv, Decimal("0.25")), (source._premium, Decimal("1.00"))):
            store["c1"] = _ingest_raw(
                store.setdefault("c1", []),
                available_ns=end_ns - 1_000_000_000,
                receipt_ns=end_ns - 1_000_000_000,
                quote_time_ns=end_ns - 2_000_000_000,
                value=value,
            )


@pytest.mark.parametrize("bump", [False, True])
def test_generation_bump_rewarms_so_31_old_plus_1_new_is_not_ready(bump: bool) -> None:
    today = regular_session(SESSION)
    prior = regular_session(PRIOR_SESSION)
    assert today is not None and prior is not None
    live_starts = [today.open_ns + i * MINUTE for i in range(40)]
    prior_starts = [prior.close_ns - (216 - i) * MINUTE for i in range(216)]
    bars = tuple(_bar(start) for start in (*prior_starts, *live_starts))
    cutoff = live_starts[-1] + MINUTE
    source = WebullReadOnlySource(shortlist=("c1",))
    old = _view(generation=1, cutoff=cutoff - MINUTE, bars=bars[:-1])
    source._maybe_clear_series_on_generation(old)
    for start in live_starts[-32:-1]:
        _ingest(source, start + MINUTE)
    current = _view(generation=2 if bump else 1, cutoff=cutoff, bars=bars)
    if bump:
        current = replace(current, stream_generation=2)
    source._maybe_clear_series_on_generation(current)
    _ingest(source, cutoff)
    status = source.warmup_status(now_ns=cutoff, view=current)
    health = source.membership_health(now_ns=cutoff, view=current)
    assert status.underlying_known and status.underlying_bars >= 256
    phase = health.contracts[0].phase
    if bump:
        assert dict(status.option_points)["c1"] == 1
        assert "c1" not in health.ready_ids
    else:
        assert dict(status.option_points)["c1"] == 32
        # Fixture capture has no current option observation, so it cannot be READY.
        assert phase is ContractPhase.DEGRADED
        assert "c1" not in health.ready_ids


# --- E: authorization hard stops -------------------------------------------


def _passing_report(path: Path, *, session_id: str) -> None:
    write_preflight_report(
        path,
        {
            "git_head": current_git_head(),
            "scope": DATED_SCOPE_ID,
            "session_id": session_id,
            "load_ok": True,
            "health_ok": True,
            "executed_utc": "2026-12-21T18:00:00Z",
            "shortlist_digest": content_digest({"shortlist": list(MEMBERSHIP)}),
            "inputs_digest": "def",
            "attestation_digest": "ghi",
            "tree_clean": True,
            "config_digest": "jkl",
            "pipeline_ok": True,
            "completed_contracts": 1,
            "abstention_class": "legitimate_no_trade",
            "decision_kind": "NO_TRADE",
            "session_date": "2026-12-21",
            "expiry": "2027-01-04",
            "frame_digest": "frame",
            "decision_digest": "decision",
            "sustained_valid_batches": SUSTAINED_BATCHES_REQUIRED,
            "risk_exercised": True,
        },
    )


@pytest.mark.parametrize("paper_session_id,blocked", [("shared-session", False), ("other-session", True)])
def test_readiness_requires_paper_session_id_to_match_preflight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, paper_session_id: str, blocked: bool
) -> None:
    from optionsbeta.activation.readiness import build_readiness_packet

    report = tmp_path / "preflight.txt"
    _passing_report(report, session_id="shared-session")
    paper = _auth_file(tmp_path / "paper.txt", session_id=paper_session_id, mode="paper_session")
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(report))
    monkeypatch.setenv("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", str(paper))
    packet = build_readiness_packet(git_head=current_git_head(), now_ns=instant(SESSION, 14, 0))
    mismatch = [item for item in packet.blockers if "session_id does not match" in item]
    assert bool(mismatch) is blocked
    if blocked:
        assert packet.go is False


class _FakeServer:
    def __init__(self) -> None:
        self.should_exit = False


@pytest.mark.parametrize("variant", ["missing", "same", "same_via_dotdot"])
def test_cmd_session_refuses_without_distinct_paper_authorization_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], variant: str
) -> None:
    from optionsbeta.dashboard import session_host

    server = _FakeServer()
    monkeypatch.setattr(session_host, "start_dashboard_thread", lambda slot, *, config: (None, server))
    preflight = _auth_file(tmp_path / "ro.txt", session_id="shared-session", mode="read_only_preflight")
    monkeypatch.setenv("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", str(preflight))
    monkeypatch.delenv("OPTIONSBETA_PAPER_AUTHORIZATION_PATH", raising=False)
    argv = ["session", "--authorize-read-only"]
    if variant == "same":
        argv += ["--paper-authorization", str(preflight)]
    elif variant == "same_via_dotdot":
        (tmp_path / "sub").mkdir()
        argv += ["--paper-authorization", str(tmp_path / "sub" / ".." / "ro.txt")]
    with pytest.raises(SystemExit) as exc:
        operator_module.main(argv)
    assert exc.value.code == 2
    body = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert body["status"] == "NO-GO" and body["live_routing"] is False
    assert "distinct" in body["reason"]
    assert server.should_exit is True, "dashboard is shut down on refusal"


def test_rebind_refuses_same_path_rewritten_to_paper(tmp_path: Path) -> None:
    import threading

    path = _auth_file(tmp_path / "auth.txt", session_id="shared-session", mode="read_only_preflight")
    source = WebullReadOnlySource(authorization_path=str(path), shortlist=READY, runtime=object())  # type: ignore[arg-type]
    release = threading.Event()
    thread = threading.Thread(target=release.wait, daemon=True)
    thread.start()
    try:
        source._thread = thread  # type: ignore[assignment]
        source._connected = True
        source.connect_mode = source._authorized_mode = "read_only_preflight"
        source._authorized_session_id = "shared-session"
        _auth_file(path, session_id="shared-session", mode="paper_session")
        with pytest.raises(SourceRejected, match="distinct"):
            source.rebind_authorization(mode="paper_session", authorization_path=str(path))
        assert source._authorized_mode == "read_only_preflight"
    finally:
        release.set()
        thread.join(timeout=2)


# --- F: weighted end-to-end preflight with real models --------------------


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_weighted_partial_ready_sustained_preflight_with_real_models(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Five distinct gated arrivals through real Kronos/Chronos; membership stays the full five."""
    from optionsbeta.activation.full_preflight import warm_models
    from optionsbeta.core.clock import ReplayClock

    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(_attestation(tmp_path / "attestation.txt")))
    config = load_config("config/system.yaml")
    frames = _distinct_frames(SUSTAINED_BATCHES_REQUIRED)
    forecasting = config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frames[0].request.candles)})
    kronos, chronos, reasons = warm_models(forecasting, models_root=Path(__file__).resolve().parents[1])
    assert not reasons and kronos is not None and chronos is not None
    clock = ReplayClock(gated_real_frame().request.cutoff_ns)
    batches = []
    for frame in frames:
        # Restamped frames advance utc and mono together; the replay clock must follow both.
        clock.advance_to(frame.request.cutoff_ns)
        batches.append(
            full_preflight_module.run_full_load_preflight(
                frame,
                forecasting=forecasting,
                pricing=_pricing(),
                fees=_fees(),
                clock=clock,
                config=config,
                shortlist=READY,
                membership_shortlist=MEMBERSHIP,
                inputs_path=str(_inputs(tmp_path / "inputs.txt")),
                git_head=current_git_head(),
                kronos=kronos,
                chronos=chronos,
                models_already_warm=True,
                # Configuration version 3 revalidates a post-compute capture.
                # This controlled capture is the same gated observation, and it
                # is accepted only while its books remain fresh at validation.
                refresh_frame=lambda frame=frame: frame,
            )
        )
    for batch in batches:
        assert batch.health_ok and batch.load_ok and batch.live_routing is False
        assert batch.completed_contracts == 1, batch.reasons
        assert batch.success, (batch.abstention_class, batch.reasons)
        assert batch.digests["shortlist_digest"] == content_digest({"shortlist": list(MEMBERSHIP)})
        assert batch.digests["ready_set_digest"] == content_digest({"ready": list(READY)})
    sustained = SustainedPreflight(batches=tuple(batches))
    assert sustained.success
    assert len(sustained.distinct_arrival_digests) == SUSTAINED_BATCHES_REQUIRED
