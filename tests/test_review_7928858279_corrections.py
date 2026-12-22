"""Targeted regressions for independent review comment 7928858279.

All observations are labeled gated test doubles. They are synthetic engineering
evidence and are not genuine Webull observations. Controlled clocks advance
without waiting for wall-clock seconds.
"""

from __future__ import annotations

import os
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.activation import full_preflight as full_preflight_module
from optionsbeta.activation.full_preflight import warm_models
from optionsbeta.config import load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.execution.real_pipeline import BookUpdate, RealFrame
from optionsbeta.execution.real_source import (
    GATED_CONTRACT_ID,
    GATED_SOURCE,
    gated_aapl_contract,
    gated_book,
    gated_real_frame,
)
from optionsbeta.strategy.types import DecisionKind
from test_review_7876059189_evidence import _attestation, _fees, _inputs, _pricing
from test_review_7926666770_compute_budget import ControlledClock, _install_compute, _owner, _start, _update

pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 to run local model weights",
)

NS = 1_000_000_000
SECONDARY_ID = "AAPL261218C00105000"
ROOT = Path(__file__).resolve().parents[1]


def _secondary(primary: RealFrame, *, observed_iv: Decimal | None = Decimal("0.05"), age_ns: int = 0) -> RealFrame:
    contract = gated_aapl_contract().model_copy(
        update={"instrument_id": SECONDARY_ID, "option_symbol": SECONDARY_ID, "strike": Decimal("105")}
    )
    request = primary.request.model_copy(
        update={
            "request_id": "gated-secondary",
            "contract_id": SECONDARY_ID,
            "iv_series": tuple(
                point.model_copy(update={"contract_id": SECONDARY_ID, "instrument_id": SECONDARY_ID})
                for point in primary.request.iv_series
            ),
            "premium_series": tuple(
                point.model_copy(update={"contract_id": SECONDARY_ID, "instrument_id": SECONDARY_ID})
                for point in primary.request.premium_series
            ),
        }
    )
    available = primary.request.cutoff_ns - age_ns
    return RealFrame(
        request=request,
        contract=contract,
        option_book=gated_book(instrument_id=SECONDARY_ID, available_ns=available, bid="0.01", ask="0.04"),
        underlying_book=gated_book(
            instrument_id="AAPL",
            available_ns=available,
            bid=str(primary.underlying_book.bid),
            ask=str(primary.underlying_book.ask),
        ),
        observed_iv=observed_iv,
        source_kind=GATED_SOURCE,
        synthetic=False,
    )


def _cycle(primary: RealFrame, secondary: RealFrame) -> RealFrame:
    return replace(primary, cycle_candidates=(secondary,))


def _models():
    config = load_config("config/system.yaml")
    frame = gated_real_frame()
    forecasting = config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frame.request.candles)})
    kronos, chronos, reasons = warm_models(forecasting, models_root=ROOT)
    assert not reasons and kronos is not None and chronos is not None
    return config, forecasting, kronos, chronos


def _preflight(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, frame: RealFrame, refresh, clock):
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(_attestation(tmp_path / "attestation.txt")))
    config, forecasting, kronos, chronos = _models()
    ids = tuple(item.contract.instrument_id for item in (frame, *frame.cycle_candidates))
    return full_preflight_module.run_full_load_preflight(
        frame,
        forecasting=forecasting,
        pricing=_pricing(),
        fees=_fees(),
        clock=clock,
        config=config,
        shortlist=ids,
        membership_shortlist=ids,
        inputs_path=str(_inputs(tmp_path / "inputs.txt")),
        git_head="synthetic-review-test",
        kronos=kronos,
        chronos=chronos,
        models_already_warm=True,
        models_root=ROOT,
        refresh_frame=refresh,
    )


@pytest.mark.parametrize("defect", ["missing_iv", "stale_quote", "omitted"])
def test_two_contract_preflight_rejects_one_unusable_refreshed_contract(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, defect: str
) -> None:
    primary = gated_real_frame()
    secondary = _secondary(primary)
    frame = _cycle(primary, secondary)
    if defect == "missing_iv":
        refreshed = _cycle(primary, _secondary(primary, observed_iv=None))
    elif defect == "stale_quote":
        refreshed = _cycle(primary, _secondary(primary, age_ns=3 * NS))
    else:
        refreshed = primary
    clock = ReplayClock(primary.request.cutoff_ns)
    result = _preflight(tmp_path, monkeypatch, frame, lambda: refreshed, clock)
    records = {row["contract_id"]: row for row in result.measurements["postcompute_contract_results"]}
    assert records[GATED_CONTRACT_ID]["valid"] is True, records
    if defect != "omitted":
        assert records[SECONDARY_ID]["captured"] is True
        assert records[SECONDARY_ID]["valid"] is False
        expected = {
            "missing_iv": "fresh post-compute implied volatility is unavailable",
            "stale_quote": "fresh post-compute books are not observationally fresh within 2 s",
        }[defect]
        assert expected in records[SECONDARY_ID]["reasons"]
    else:
        assert records[SECONDARY_ID]["captured"] is False
        assert "post-compute capture membership does not match the full admitted membership" in result.reasons
    assert result.pipeline_ok is False, (result.abstention_class, result.reasons, records)
    assert result.success is False
    assert result.abstention_class == "missing_evidence"
    assert result.completed_contracts < 2


def test_two_contract_preflight_accepts_complete_fresh_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    primary = gated_real_frame()
    frame = _cycle(primary, _secondary(primary))
    clock = ReplayClock(primary.request.cutoff_ns)
    result = _preflight(tmp_path, monkeypatch, frame, lambda: frame, clock)
    records = result.measurements["postcompute_contract_results"]
    assert len(records) == 2
    assert all(row["valid"] for row in records), records
    assert result.completed_contracts == 2, result.reasons
    assert result.pipeline_ok is True, (result.abstention_class, result.reasons)


class RollbackClock(ControlledClock):
    def __init__(self, start_utc_ns: int) -> None:
        super().__init__(start_utc_ns)
        self.reads = 0
        self.rollback_after = 2

    def utc_now_ns(self) -> int:
        self.reads += 1
        value = super().utc_now_ns()
        if self.reads > self.rollback_after:
            return value - NS
        return value


def test_preflight_utc_rollback_is_not_masked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    frame = gated_real_frame()
    clock = RollbackClock(frame.request.cutoff_ns)
    result = _preflight(tmp_path, monkeypatch, frame, lambda: frame, clock)
    assert result.pipeline_ok is False
    assert result.success is False
    assert any("backwards" in reason for reason in result.reasons), result.reasons
    assert result.measurements["sample_utc_ns"] == frame.request.cutoff_ns


def test_preflight_late_publication_fails_even_without_candidate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    frame = gated_real_frame(bid="4.00", ask="4.50")
    clock = ControlledClock(frame.request.cutoff_ns)
    original = full_preflight_module.score_real_pipeline

    import optionsbeta.execution.postcompute as postcompute

    original_post = postcompute.score_real_postcompute

    def delayed(*args, **kwargs):
        result = original_post(*args, **kwargs)
        clock.advance(5_100_000_000)
        return result

    monkeypatch.setattr(postcompute, "score_real_postcompute", delayed)
    result = _preflight(tmp_path, monkeypatch, frame, lambda: frame, clock)
    assert original is not None
    assert result.decision_kind != DecisionKind.RESEARCH_PAPER_CANDIDATE.value
    assert result.pipeline_ok is False
    assert any("5000 ms" in reason for reason in result.reasons), result.reasons


def _effects(owner) -> list[str]:
    return owner.call_on_owner(
        lambda: [
            event["payload_json"]
            for event in owner._store.list_events()
            if event["kind"] in {"phase8_admit_effect", "phase8_publication_budget"}
        ]
    )


@pytest.mark.parametrize("iv_change", ["changed", "missing"])
def test_unchanged_bbo_with_iv_change_or_missing_iv_vetoes_submission(tmp_path: Path, iv_change: str) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock, name=f"iv-{iv_change}.sqlite")
    try:
        owner.enqueue_frame(frame)
        _start(owner, f"start-iv-{iv_change}")
        _install_compute(owner, clock, duration_ns=2_270_000_000)
        original_persist = owner._persist_admit

        def persist(*args, **kwargs):
            value = original_persist(*args, **kwargs)
            update = _update(clock, iv="0.90" if iv_change == "changed" else "0.05")
            if iv_change == "missing":
                update = BookUpdate(
                    contract=update.contract,
                    option_book=update.option_book,
                    underlying_book=update.underlying_book,
                    source_kind=update.source_kind,
                    observed_iv=None,
                    observed_iv_known=False,
                )
            owner.observe_books((update,))
            owner._drain_book_updates(limit=16)
            return value

        owner._persist_admit = persist  # type: ignore[method-assign]
        result = owner.enqueue_frame(gated_real_frame(request_id=f"iv-{iv_change}"))
        assert result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE, result.decision.reasons
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
        effects = _effects(owner)
        assert any("implied volatility" in payload for payload in effects), effects
    finally:
        owner.close()


def test_owner_utc_rollback_during_compute_abstains(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock, name="owner-rollback.sqlite")
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-rollback")
        original = owner._compute_off_owner

        def compute(frame_arg, now_ns, now_mono_ns):
            result = original(frame_arg, now_ns, now_mono_ns)
            clock._mono += 1_000_000_000
            clock._utc -= 500_000_000
            owner.observe_books((_update(clock),))
            return result

        owner._compute_off_owner = compute  # type: ignore[method-assign]
        result = owner.enqueue_frame(gated_real_frame(request_id="owner-rollback"))
        assert result.decision.kind is DecisionKind.ABSTAIN
        assert any("backwards" in reason for reason in result.decision.reasons), result.decision.reasons
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()


def test_owner_late_no_trade_publication_exceeds_budget(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock, name="late-no-trade.sqlite")
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-late-publication")
        _install_compute(owner, clock, duration_ns=1_000_000_000, refresh=_update(clock, bid="4.00", ask="4.50"))
        original_effect = owner._persist_admit_effect

        def effect(*args, **kwargs):
            value = original_effect(*args, **kwargs)
            clock.advance(5_100_000_000)
            return value

        owner._persist_admit_effect = effect  # type: ignore[method-assign]
        result = owner.enqueue_frame(gated_real_frame(request_id="late-no-trade", bid="4.00", ask="4.50"))
        # Review 7930682552: post-submit reporting latency does not relabel the
        # decision that was already recorded.
        assert result.decision.kind is DecisionKind.NO_TRADE, result.decision
        effects = _effects(owner)
        assert any("post_submit_reporting_latency" in payload and "5000 ms" in payload for payload in effects), effects
        assert any('"decision_kind":"NO_TRADE"' in payload for payload in effects), effects
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()
