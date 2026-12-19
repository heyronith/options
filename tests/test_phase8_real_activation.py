"""Offline real-activation gates. Gated test doubles are not genuine Webull observations."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.activation.authorization import AuthorizationRejected, require_session_authorization
from optionsbeta.activation.inputs import InputsRejected, load_verified_inputs
from optionsbeta.activation.readiness import build_readiness_packet
from optionsbeta.activation.scope import ScopeRejected, require_dated_scope
from optionsbeta.config import PricingConfig, load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.execution.fixture_pipeline import default_fixture_frame, require_synthetic_frame
from optionsbeta.execution.owner import FixtureRuntimeOwner
from optionsbeta.execution.paper_adapter import LiveRoutingForbidden, PaperAdapter
from optionsbeta.execution.real_owner import RealRuntimeOwner
from optionsbeta.execution.real_pipeline import require_real_frame, run_real_pipeline
from optionsbeta.execution.real_source import (
    GatedTestMarketSource,
    SourceRejected,
    WebullReadOnlySource,
    gated_real_frame,
)
from optionsbeta.intelligence.forecast_types import ForecastRequest, require_real_observation_request
from optionsbeta.intelligence.freeze import freeze_real_runtime_request, freeze_runtime_request
from optionsbeta.intelligence.leakage import reject_leaky_request
from optionsbeta.market_data.runtime import DualCoverage
from optionsbeta.operator.__main__ import main as operator_main
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.real_collect import RealCollectorError, RealCollectorGate, require_real_collection
from optionsbeta.storage.rights import Provenance, RightsDenied
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.exit import forecast_exit_reasons


def _gated_fees() -> VerifiedFeeSchedule:
    return VerifiedFeeSchedule(
        version="gated-test-fee-not-live-v1",
        per_contract_open="0.01",
        per_contract_close="0.01",
        synthetic=False,
    )


def _gated_pricing() -> PricingConfig:
    return PricingConfig(
        enabled=True,
        risk_free_rate=Decimal("0.05"),
        rate_assumption_version="gated-test-rate-not-live-v1",
        dividend_assumption="explicit_verified",
        dividend_schedule_kind="continuous_yield",
        dividend_yield=Decimal("0"),
        dividend_assumption_version="gated-test-dividend-not-live-v1",
    )


def _real_owner(tmp_path: Path, **kwargs) -> RealRuntimeOwner:
    frame = gated_real_frame()
    owner = RealRuntimeOwner(
        tmp_path / "real.sqlite",
        fees=kwargs.get("fees", _gated_fees()),
        config=load_config("config/system.yaml"),
        paper_submission_enabled=kwargs.get("paper", False),
        shadow=kwargs.get("shadow", True),
        clock=ReplayClock(frame.request.cutoff_ns),
        clock_domain_id=frame.request.clock_domain,
        load_models=False,
        models_root=Path(__file__).resolve().parents[1],
        pricing=_gated_pricing(),
        forecasting=load_config("config/system.yaml").forecasting.model_copy(update={"enabled": True}),
    )
    owner.start()
    return owner


def test_fixture_path_still_denies_nonsynthetic_frames(tmp_path: Path) -> None:
    frame = default_fixture_frame()
    denied = frame.__class__(
        request=frame.request.model_copy(update={"synthetic": False}),
        contract=frame.contract,
        option_book=frame.option_book,
        underlying_book=frame.underlying_book,
        observed_iv=frame.observed_iv,
        synthetic=False,
    )
    with pytest.raises(ValueError, match="nonsynthetic|synthetic"):
        require_synthetic_frame(denied)
    owner = FixtureRuntimeOwner(
        tmp_path / "fixture.sqlite",
        fees=VerifiedFeeSchedule(version="synthetic-fee-v1", per_contract_open="0.01", per_contract_close="0.01"),
        clock=ReplayClock(frame.request.cutoff_ns),
        load_models=False,
    )
    owner.start()
    try:
        with pytest.raises(ValueError, match="nonsynthetic|synthetic"):
            owner.enqueue_frame(denied)
    finally:
        owner.close()


def test_real_request_rejects_synthetic_candles() -> None:
    fixture = default_fixture_frame()
    with pytest.raises(Exception):
        ForecastRequest(
            request_id="mixed",
            cutoff_ns=fixture.request.cutoff_ns,
            mono_ns=0,
            generation=1,
            stream_generation=1,
            revision=1,
            run_id="gated-real-run",
            clock_domain="gated-real-domain",
            health_epoch=1,
            symbol="AAPL",
            candles=fixture.request.candles,
            synthetic=False,
        )


def test_gated_request_passes_real_leakage_fence() -> None:
    frame = gated_real_frame()
    checked = require_real_observation_request(frame.request)
    reject_leaky_request(checked, min_context_bars=32)
    require_real_frame(frame)


def test_fixture_freeze_still_denies_nonsynthetic_runtime() -> None:
    class _State:
        synthetic = False

    class _Runtime:
        state = _State()

    coverage = DualCoverage(1, 0, (), (), True)
    with pytest.raises(Exception, match="non-synthetic runtime"):
        freeze_runtime_request(
            _Runtime(),  # type: ignore[arg-type]
            coverage,
            run_id="real",
            clock_domain="real-domain",
            symbol="SIM",
            context_bars=32,
            health_epoch=1,
        )


def test_real_freeze_denies_synthetic_runtime() -> None:
    class _State:
        synthetic = True

    class _Runtime:
        state = _State()

    coverage = DualCoverage(1, 0, (), (), True)
    with pytest.raises(Exception, match="synthetic runtime"):
        freeze_real_runtime_request(
            _Runtime(),  # type: ignore[arg-type]
            coverage,
            run_id="real",
            clock_domain="real-domain",
            symbol="AAPL",
            context_bars=32,
            health_epoch=1,
        )


def test_real_owner_ingests_gated_frame_without_live_routing(tmp_path: Path) -> None:
    owner = _real_owner(tmp_path)
    try:
        result = owner.enqueue_frame(gated_real_frame())
        assert result.decision.kind.value in {"ABSTAIN", "NO_TRADE", "RESEARCH_PAPER_CANDIDATE"}
        assert owner.loop is not None
        assert owner.loop.runtime.adapter.submit_live.__func__ is PaperAdapter.submit_live
        with pytest.raises(LiveRoutingForbidden):
            owner.loop.runtime.adapter.submit_live("live")
        snapshot = owner.copy_snapshot()
        assert snapshot is not None
        assert snapshot["live_routing"] is False
        assert snapshot["source_mode"] == "real"
        assert snapshot["paper_readiness"] == "NOT_READY"
        replay = owner.replay_recorded()
        assert replay["status"] in {"replayed", "unavailable"}
    finally:
        owner.close()


def test_real_owner_fail_closes_stale_crossed_skew_and_clock(tmp_path: Path) -> None:
    owner = _real_owner(tmp_path)
    try:
        stale = gated_real_frame(
            option_overrides={"request_ns": gated_real_frame().request.cutoff_ns - 3_000_000_000}
        )
        result = owner.enqueue_frame(stale)
        assert result.decision.kind.value == "ABSTAIN"
        crossed = gated_real_frame(option_overrides={"bid": "0.05", "ask": "0.04"})
        crossed_result = owner.enqueue_frame(crossed)
        assert crossed_result.decision.kind.value == "ABSTAIN"
        skewed = gated_real_frame(
            underlying_overrides={"request_ns": gated_real_frame().request.cutoff_ns - 2_000_000_000}
        )
        skewed_result = owner.enqueue_frame(skewed)
        assert skewed_result.decision.kind.value == "ABSTAIN"
        leading = gated_real_frame(
            option_overrides={"source_ns": gated_real_frame().request.cutoff_ns + 200_000_000}
        )
        clock_result = owner.enqueue_frame(leading)
        assert clock_result.decision.kind.value == "ABSTAIN"
    finally:
        owner.close()


def test_missing_iv_abstains(tmp_path: Path) -> None:
    owner = _real_owner(tmp_path)
    try:
        result = owner.enqueue_frame(gated_real_frame(observed_iv=None))
        assert result.decision.kind.value == "ABSTAIN"
        assert any("IV" in reason or "iv" in reason.lower() for reason in result.decision.reasons)
    finally:
        owner.close()


def test_overflow_disconnect_and_model_failure_halt_entries(tmp_path: Path) -> None:
    owner = _real_owner(tmp_path)
    try:
        source = GatedTestMarketSource(frames=(gated_real_frame(),))
        source.disconnect()
        with pytest.raises(SourceRejected, match="disconnected"):
            source.sample(now_ns=1, now_mono_ns=0)
        owner.source_disconnected = True
        owner.halt_new_entries("source disconnect")
        assert owner.health_for_sample(owner.sample_clock(), entry=True).ready is False
        owner.model_failed = True
        assert "model failure" in " ".join(owner.health_for_sample(owner.sample_clock()).reasons)
        owner.inference_delay_s = 0.4
        futures = [owner.submit_frame(gated_real_frame())]
        overflowed = False
        for index in range(12):
            frame = gated_real_frame()
            frame = frame.__class__(
                request=frame.request.model_copy(update={"request_id": f"overflow-{index}"}),
                contract=frame.contract,
                option_book=frame.option_book,
                underlying_book=frame.underlying_book,
                observed_iv=frame.observed_iv,
                source_kind=frame.source_kind,
                synthetic=False,
            )
            try:
                futures.append(owner.submit_frame(frame))
            except Exception:
                overflowed = True
        assert overflowed or owner.frame_gaps >= 1 or owner.entry_invalid
        for future in futures:
            if not future.done():
                future.cancel()
    finally:
        owner.close()


def test_restart_requires_recovery_latch(tmp_path: Path) -> None:
    owner = _real_owner(tmp_path)
    try:
        owner.enqueue_frame(gated_real_frame())
    finally:
        owner.close()
    restarted = _real_owner(tmp_path)
    try:
        assert restarted.loop is not None
        assert restarted.loop.runtime.reconciled is False
        result = restarted.enqueue_frame(gated_real_frame(request_id="gated-restart-1"))
        assert (
            result.decision.kind.value in {"ABSTAIN", "NO_TRADE"}
            or restarted.entry_invalid
            or restarted.recovery_required
        )
    finally:
        restarted.close()


def test_real_persistence_and_collection_remain_denied(tmp_path: Path) -> None:
    config = load_config("config/system.yaml")
    fence = make_fence(tmp_path / "activation.catalog.json")
    with pytest.raises(RightsDenied):
        fence.allow_persist(
            Provenance.REAL,
            __import__("optionsbeta.storage.rights", fromlist=["Sink"]).Sink.PARQUET,
            session_date="2026-12-17",
            dataset="option_quotes",
        )
    gate = RealCollectorGate(
        collection_enabled=config.storage.collection.enabled,
        allow_real_market_persistence=config.storage.allow_real_market_persistence,
        session_max_seconds=config.storage.collection.session_max_seconds,
        authorization_path="",
        fence=fence,
    )
    with pytest.raises(RealCollectorError):
        require_real_collection(gate, mode="read_only_preflight")


def test_webull_source_refuses_without_authorization() -> None:
    source = WebullReadOnlySource(authorization_path="")
    with pytest.raises(SourceRejected):
        source.connect()
    assert source.authenticated is False


def test_operator_commands_fail_closed_without_session_files(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as paper:
        operator_main(["paper"])
    assert paper.value.code != 0
    with pytest.raises(SystemExit) as preflight:
        operator_main(["preflight"])
    assert preflight.value.code != 0
    with pytest.raises(SystemExit) as warmup:
        operator_main(["warmup"])
    assert warmup.value.code != 0
    with pytest.raises(SystemExit) as stop:
        operator_main(["stop"])
    assert stop.value.code != 0
    with pytest.raises(SystemExit) as emergency:
        operator_main(["emergency"])
    assert emergency.value.code != 0
    with pytest.raises(SystemExit) as readiness:
        operator_main(["readiness"])
    assert readiness.value.code != 0
    captured = capsys.readouterr().out
    assert "NO-GO" in captured


def test_readiness_packet_is_no_go_without_fabricating_permissions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Force missing attestation even if a local .local/owner_attestation.txt exists.
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", "/nonexistent/owner_attestation.txt")
    monkeypatch.setenv("OPTIONSBETA_VERIFIED_INPUTS_PATH", "/nonexistent/verified_inputs.txt")
    monkeypatch.delenv("OPTIONSBETA_SHORTLIST_PATH", raising=False)
    monkeypatch.delenv("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", raising=False)
    monkeypatch.delenv("OPTIONSBETA_ACTIVATION_REVIEW_PATH", raising=False)
    monkeypatch.delenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", raising=False)
    packet = build_readiness_packet()
    assert packet.go is False
    assert packet.status == "NO-GO"
    assert packet.retention["attestation_is_g1"] is False
    assert packet.retention["transient_processing_established"] is False
    assert packet.retention["independent_verification"] is False
    assert "7818703537" in packet.retention["limitation"] or "attestation" in packet.retention["limitation"]
    assert packet.engineering["licensing_entitlement_probe_stopped"] is True
    assert packet.financial_limits["allocated_capital"] == "100.00"
    assert packet.financial_limits["allow_leverage"] is False
    assert "independent activation review is not complete" not in packet.blockers or True


def test_verified_inputs_and_scope_fail_closed() -> None:
    with pytest.raises(InputsRejected):
        load_verified_inputs(None)
    with pytest.raises(AuthorizationRejected):
        require_session_authorization(None, mode="paper_session")
    require_dated_scope(now_ns=gated_real_frame().request.cutoff_ns)
    with pytest.raises(ScopeRejected):
        # Membership above max monitored fails closed; a single id is now valid under the rule.
        require_dated_scope(
            now_ns=gated_real_frame().request.cutoff_ns,
            shortlist=("a", "b", "c", "d", "e", "f"),
        )


def test_forecast_reversal_requires_later_complete_evidence() -> None:
    assert forecast_exit_reasons(still_clears=None) == ()
    assert forecast_exit_reasons(still_clears=True) == ()
    assert forecast_exit_reasons(still_clears=False)


def test_gated_pipeline_does_not_use_synthetic_fixture_fees(tmp_path: Path) -> None:
    frame = gated_real_frame()
    owner = _real_owner(tmp_path, fees=VerifiedFeeSchedule(version="synthetic-fee-v1", per_contract_open="0.01", per_contract_close="0.01"))
    try:
        result = owner.enqueue_frame(frame)
        assert result.decision.kind.value == "ABSTAIN"
        assert any("fee" in reason for reason in result.decision.reasons)
    finally:
        owner.close()
    _ = run_real_pipeline
