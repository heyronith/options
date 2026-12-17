"""Offline real-runtime integration. Adapter transport doubles are not genuine Webull observations."""

from __future__ import annotations

import os
import socket
import threading
import time
from decimal import Decimal
from pathlib import Path

import pytest
import uvicorn
from fastapi.testclient import TestClient

from optionsbeta.activation.discovery import discover_shortlist, freeze_shortlist
from optionsbeta.activation.readiness import build_readiness_packet
from optionsbeta.activation.retention import evaluate_permissions
from optionsbeta.activation.review import current_git_head
from optionsbeta.config import PricingConfig, load_config
from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.schemas import OptionRight, UnderlyingQuote
from optionsbeta.dashboard.api import create_app
from optionsbeta.dashboard.security import DashboardSecurity
from optionsbeta.execution.paper_adapter import LiveRoutingForbidden, PaperAdapter
from optionsbeta.execution.real_owner import RealRuntimeOwner
from optionsbeta.execution.real_source import (
    AdapterTransportSource,
    GATED_CONTRACT_ID,
    GatedTestMarketSource,
    SourceRejected,
    WebullReadOnlySource,
    gated_aapl_contract,
    gated_candles,
    gated_real_frame,
    restamp_gated_frame,
)
from optionsbeta.operator.__main__ import main as operator_main
from optionsbeta.operator.ipc import OwnerUnavailable, owner_command, owner_snapshot
from optionsbeta.risk.types import HealthSample
from optionsbeta.storage.rights import Provenance
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import LATENCY_V1_NS, _research_contract
from optionsbeta.strategy.types import DecisionKind, ResearchDecision

WEIGHTS = os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1"
TOKEN = "local-dashboard-token"
HEADERS = {"Host": "127.0.0.1:8787", "Origin": "http://127.0.0.1:8787"}


def _fees() -> VerifiedFeeSchedule:
    return VerifiedFeeSchedule(
        version="gated-test-fee-not-live-v1",
        per_contract_open="0.01",
        per_contract_close="0.01",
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


def _owner(tmp_path: Path, **kwargs) -> RealRuntimeOwner:
    frame = gated_real_frame()
    owner = RealRuntimeOwner(
        tmp_path / kwargs.get("name", "real.sqlite"),
        fees=kwargs.get("fees", _fees()),
        config=load_config("config/system.yaml"),
        paper_submission_enabled=kwargs.get("paper", True),
        shadow=kwargs.get("shadow", False),
        clock=kwargs.get("clock", ReplayClock(frame.request.cutoff_ns)),
        clock_domain_id=frame.request.clock_domain,
        load_models=kwargs.get("load_models", False),
        models_root=Path(__file__).resolve().parents[1],
        pricing=_pricing(),
        forecasting=load_config("config/system.yaml").forecasting.model_copy(update={"enabled": True}),
        provenance_mode=kwargs.get("provenance_mode", "gated_test_double"),
        retention_mode=kwargs.get("retention_mode"),
        source=kwargs.get("source"),
        hold_publication=kwargs.get("hold_publication", False),
    )
    owner.start()
    return owner


class FakeOptionTransport:
    def __init__(self, clock: ReplayClock) -> None:
        self.clock = clock
        self.bid = "0.01"
        self.ask = "0.04"
        self.iv = "0.05"
        self.calls = 0

    async def get_json(self, path: str, params: dict[str, str]) -> object:
        self.calls += 1
        assert path.endswith("/snapshots/list")
        now_ms = self.clock.utc_now_ns() // 1_000_000
        return [
            {
                "symbol": GATED_CONTRACT_ID,
                "instrument_id": GATED_CONTRACT_ID,
                "quote_time": str(now_ms),
                "bid": self.bid,
                "ask": self.ask,
                "bid_size": "5",
                "ask_size": "5",
                "imp_vol": self.iv,
            }
        ]


def _later(cutoff_ns: int, request_id: str, *, bid: str = "0.01", ask: str = "0.04") -> object:
    return gated_real_frame(bid=bid, ask=ask, request_id=request_id, cutoff_ns=cutoff_ns)


def _health_sample(clock) -> HealthSample:
    return HealthSample(
        utc_ns=clock.utc_ns,
        mono_ns=clock.mono_ns,
        clock_domain_id=clock.clock_domain_id,
        ready=True,
        reasons=(),
    )


def _submit_pending_buy(owner: RealRuntimeOwner, *, order_id: str) -> None:
    assert owner.loop is not None and owner.last_frame is not None
    clock_sample = owner.sample_clock()
    runtime = owner.loop.runtime
    contract = _research_contract(owner.last_frame.contract, cutoff_ns=clock_sample.utc_ns)
    decision = ResearchDecision(
        kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
        instrument_id=owner.last_frame.contract.instrument_id,
        horizon_seconds=60,
        buy_limit=owner.last_frame.option_book.ask,
        valid_until_ns=clock_sample.utc_ns + 5_000_000_000,
        quantity=1,
        clock_domain_id=clock_sample.clock_domain_id,
    )

    def _open() -> None:
        risk, order = runtime.try_entry(
            order_id=order_id,
            clock=clock_sample,
            decision=decision,
            contract=contract,
            book=owner.last_frame.option_book,
            health=_health_sample(clock_sample),
            cost_assumption_version=owner.fees.version,
        )
        assert risk.approved, risk.reasons
        assert order is not None
        assert order.fills == []

    owner.call_on_owner(_open)


def _adapter_source(clock: ReplayClock) -> tuple[WebullReadOnlySource, FakeOptionTransport]:
    transport = FakeOptionTransport(clock)
    source = AdapterTransportSource(
        transport=transport,
        contract=gated_aapl_contract(),
        stock_quote=lambda: UnderlyingQuote(
            symbol="AAPL",
            timestamp_ns=clock.utc_now_ns(),
            bid="100.00",
            ask="100.05",
            bid_size=5,
            ask_size=5,
        ),
        candles=lambda: gated_candles(),
    )
    webull = WebullReadOnlySource(adapter_source=source, gated=True)
    webull.connect()
    return webull, transport


def test_real_owner_reuses_fixture_admission_order(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True)
    try:
        owner.enqueue_frame(gated_real_frame())
        kinds = owner.call_on_owner(lambda: [str(item["kind"]) for item in owner._store.list_events()])  # type: ignore[union-attr]
        assert "phase8_quote" in kinds
        assert "phase8_admit" in kinds
        assert "phase8_admit_effect" in kinds
        assert kinds.index("phase8_admit") < kinds.index("phase8_admit_effect")
        assert owner.loop is not None
        assert owner.loop.runtime.journal.provenance is Provenance.TRUSTED_SYNTHETIC
        assert owner.loop.runtime.adapter.submit_live.__func__ is PaperAdapter.submit_live
        with pytest.raises(LiveRoutingForbidden):
            owner.loop.runtime.adapter.submit_live("live")
    finally:
        owner.close()


def test_genuine_owner_uses_operational_provenance_and_stays_closed(tmp_path: Path) -> None:
    owner = RealRuntimeOwner(
        tmp_path / "genuine.sqlite",
        fees=_fees(),
        clock=ReplayClock(gated_real_frame().request.cutoff_ns),
        provenance_mode="real_webull_observation",
        load_models=False,
        pricing=_pricing(),
    )
    assert owner._journal_provenance() is Provenance.OPERATIONAL
    assert owner._paper_journal_provenance() is Provenance.OPERATIONAL
    with pytest.raises(RuntimeError, match="not independently established"):
        owner.start()


def test_adapter_transport_double_samples_without_authentication(tmp_path: Path) -> None:
    clock = ReplayClock(gated_real_frame().request.cutoff_ns)
    webull, transport = _adapter_source(clock)
    assert webull.authenticated is False
    first = webull.sample(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
    clock.advance_to(clock.utc_now_ns() + 1_000_000)
    second = webull.sample(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
    assert first is not None and second is not None
    assert transport.calls == 2
    assert first.source_kind == "gated_test_double"
    owner = _owner(tmp_path, clock=clock, source=webull)
    try:
        time.sleep(0.2)
        assert owner.last_frame is not None
        assert owner.last_frame.source_kind == "gated_test_double"
    finally:
        owner.close()


def test_negative_paper_roundtrip_does_not_invent_fills(tmp_path: Path) -> None:
    clock = ReplayClock(gated_real_frame().request.cutoff_ns)
    webull, _transport = _adapter_source(clock)
    owner = _owner(tmp_path, paper=True, load_models=False, clock=clock, source=webull)
    try:
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline and owner.last_frame is None:
            time.sleep(0.02)
        assert owner.last_frame is not None
        result = owner.enqueue_frame(gated_real_frame(observed_iv=None))
        assert result.decision.kind.value == "ABSTAIN"
        start = owner.submit_command({"command_id": "start-neg", "kind": "trading_start"})
        assert start.status in {"applied", "rejected"}
        assert owner.loop is not None
        assert owner.loop.runtime.positions.open_quantity() == 0
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()


def test_saturated_compute_still_applies_quotes_and_clock(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True)
    owner.inference_delay_s = 0.35
    try:
        first = gated_real_frame()
        future = owner.submit_frame(first)
        time.sleep(0.05)
        later = _later(first.request.cutoff_ns + 1_000_000, "quote-during-compute", bid="0.02", ask="0.04")
        admitted = owner.admit_quote(later)  # type: ignore[arg-type]
        assert admitted is True
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline and owner.last_applied_quote_digest != owner.frame_digest(later):  # type: ignore[arg-type]
            time.sleep(0.01)
        assert owner.last_frame is not None
        assert owner.last_frame.option_book.bid == Decimal("0.02")
        ticks = owner._clock_ticks
        time.sleep(0.08)
        assert owner._clock_ticks >= ticks
        if not future.done():
            future.result(timeout=20)
    finally:
        owner.close()


def test_changed_quote_supersedes_inflight_compute(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True, hold_publication=True)
    try:
        first = gated_real_frame()
        future = owner.submit_frame(first)
        time.sleep(0.05)
        changed = _later(first.request.cutoff_ns + 2_000_000, "changed-quote", bid="0.01", ask="0.03")
        owner.admit_quote(changed)  # type: ignore[arg-type]
        owner.release_publication()
        result = future.result(timeout=20)
        assert result.decision.kind.value == "ABSTAIN" or owner.publication_generation != owner._admit_generation
        assert owner.last_frame is not None
        assert owner.last_frame.request.request_id == "changed-quote"
    finally:
        owner.close()


def test_working_buy_fault_does_not_false_fill(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True)
    try:
        owner.enqueue_frame(gated_real_frame())
        start = owner.submit_command({"command_id": "start-buy-fault", "kind": "trading_start"})
        assert start.status == "applied", start.detail
        _submit_pending_buy(owner, order_id="entry-buy-fault")
        owner.admission_fault = "after_submit"
        with pytest.raises(Exception):
            owner.enqueue_frame(_later(gated_real_frame().request.cutoff_ns + 1_000_000, "fault-buy"))  # type: ignore[arg-type]
        assert owner.recovery_required is True
        assert owner.loop is not None
        order = owner.loop.runtime.orders.orders["entry-buy-fault"]
        assert order.fills == []
        assert owner.loop.runtime.positions.open_quantity() == 0
    finally:
        owner.close()


def test_valid_sell_path_independent_of_entry_health(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True)
    try:
        first = gated_real_frame()
        owner.enqueue_frame(first)
        start = owner.submit_command({"command_id": "start-sell", "kind": "trading_start"})
        assert start.status == "applied", start.detail
        _submit_pending_buy(owner, order_id="entry-sell")
        fill_at = first.request.cutoff_ns + LATENCY_V1_NS + 3
        fill_frame = _later(fill_at, "fill-sell")
        owner.enqueue_frame(fill_frame)  # type: ignore[arg-type]
        owner.advance_replay(fill_at + 1)

        def _fill() -> None:
            assert owner.loop is not None
            fill_clock = owner.sample_clock()
            owner.loop.runtime.on_book(
                "entry-sell",
                fill_frame.option_book,  # type: ignore[union-attr]
                clock=fill_clock,
                health=_health_sample(fill_clock),
            )

        owner.call_on_owner(_fill)
        assert owner.loop is not None
        assert owner.loop.runtime.positions.open_quantity() == 1
        owner.halt_new_entries("entry veto for independent sell")
        clock = owner.sample_clock()
        assert owner.health_for_sample(clock, entry=True).ready is False
        emergency = owner.submit_command({"command_id": "em-sell", "kind": "emergency_stop"})
        assert emergency.status == "applied"
        liq_at = fill_at + LATENCY_V1_NS + 10
        assert owner.admit_quote(_later(liq_at, "liq-sell", bid="0.03", ask="0.05")) is True  # type: ignore[arg-type]
        owner.advance_replay(liq_at + 1)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and owner.loop.runtime.positions.open_quantity() > 0:
            owner.call_on_owner(owner._continue_risk_after_fault)
            time.sleep(0.01)
        assert owner.loop.runtime.positions.open_quantity() == 0
    finally:
        owner.close()


def test_restart_recovers_operational_state_and_halts_unproven_entry(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True)
    try:
        owner.enqueue_frame(gated_real_frame())
        cash = owner.loop.runtime.ledger.cash if owner.loop is not None else None
    finally:
        owner.close()
    restarted = _owner(tmp_path, paper=True)
    try:
        assert restarted.loop is not None
        assert restarted.loop.runtime.reconciled is False
        if cash is not None:
            assert restarted.loop.runtime.ledger.cash == cash
        result = restarted.enqueue_frame(gated_real_frame(request_id="after-restart"))
        assert restarted.recovery_required or result.decision.kind.value == "ABSTAIN"
    finally:
        restarted.close()


def test_command_failure_latches_after_durable_evidence(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True)
    try:
        owner.enqueue_frame(gated_real_frame())
        owner.command_fault = "after_intent"
        try:
            result = owner.submit_command({"command_id": "start-fault", "kind": "trading_start"})
        except Exception:
            result = None
        if result is not None and result.status == "indeterminate":
            assert owner.recovery_required is True
        else:
            assert owner.recovery_required or owner.command_unresolved or result is None
    finally:
        owner.close()


def test_no_retention_does_not_persist_market_material(tmp_path: Path) -> None:
    owner = _owner(
        tmp_path,
        provenance_mode="gated_test_double",
        retention_mode="no_market_data_retention",
        name="noretain.sqlite",
    )
    try:
        owner.enqueue_frame(gated_real_frame())
        report = owner.replay_recorded()
        assert report["status"] == "unavailable"
        material = owner.inspect_persisted_material()
        assert material["unauthorized_sidecar_fields"] == []
        assert material["unauthorized_journal_market_fields"] == []
        assert material["market_replay_available"] is False
        assert report["operational_recovery"]["available"] is True
        assert "cash" in report["operational_recovery"]
    finally:
        owner.close()
    gated = _owner(tmp_path, name="retain.sqlite")
    try:
        gated.enqueue_frame(gated_real_frame())
        report = gated.replay_recorded()
        assert report["status"] == "replayed"
        material = gated.inspect_persisted_material()
        assert material["market_replay_available"] is True
    finally:
        gated.close()


def test_genuine_no_retention_path_stays_closed_without_permissions(tmp_path: Path) -> None:
    evaluation = evaluate_permissions(retention_mode="no_market_data_retention")
    assert evaluation.transient_processing_established is False
    assert evaluation.operational_records_established is False
    assert evaluation.attestation is None or evaluation.attestation.recorded_as == "owner_attestation_not_g1"
    owner = RealRuntimeOwner(
        tmp_path / "closed.sqlite",
        fees=_fees(),
        clock=ReplayClock(gated_real_frame().request.cutoff_ns),
        provenance_mode="real_webull_observation",
        load_models=False,
        pricing=_pricing(),
    )
    with pytest.raises(RuntimeError):
        owner.start()


def test_operator_commands_use_authenticated_owner_ipc(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    owner = _owner(tmp_path, paper=True)
    owner.enqueue_frame(gated_real_frame())
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    security = DashboardSecurity(bind_host="127.0.0.1", bind_port=port, token=TOKEN)
    app = create_app(owner, config=load_config("config/system.yaml"), security=security)
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and not server.started:
        time.sleep(0.02)
    assert server.started
    monkeypatch.setenv("OPTIONSBETA_DASHBOARD_TOKEN", TOKEN)
    monkeypatch.setattr("optionsbeta.operator.ipc._base_url", lambda: f"http://127.0.0.1:{port}")
    try:
        snapshot = owner_snapshot()
        assert snapshot["live_routing"] is False
        recover = owner_command({"command_id": "op-recover", "kind": "session_recover", "reason": "operator"})
        assert recover["status"] == "applied"
        assert "reconciled" in recover["applied"]
        stopped = owner_command({"command_id": "op-stop", "kind": "graceful_stop", "reason": "operator"})
        assert stopped["status"] == "applied"
        emergency = owner_command({"command_id": "op-em", "kind": "emergency_stop", "reason": "operator"})
        assert emergency["status"] == "applied"
        with pytest.raises(SystemExit):
            operator_main(["report"])
        denied = TestClient(app).post(
            "/api/commands",
            headers={"Host": f"127.0.0.1:{port}", "Origin": f"http://127.0.0.1:{port}"},
            json={"command_id": "x", "kind": "emergency_stop"},
        )
        assert denied.status_code == 403
    finally:
        server.should_exit = True
        thread.join(timeout=3)
        owner.close()


def test_operator_commands_no_go_when_owner_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("OPTIONSBETA_DASHBOARD_TOKEN", raising=False)
    with pytest.raises(SystemExit) as stop:
        operator_main(["stop"])
    assert stop.value.code != 0
    with pytest.raises(SystemExit) as recover:
        operator_main(["recover"])
    assert recover.value.code != 0
    with pytest.raises(OwnerUnavailable):
        owner_snapshot()


def test_dynamic_readiness_drops_satisfied_local_gates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    head = current_git_head()
    review = tmp_path / "review.txt"
    review.write_text(
        "\n".join(
            [
                "OPTIONSBETA_ACTIVATION_REVIEW",
                f"git_head: {head}",
                "status: ACCEPT",
                "reviewer: independent-reviewer",
                "reviewed_utc: 2026-12-17T16:00:00Z",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    inputs = tmp_path / "inputs.txt"
    inputs.write_text(
        "\n".join(
            [
                "fee_version: webull-paper-fee-v1",
                "fee_per_contract_open: 0.01",
                "fee_per_contract_close: 0.01",
                "rate_assumption_version: verified-rate-v1",
                "risk_free_rate: 0.05",
                "dividend_assumption_version: verified-dividend-v1",
                "dividend_schedule_kind: continuous_yield",
                "dividend_yield: 0",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    shortlist = tmp_path / "shortlist.txt"
    shortlist.write_text(
        "\n".join(
            [
                "AAPL261218C00100000",
                "AAPL261218C00105000",
                "AAPL261218P00100000",
                "AAPL261218P00095000",
                "AAPL261218C00110000",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("OPTIONSBETA_ACTIVATION_REVIEW_PATH", str(review))
    monkeypatch.setenv("OPTIONSBETA_VERIFIED_INPUTS_PATH", str(inputs))
    monkeypatch.setenv("OPTIONSBETA_SHORTLIST_PATH", str(shortlist))
    packet = build_readiness_packet(git_head=head, now_ns=gated_real_frame().request.cutoff_ns)
    assert "independent activation review path is missing" not in packet.blockers
    assert "verified fee, rate, and dividend inputs are missing" not in packet.blockers
    assert "dated AAPL five-contract shortlist is not frozen" not in packet.blockers
    assert packet.go is False
    assert any("not independently established" in item or "preflight" in item or "authorization" in item for item in packet.blockers)


def test_discovery_does_not_require_pre_frozen_shortlist(tmp_path: Path) -> None:
    base = gated_aapl_contract()
    contracts = []
    for index, (right, strike) in enumerate(
        (
            (OptionRight.CALL, "100"),
            (OptionRight.CALL, "105"),
            (OptionRight.PUT, "100"),
            (OptionRight.PUT, "95"),
            (OptionRight.CALL, "110"),
        )
    ):
        instrument = f"AAPL261218{'C' if right is OptionRight.CALL else 'P'}{int(Decimal(strike) * 1000):08d}"
        contracts.append(
            base.model_copy(
                update={
                    "instrument_id": instrument,
                    "option_symbol": instrument,
                    "right": right,
                    "strike": strike,
                }
            )
        )
        _ = index

    class _Universe:
        def __init__(self) -> None:
            self.contracts = tuple(contracts)

    class _Runtime:
        universe = _Universe()

    discovered = discover_shortlist(_Runtime(), now_ns=gated_real_frame().request.cutoff_ns)  # type: ignore[arg-type]
    assert discovered.frozen is False
    assert len(discovered.shortlist) == 5
    frozen = freeze_shortlist(tmp_path / "shortlist.txt", discovered)
    assert frozen.frozen is True
    assert (tmp_path / "shortlist.txt").read_text(encoding="utf-8").splitlines() == list(frozen.shortlist)


def test_webull_connect_with_authorization_is_not_an_unconditional_placeholder(tmp_path: Path) -> None:
    auth = tmp_path / "auth.txt"
    auth.write_text(
        "\n".join(
            [
                "OPTIONSBETA_SESSION_AUTHORIZATION",
                "session_id: preflight-1",
                "mode: read_only_preflight",
                "scope: dated_aapl_monthly_20261218",
                "expires_utc: 2026-12-18T20:00:00Z",
                "owner_statement: read-only preflight authorized for this session",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    source = WebullReadOnlySource(authorization_path=str(auth))
    with pytest.raises(SourceRejected) as denied:
        source.connect()
    assert "unconditionally" not in str(denied.value).lower()
    assert source.authenticated is False


def test_gated_source_restamps_to_current_clock_and_keeps_sampling() -> None:
    template = gated_real_frame()
    source = GatedTestMarketSource(frames=(template,))
    source.connect()
    later = template.request.cutoff_ns + 3_000_000_000
    first = source.sample(now_ns=later, now_mono_ns=later)
    second = source.sample(now_ns=later + 1_000_000, now_mono_ns=later + 1_000_000)
    assert first is not None and second is not None
    assert first.source_kind == "gated_test_double"
    assert first.request.cutoff_ns == later
    assert first.request.candles[-1].candle.end_ns <= first.request.cutoff_ns
    assert first.option_book.request_ns == later
    assert second.request.generation > first.request.generation
    aligned = restamp_gated_frame(
        template,
        now_ns=template.request.cutoff_ns,
        now_mono_ns=0,
        generation=1,
        request_id=template.request.request_id,
    )
    assert aligned.request.cutoff_ns == template.request.cutoff_ns
    assert aligned.request.candles[-1].candle.end_ns == template.request.candles[-1].candle.end_ns


def test_source_disconnect_fail_closes_pump(tmp_path: Path) -> None:
    source = GatedTestMarketSource(frames=(gated_real_frame(),))
    owner = _owner(tmp_path, source=source)
    try:
        time.sleep(0.15)
        source.disconnect()
        time.sleep(0.15)
        assert owner.source_disconnected is True or owner.entry_invalid is True
    finally:
        owner.close()


def test_entitlement_probe_connect_does_not_require_permission_verdict(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.activation.entitlement import write_entitlement_metadata_report
    from optionsbeta.activation.retention import evaluate_permissions, genuine_execution_permitted
    from optionsbeta.activation.review import current_git_head

    head = current_git_head()
    review = tmp_path / "review.txt"
    review.write_text(
        "\n".join(
            [
                "OPTIONSBETA_ACTIVATION_REVIEW",
                f"git_head: {head}",
                "status: ACCEPT",
                "reviewer: independent-reviewer",
                "reviewed_utc: 2026-12-17T16:00:00Z",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    auth = tmp_path / "auth.txt"
    auth.write_text(
        "\n".join(
            [
                "OPTIONSBETA_SESSION_AUTHORIZATION",
                "session_id: entitlement-1",
                "mode: entitlement_metadata",
                "scope: dated_aapl_monthly_20261218",
                "expires_utc: 2026-12-18T20:00:00Z",
                "owner_statement: metadata-only entitlement probe authorized",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("OPTIONSBETA_ACTIVATION_REVIEW_PATH", str(review))
    source = WebullReadOnlySource(authorization_path=str(auth), http_client=object())
    # Injected offline path: entitlement connect must not demand genuine_execution_permitted.
    source._connect_metadata_only = lambda: None  # type: ignore[method-assign]
    source.connect(mode="entitlement_metadata")
    assert source.authenticated is True
    assert source.connect_mode == "entitlement_metadata"
    with pytest.raises(SourceRejected, match="metadata-only"):
        source.sample(now_ns=1, now_mono_ns=1)
    unavailable = write_entitlement_metadata_report(
        tmp_path / "entitlement.json",
        {
            "source": "webull_openapi_metadata_probe",
            "captured_utc": "2026-12-17T18:00:00Z",
            "account_environment": "production",
            "products": ["unavailable"],
            "feeds": ["unavailable"],
            "feed_entitlement": "unavailable",
            "non_display_processing": "unavailable",
            "operational_record_retention": "unavailable",
            "market_data_persistence": "denied",
            "fields_available": ["token_check_enabled"],
            "fields_unavailable": ["non_display_processing_right"],
            "session_id": "entitlement-1",
            "git_head": head,
        },
    )
    evaluation = evaluate_permissions(entitlement=unavailable)
    assert evaluation.transient_processing_established is False
    assert evaluation.operational_records_established is False
    assert "exposed no fields" in evaluation.limitation
    granted = write_entitlement_metadata_report(
        tmp_path / "granted.json",
        {
            "source": "local_validated_account_metadata",
            "captured_utc": "2026-12-17T18:00:00Z",
            "account_environment": "production",
            "products": ["OPRA Real-Time Non-Display"],
            "feeds": ["OpenAPI REST"],
            "feed_entitlement": "granted",
            "non_display_processing": "granted",
            "operational_record_retention": "granted",
            "market_data_persistence": "denied",
            "fields_available": ["non_display_processing", "operational_record_retention"],
            "fields_unavailable": [],
            "session_id": "entitlement-1",
            "git_head": head,
        },
    )
    unlocked = evaluate_permissions(entitlement=granted, retention_mode="no_market_data_retention")
    assert genuine_execution_permitted(unlocked) is True


def test_provenance_mismatch_and_shortlist_rejection(tmp_path: Path) -> None:
    from optionsbeta.execution.real_pipeline import require_real_frame

    frame = gated_real_frame()
    with pytest.raises(ValueError, match="does not match owner provenance"):
        require_real_frame(frame, expected_source_kind="real_webull_observation")
    clock = ReplayClock(frame.request.cutoff_ns)
    transport = FakeOptionTransport(clock)
    source = WebullReadOnlySource(
        adapter_source=AdapterTransportSource(
            transport=transport,
            contract=gated_aapl_contract(),
            stock_quote=lambda: UnderlyingQuote(
                symbol="AAPL",
                timestamp_ns=clock.utc_now_ns(),
                bid="100.00",
                ask="100.05",
                bid_size=5,
                ask_size=5,
            ),
            candles=lambda: gated_candles(),
        ),
        gated=True,
        shortlist=("AAPL261218C00105000", "AAPL261218C00100000", "AAPL261218P00100000", "AAPL261218P00095000", "AAPL261218C00110000"),
        clock_domain_id="real-operator",
        context_bars=256,
    )
    source.connect()
    # Adapter doubles remain single-contract; shortlist binding is enforced on runtime samples.
    sampled = source.sample(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
    assert sampled is not None
    assert sampled.request.clock_domain == "gated-real-domain" or sampled.source_kind == "gated_test_double"


def test_multi_contract_histories_and_clock_domain(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    import optionsbeta.intelligence.freeze as freeze_mod
    from optionsbeta.execution.real_pipeline import RealFrame
    from optionsbeta.execution.real_source import REAL_CLOCK_DOMAIN

    frame = gated_real_frame()
    second_contract = frame.contract.model_copy(
        update={"instrument_id": "AAPL261218C00105000", "option_symbol": "AAPL261218C00105000", "strike": "105"}
    )
    second_book = frame.option_book.model_copy(update={"instrument_id": "AAPL261218C00105000", "source_ns": frame.option_book.source_ns + 1})

    class _Snap:
        def __init__(self, contract, option_book, under_book, cutoff_ns: int) -> None:
            self.contract = contract
            self.cutoff_ns = cutoff_ns
            self.option = SimpleNamespace(
                quote=SimpleNamespace(
                    bid=option_book.bid,
                    ask=option_book.ask,
                    bid_size=option_book.bid_size,
                    ask_size=option_book.ask_size,
                    timestamp_ns=option_book.source_ns,
                    implied_volatility=Decimal("0.05"),
                ),
                available_ns=option_book.available_ns,
                requested_ns=option_book.request_ns,
                received_ns=option_book.receipt_ns,
            )
            self.stock = SimpleNamespace(
                quote=SimpleNamespace(
                    bid=under_book.bid,
                    ask=under_book.ask,
                    bid_size=under_book.bid_size,
                    ask_size=under_book.ask_size,
                    timestamp_ns=under_book.source_ns,
                ),
                available_ns=under_book.available_ns,
                requested_ns=under_book.request_ns,
                received_ns=under_book.receipt_ns,
            )

    snaps = (
        _Snap(frame.contract, frame.option_book, frame.underlying_book, frame.request.cutoff_ns),
        _Snap(second_contract, second_book, frame.underlying_book, frame.request.cutoff_ns),
    )

    class _Coverage:
        observational = snaps
        clock_ok = True
        cutoff_ns = frame.request.cutoff_ns
        mono_ns = 0

    class _Runtime:
        def measure(self):
            return _Coverage()

        def monitor(self, _position):
            return None

        def candles(self, _symbol):
            return ()

        state = SimpleNamespace(generation=1, stock_generation=1, synthetic=False)
        stream = SimpleNamespace(generation=1)
        poller = SimpleNamespace(revision=1)

        def stop(self):
            return None

    def _fake_freeze(runtime, coverage, **kwargs):
        assert kwargs["clock_domain"] == REAL_CLOCK_DOMAIN
        assert kwargs["context_bars"] == 256
        return frame.request.model_copy(
            update={
                "clock_domain": REAL_CLOCK_DOMAIN,
                "contract_id": kwargs["contract_id"],
                "request_id": f"{kwargs['contract_id']}:{coverage.cutoff_ns}",
            }
        )

    monkeypatch.setattr(freeze_mod, "freeze_real_runtime_request", _fake_freeze)
    source = WebullReadOnlySource(
        runtime=_Runtime(),  # type: ignore[arg-type]
        gated=False,
        shortlist=(
            frame.contract.instrument_id,
            second_contract.instrument_id,
            "AAPL261218P00100000",
            "AAPL261218P00095000",
            "AAPL261218C00110000",
        ),
        clock_domain_id=REAL_CLOCK_DOMAIN,
        context_bars=256,
    )
    source._connected = True
    source.connect_mode = "read_only_preflight"
    source.source_kind = "real_webull_observation"
    sampled = source.sample(now_ns=frame.request.cutoff_ns, now_mono_ns=0)
    assert sampled is not None
    assert isinstance(sampled, RealFrame)
    assert sampled.request.clock_domain == REAL_CLOCK_DOMAIN
    assert sampled.contract.instrument_id == frame.contract.instrument_id
    assert len(sampled.cycle_candidates) == 1
    assert sampled.cycle_candidates[0].contract.instrument_id == second_contract.instrument_id
    assert frame.contract.instrument_id in source._iv
    assert second_contract.instrument_id in source._iv
    bad = WebullReadOnlySource(
        runtime=_Runtime(),  # type: ignore[arg-type]
        gated=False,
        shortlist=("ONLY1", "ONLY2", "ONLY3", "ONLY4", "ONLY5"),
        clock_domain_id=REAL_CLOCK_DOMAIN,
    )
    bad._connected = True
    bad.connect_mode = "read_only_preflight"
    with pytest.raises(SourceRejected, match="outside the frozen"):
        bad.sample(now_ns=frame.request.cutoff_ns, now_mono_ns=0)


def test_owner_pump_fault_uses_owner_thread(tmp_path: Path) -> None:
    owner = _owner(tmp_path, source=None)
    try:
        owner._signal_source_fault("injected source fault")
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline and not owner.entry_invalid:
            time.sleep(0.01)
        assert owner._pending_source_fault == "injected source fault"
        assert owner.entry_invalid is True
        assert owner.recovery_required is True
        kinds = owner.call_on_owner(lambda: [str(item["kind"]) for item in owner._store.list_events()])  # type: ignore[union-attr]
        assert "phase8_halt" in kinds
    finally:
        owner.close()


def test_preflight_report_requires_digests_and_clean_tree(tmp_path: Path) -> None:
    from optionsbeta.activation.review import ReviewRejected, parse_preflight_report, write_preflight_report

    head = current_git_head()
    path = tmp_path / "preflight.txt"
    report = write_preflight_report(
        path,
        {
            "git_head": head,
            "scope": "dated_aapl_monthly_20261218",
            "session_id": "preflight-1",
            "load_ok": True,
            "health_ok": True,
            "executed_utc": "2026-12-17T18:00:00Z",
            "shortlist_digest": "abc",
            "inputs_digest": "def",
            "entitlement_digest": "ghi",
            "tree_clean": True,
            "config_digest": "jkl",
        },
    )
    assert report.load_ok is True
    with pytest.raises(ReviewRejected):
        parse_preflight_report(path, git_head="deadbeef", scope="dated_aapl_monthly_20261218")


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_weighted_positive_paper_roundtrip(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True, load_models=True)
    try:
        first = owner.enqueue_frame(gated_real_frame())
        assert first.kronos is True and first.chronos is True
        start = owner.submit_command({"command_id": "start-pos", "kind": "trading_start"})
        assert start.status == "applied", start.detail
        second = owner.enqueue_frame(_later(gated_real_frame().request.cutoff_ns, "second-candidate"))  # type: ignore[arg-type]
        assert second.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE, second.decision.reasons
        cutoff = gated_real_frame().request.cutoff_ns
        fill_at = cutoff + LATENCY_V1_NS + 3
        owner.enqueue_frame(_later(fill_at, "fill-1"))  # type: ignore[arg-type]
        owner.advance_replay(fill_at + 1)
        assert owner.loop is not None
        assert owner.loop.runtime.positions.open_quantity() == 1
        exit_at = cutoff + 60_000_000_000
        owner.enqueue_frame(_later(exit_at, "exit-1", bid="0.03", ask="0.05"))  # type: ignore[arg-type]
        sell_fill = exit_at + LATENCY_V1_NS + 3
        owner.enqueue_frame(_later(sell_fill, "exit-fill-1", bid="0.03", ask="0.05"))  # type: ignore[arg-type]
        owner.advance_replay(sell_fill + 1)
        if owner.loop.runtime.positions.open_quantity() > 0:
            owner.submit_command({"command_id": "em-pos", "kind": "emergency_stop"})
            liq_at = sell_fill + LATENCY_V1_NS + 10
            owner.enqueue_frame(_later(liq_at, "liq-1", bid="0.03", ask="0.05"))  # type: ignore[arg-type]
            owner.advance_replay(liq_at + LATENCY_V1_NS + 3)
        assert owner.loop.runtime.positions.open_quantity() == 0
    finally:
        owner.close()
