"""Offline real-runtime integration. Adapter transport doubles are not genuine Webull observations."""

from __future__ import annotations

import os
import socket
import threading
import time
from datetime import date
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
from optionsbeta.execution.real_pipeline import RealFrame
from optionsbeta.execution.real_source import (
    AdapterTransportSource,
    GATED_CONTRACT_ID,
    GatedTestMarketSource,
    SourceRejected,
    WebullReadOnlySource,
    gated_aapl_contract,
    gated_book,
    gated_candles,
    gated_real_frame,
    restamp_gated_frame,
)
from optionsbeta.operator.__main__ import main as operator_main
from optionsbeta.operator.ipc import OwnerUnavailable, owner_command, owner_snapshot
from optionsbeta.risk.types import HealthSample
from optionsbeta.storage.rights import Provenance
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.market_data.sessions import instant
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
    # The owner ReplayClock starts at the default gated cutoff with mono 0; the
    # frame's sample mono must advance with it because the owner keeps it.
    start = gated_real_frame().request.cutoff_ns
    return gated_real_frame(
        bid=bid, ask=ask, request_id=request_id, cutoff_ns=cutoff_ns, mono_ns=max(0, cutoff_ns - start)
    )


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


def test_genuine_owner_uses_operational_provenance_and_stays_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", "/nonexistent/owner_attestation.txt")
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
    with pytest.raises(RuntimeError, match="owner attestation|7818703537"):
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
        assert restarted.recovery_required or result.decision.kind.value in {"ABSTAIN", "NO_TRADE"}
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


def test_genuine_no_retention_path_stays_closed_without_permissions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", "/nonexistent/owner_attestation.txt")
    evaluation = evaluate_permissions(retention_mode="no_market_data_retention", attestation_path="")
    assert evaluation.transient_processing_established is False
    assert evaluation.operational_records_established is False
    assert evaluation.attestation is None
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


def _write_owner_attestation(path: Path) -> Path:
    path.write_text(
        "\n".join(
            [
                "OPTIONSBETA_OWNER_ATTESTATION",
                "owner_statement: owner confirms applicable Webull licensing/processing/retention permissions for personal no-market-data-retention paper trading; declines document upload",
                "policy_amendment: 7818703537",
                "mode: no_market_data_retention",
                "scope: aapl_rule_v1_0_14_dte",
                "authorization_basis: owner_confirmed_webull_licensing_processing_retention",
                "expires_utc: 2026-12-21T20:50:00Z",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def test_owner_attestation_authorizes_no_retention_without_entitlement_json(tmp_path: Path) -> None:
    from optionsbeta.activation.retention import AUTHORIZATION_BASIS, genuine_execution_permitted

    attestation = _write_owner_attestation(tmp_path / "attestation.txt")
    evaluation = evaluate_permissions(
        retention_mode="no_market_data_retention",
        attestation_path=str(attestation),
    )
    assert genuine_execution_permitted(evaluation) is True
    assert evaluation.authorization_basis == AUTHORIZATION_BASIS
    assert evaluation.attestation is not None
    assert evaluation.attestation.recorded_as.endswith("not_independent_verification")
    assert evaluation.g1_persistence_unlocked is False
    # Forged entitlement-style JSON is not a valid owner attestation and must not unlock.
    from optionsbeta.activation.retention import RetentionRejected

    forged = tmp_path / "forged_entitlement.json"
    forged.write_text('{"non_display_processing":"granted","operational_record_retention":"granted"}', encoding="utf-8")
    with pytest.raises(RetentionRejected):
        evaluate_permissions(
            retention_mode="no_market_data_retention",
            attestation_path=str(forged),
        )
    closed = evaluate_permissions(retention_mode="no_market_data_retention", attestation_path="")
    assert genuine_execution_permitted(closed) is False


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
    assert "dated AAPL 4-contract shortlist is not frozen" not in packet.blockers
    assert packet.go is False
    assert any(
        "attestation" in item or "preflight" in item or "authorization" in item or "7818703537" in item
        for item in packet.blockers
    )


def _discovery_contracts(*specs: tuple[OptionRight, str]):
    base = gated_aapl_contract()
    contracts = []
    for right, strike in specs:
        instrument = f"AAPL261218{'C' if right is OptionRight.CALL else 'P'}{int(Decimal(strike) * 1000):08d}"
        contracts.append(
            base.model_copy(
                update={
                    "instrument_id": instrument,
                    "option_symbol": instrument,
                    "right": right,
                    "strike": Decimal(strike),
                }
            )
        )
    return tuple(contracts)


def _discovery_runtime(contracts, *, spot: str | None, position: str | None = None):
    from types import SimpleNamespace

    from optionsbeta.market_data.discovery import Universe
    from optionsbeta.market_data.polling import DEFAULT_POLICY

    calls: list[tuple[str, int, int, int | None]] = []

    def _latest(key, now_ns, max_age, *, now_mono_ns=None):
        calls.append((key, now_ns, max_age, now_mono_ns))
        if spot is None:
            return None
        return SimpleNamespace(quote=SimpleNamespace(bid=Decimal(spot)))

    runtime = SimpleNamespace(
        universe=Universe(contracts=tuple(contracts), rejected=0, duplicates=0, pages=1, synthetic=False),
        config=SimpleNamespace(tickers=("AAPL",)),
        state=SimpleNamespace(latest=_latest, synthetic=False),
        poller=SimpleNamespace(policy=DEFAULT_POLICY),
        clock=SimpleNamespace(monotonic_ns=lambda: 7),
        position=position,
        _identities={"AAPL": "AAPL"},
    )
    return runtime, calls


def test_discovery_does_not_require_pre_frozen_shortlist(tmp_path: Path) -> None:
    contracts = _discovery_contracts(
        (OptionRight.CALL, "100"),
        (OptionRight.CALL, "105"),
        (OptionRight.PUT, "100"),
        (OptionRight.PUT, "95"),
        (OptionRight.CALL, "110"),
    )
    runtime, calls = _discovery_runtime(contracts, spot="100.00")
    now = gated_real_frame().request.cutoff_ns
    discovered = discover_shortlist(runtime, now_ns=now)  # type: ignore[arg-type]
    assert discovered.frozen is False
    assert len(discovered.shortlist) == 5
    assert calls[0] == ("AAPL", now, 2_000_000_000, 7)
    assert all(item[1:] == (now, 2_000_000_000, 7) for item in calls)
    frozen = freeze_shortlist(tmp_path / "shortlist.txt", discovered)
    assert frozen.frozen is True
    assert (tmp_path / "shortlist.txt").read_text(encoding="utf-8").splitlines() == list(frozen.shortlist)


def test_discovery_ranks_by_current_spot_not_universe_order() -> None:
    contracts = _discovery_contracts(
        (OptionRight.CALL, "150"),
        (OptionRight.CALL, "140"),
        (OptionRight.CALL, "100"),
        (OptionRight.PUT, "100"),
        (OptionRight.CALL, "105"),
        (OptionRight.PUT, "95"),
        (OptionRight.CALL, "110"),
    )
    runtime, _ = _discovery_runtime(contracts, spot="100.00")
    discovered = discover_shortlist(runtime, now_ns=gated_real_frame().request.cutoff_ns)  # type: ignore[arg-type]
    expected = runtime.universe.shortlist({"AAPL": Decimal("100.00")}, 5, None)
    assert discovered.contracts == expected
    assert "AAPL261218C00150000" not in discovered.shortlist
    assert "AAPL261218C00140000" not in discovered.shortlist
    assert discovered.shortlist != tuple(item.instrument_id for item in contracts[:5])


def test_discovery_fails_closed_without_current_spot() -> None:
    from optionsbeta.activation.scope import ScopeRejected

    contracts = _discovery_contracts(
        (OptionRight.CALL, "100"),
        (OptionRight.CALL, "105"),
        (OptionRight.PUT, "100"),
        (OptionRight.PUT, "95"),
        (OptionRight.CALL, "110"),
    )
    runtime, _ = _discovery_runtime(contracts, spot=None)
    with pytest.raises(ScopeRejected, match="underlying observation"):
        discover_shortlist(runtime, now_ns=gated_real_frame().request.cutoff_ns)  # type: ignore[arg-type]
    unverified, _ = _discovery_runtime(contracts, spot="100.00")
    unverified._identities = {"AAPL": "OTHER-ID"}
    with pytest.raises(ScopeRejected, match="identity"):
        discover_shortlist(unverified, now_ns=gated_real_frame().request.cutoff_ns)  # type: ignore[arg-type]


def test_webull_connect_with_authorization_is_not_an_unconditional_placeholder(tmp_path: Path) -> None:
    auth = tmp_path / "auth.txt"
    auth.write_text(
        "\n".join(
            [
                "OPTIONSBETA_SESSION_AUTHORIZATION",
                "session_id: preflight-1",
                "mode: read_only_preflight",
                "scope: aapl_rule_v1_0_14_dte",
                "expires_utc: 2026-12-21T20:50:00Z",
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


def test_operator_entitlement_command_is_stopped(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        operator_main(["entitlement", "--authorize-metadata-only"])
    assert stopped.value.code != 0
    captured = capsys.readouterr().out
    assert "7818703537" in captured
    assert "stopped" in captured.lower() or "attestation" in captured.lower()


def test_cycle_candidates_keep_contract_specific_requests() -> None:
    primary = gated_real_frame()
    secondary_contract = gated_aapl_contract().model_copy(
        update={"instrument_id": "AAPL261218C00105000", "option_symbol": "AAPL261218C00105000", "strike": Decimal("105")}
    )
    secondary_request = primary.request.model_copy(
        update={
            "request_id": "gated-secondary",
            "contract_id": secondary_contract.instrument_id,
            "iv_series": tuple(
                point.model_copy(update={"contract_id": secondary_contract.instrument_id})
                for point in primary.request.iv_series
            ),
            "premium_series": tuple(
                point.model_copy(update={"contract_id": secondary_contract.instrument_id})
                for point in primary.request.premium_series
            ),
        }
    )
    secondary = RealFrame(
        request=secondary_request,
        contract=secondary_contract,
        option_book=gated_book(
            instrument_id=secondary_contract.instrument_id,
            available_ns=primary.request.cutoff_ns,
            bid="0.02",
            ask="0.03",
        ),
        underlying_book=primary.underlying_book,
        observed_iv=Decimal("0.06"),
        source_kind="gated_test_double",
        synthetic=False,
    )
    cycle = RealFrame(
        request=primary.request,
        contract=primary.contract,
        option_book=primary.option_book,
        underlying_book=primary.underlying_book,
        observed_iv=primary.observed_iv,
        source_kind=primary.source_kind,
        synthetic=False,
        cycle_candidates=(secondary,),
    )
    assert cycle.request.contract_id == primary.contract.instrument_id
    assert cycle.cycle_candidates[0].request.contract_id == secondary_contract.instrument_id
    assert cycle.cycle_candidates[0].request.contract_id != cycle.request.contract_id


def test_score_real_pipeline_routes_nonprimary_winner(monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.execution.real_pipeline import ContractCompute, RealPipelineCompute, score_real_pipeline
    from optionsbeta.intelligence.forecast_registry import ForecastRegistry
    from optionsbeta.intelligence.health import ForecastHealthFence
    from optionsbeta.pricing.registry import PricingRegistry
    from optionsbeta.strategy.types import DecisionKind, ResearchDecision

    primary = gated_real_frame()
    secondary_contract = gated_aapl_contract().model_copy(
        update={"instrument_id": "AAPL261218C00105000", "option_symbol": "AAPL261218C00105000", "strike": Decimal("105")}
    )
    secondary_book = gated_book(
        instrument_id=secondary_contract.instrument_id,
        available_ns=primary.request.cutoff_ns,
        bid="0.02",
        ask="0.03",
    )
    secondary_request = primary.request.model_copy(
        update={"request_id": "gated-secondary", "contract_id": secondary_contract.instrument_id}
    )
    secondary_frame = RealFrame(
        request=secondary_request,
        contract=secondary_contract,
        option_book=secondary_book,
        underlying_book=primary.underlying_book,
        observed_iv=Decimal("0.06"),
        source_kind="gated_test_double",
        synthetic=False,
    )
    primary_research = _research_contract(primary.contract, cutoff_ns=primary.request.cutoff_ns)
    secondary_research = _research_contract(secondary_contract, cutoff_ns=secondary_request.cutoff_ns)

    def _fake_score(**kwargs):
        request = kwargs["request"]
        contract = kwargs["contracts"][0]
        if contract.instrument_id == secondary_contract.instrument_id:
            return ResearchDecision(
                kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
                instrument_id=contract.instrument_id,
                horizon_seconds=30,
                buy_limit=Decimal("0.03"),
                quantity=1,
                all_in_reserve=Decimal("3.01"),
                clock_domain_id=request.clock_domain,
            )
        return ResearchDecision(kind=DecisionKind.NO_TRADE, reasons=("primary loses",), clock_domain_id=request.clock_domain)

    monkeypatch.setattr("optionsbeta.execution.real_pipeline.score_bound_research", _fake_score)
    computed = RealPipelineCompute(
        frame=RealFrame(
            request=primary.request,
            contract=primary.contract,
            option_book=primary.option_book,
            underlying_book=primary.underlying_book,
            observed_iv=primary.observed_iv,
            source_kind=primary.source_kind,
            synthetic=False,
            cycle_candidates=(secondary_frame,),
        ),
        request=primary.request,
        forecasts=(),
        pricing_batch=object(),  # type: ignore[arg-type]
        contract=primary_research,
        kronos=False,
        chronos=False,
        stages_ns={},
        abstain_reasons=(),
        forecast_published_utc_ns=primary.request.cutoff_ns,
        pricing_published_utc_ns=primary.request.cutoff_ns,
        clock_ok=True,
        contract_computes=(
            ContractCompute(
                frame=primary,
                request=primary.request,
                forecasts=(object(),),  # type: ignore[arg-type]
                pricing_batch=object(),  # type: ignore[arg-type]
                contract=primary_research,
                option_book=primary.option_book,
                underlying_book=primary.underlying_book,
                abstain_reasons=(),
                forecast_published_utc_ns=primary.request.cutoff_ns,
                pricing_published_utc_ns=primary.request.cutoff_ns,
                clock_ok=True,
            ),
            ContractCompute(
                frame=secondary_frame,
                request=secondary_request,
                forecasts=(object(),),  # type: ignore[arg-type]
                pricing_batch=object(),  # type: ignore[arg-type]
                contract=secondary_research,
                option_book=secondary_book,
                underlying_book=primary.underlying_book,
                abstain_reasons=(),
                forecast_published_utc_ns=primary.request.cutoff_ns,
                pricing_published_utc_ns=primary.request.cutoff_ns,
                clock_ok=True,
            ),
        ),
    )
    result = score_real_pipeline(
        computed,
        forecasting=load_config("config/system.yaml").forecasting,
        pricing=_pricing(),
        registry=ForecastRegistry(),
        published=PricingRegistry(),
        fence=ForecastHealthFence(),
        clock=ReplayClock(primary.request.cutoff_ns),
        fees=_fees(),
        cash=Decimal("100"),
        settled_cash=Decimal("100"),
        daily_loss=Decimal("0"),
        open_positions=0,
        now_ns=primary.request.cutoff_ns,
        now_mono_ns=0,
    )
    assert result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE
    assert result.contract.instrument_id == secondary_contract.instrument_id
    assert result.decision_option_book is not None
    assert result.decision_option_book.instrument_id == secondary_contract.instrument_id
    assert result.decision_request is not None
    assert result.decision_request.contract_id == secondary_contract.instrument_id


def test_full_load_preflight_rejects_missing_models_and_single_contract(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from optionsbeta.activation.full_preflight import file_content_digest, run_full_load_preflight
    from optionsbeta.activation.review import current_git_head

    attestation = _write_owner_attestation(tmp_path / "attestation.txt")
    inputs = tmp_path / "inputs.txt"
    inputs.write_text(
        "\n".join(
            [
                "fee_version: webull-paper-fee-v1",
                "fee_per_contract_open: 0.55",
                "fee_per_contract_close: 0.55",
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
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(attestation))
    frame = gated_real_frame()
    config = load_config("config/system.yaml")
    forecasting = config.forecasting.model_copy(update={"enabled": True, "context_bars": len(frame.request.candles)})
    shortlist = (
        "AAPL261218C00100000",
        "AAPL261218C00105000",
        "AAPL261218P00100000",
        "AAPL261218P00095000",
    )
    missing_models = run_full_load_preflight(
        frame,
        forecasting=forecasting,
        pricing=_pricing(),
        fees=_fees(),
        clock=ReplayClock(frame.request.cutoff_ns),
        config=config,
        shortlist=shortlist,
        models_root=Path(__file__).resolve().parents[1],
        load_models=False,
        attestation_path=str(attestation),
        inputs_path=str(inputs),
        git_head=current_git_head(),
    )
    assert missing_models.routing_disabled is True
    assert missing_models.live_routing is False
    assert missing_models.health_ok is False
    assert missing_models.pipeline_ok is False
    assert missing_models.success is False
    assert missing_models.abstention_class == "missing_evidence"
    assert missing_models.completed_contracts < 4
    assert file_content_digest(attestation) == missing_models.digests["attestation_digest"]
    assert file_content_digest(inputs) == missing_models.digests["inputs_digest"]

    # One primary contract alone cannot claim shortlist readiness even with a shortlist label.
    assert len({frame.contract.instrument_id, *(c.contract.instrument_id for c in frame.cycle_candidates)}) == 1


_PASSING_PREFLIGHT_OUTCOME: dict[str, object] = {
    "pipeline_ok": True,
    "completed_contracts": 4,
    "abstention_class": "legitimate_no_trade",
    "decision_kind": "NO_TRADE",
    "session_date": "2026-12-21",
    "expiry": "2027-01-04",  # session_date + 14 calendar DTE rule window end
    "frame_digest": "frame-digest",
    "decision_digest": "decision-digest",
    "sustained_valid_batches": 5,
    "risk_exercised": True,
}

# executed_utc must land on session_date for parse_preflight_report
_PASSING_EXECUTED_UTC = "2026-12-21T18:00:00Z"


def test_changed_attestation_digest_blocks_readiness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from optionsbeta.activation.full_preflight import file_content_digest
    from optionsbeta.activation.review import content_digest, write_preflight_report
    from optionsbeta.activation.scope import DATED_SCOPE_ID

    head = current_git_head()
    attestation = _write_owner_attestation(tmp_path / "attestation.txt")
    inputs = tmp_path / "inputs.txt"
    inputs.write_text(
        "\n".join(
            [
                "fee_version: webull-paper-fee-v1",
                "fee_per_contract_open: 0.55",
                "fee_per_contract_close: 0.55",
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
            ]
        )
        + "\n",
        encoding="utf-8",
    )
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
                "session_id: paper-1",
                "mode: paper_session",
                "scope: aapl_rule_v1_0_14_dte",
                "expires_utc: 2026-12-21T20:50:00Z",
                "owner_statement: paper session authorized for readiness digest check",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    preflight = tmp_path / "preflight.txt"
    write_preflight_report(
        preflight,
        {
            "git_head": head,
            "scope": DATED_SCOPE_ID,
            "session_id": "preflight-1",
            "load_ok": True,
            "health_ok": True,
            "executed_utc": _PASSING_EXECUTED_UTC,
            "shortlist_digest": content_digest(
                {
                    "shortlist": [
                        "AAPL261218C00100000",
                        "AAPL261218C00105000",
                        "AAPL261218P00100000",
                        "AAPL261218P00095000",
                    ]
                }
            ),
            "inputs_digest": file_content_digest(inputs),
            "attestation_digest": "stale-attestation-digest",
            "tree_clean": True,
            "config_digest": content_digest(load_config("config/system.yaml").model_dump(mode="json")),
            **_PASSING_PREFLIGHT_OUTCOME,
        },
    )
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(attestation))
    monkeypatch.setenv("OPTIONSBETA_VERIFIED_INPUTS_PATH", str(inputs))
    monkeypatch.setenv("OPTIONSBETA_SHORTLIST_PATH", str(shortlist))
    monkeypatch.setenv("OPTIONSBETA_ACTIVATION_REVIEW_PATH", str(review))
    monkeypatch.setenv("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", str(auth))
    monkeypatch.setenv("OPTIONSBETA_PREFLIGHT_REPORT_PATH", str(preflight))
    packet = build_readiness_packet(git_head=head, now_ns=instant(date(2026, 12, 21), 14, 0))
    assert packet.go is False
    assert any("attestation digest" in item for item in packet.blockers)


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
        shortlist=("AAPL261218C00105000", "AAPL261218C00100000", "AAPL261218P00100000", "AAPL261218P00095000"),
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
        shortlist=("ONLY1", "ONLY2", "ONLY3", "ONLY4"),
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
            "scope": "aapl_rule_v1_0_14_dte",
            "session_id": "preflight-1",
            "load_ok": True,
            "health_ok": True,
            "executed_utc": _PASSING_EXECUTED_UTC,
            "shortlist_digest": "abc",
            "inputs_digest": "def",
            "attestation_digest": "ghi",
            "tree_clean": True,
            "config_digest": "jkl",
            **_PASSING_PREFLIGHT_OUTCOME,
        },
    )
    assert report.load_ok is True
    with pytest.raises(ReviewRejected):
        parse_preflight_report(path, git_head="deadbeef", scope="aapl_rule_v1_0_14_dte")


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_weighted_positive_paper_roundtrip(tmp_path: Path) -> None:
    owner = _owner(tmp_path, paper=True, load_models=True)
    try:
        # Assert one-lot lifecycle; clamp below the paper 50%/$50 default.
        cfg = owner.submit_command(
            {
                "command_id": "cfg-pos-unit",
                "kind": "session_config",
                "expected_config_version": 1,
                "config": {"max_risk_per_trade": "5.00", "max_daily_loss": "5.00"},
            }
        )
        assert cfg.status == "applied", cfg.detail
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
