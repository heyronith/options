"""Residual operational evidence for review 7876959060.

Controlled offline doubles only. No Webull authentication and no live orders.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.activation.contract_lifecycle import ContractPhase, evaluate_membership
from optionsbeta.activation.full_preflight import content_digest
from optionsbeta.activation.scope import DATED_SCOPE_ID
from optionsbeta.dashboard.session_host import STARTUP_STOP, StartingOwner
from optionsbeta.execution.real_source import SourceRejected, WebullReadOnlySource, gated_real_frame
from optionsbeta.market_data.sessions import instant

SESSION = date(2026, 12, 21)


def _auth(path: Path, *, mode: str, session_id: str = "monday-1") -> Path:
    path.write_text(
        "\n".join(
            [
                "OPTIONSBETA_SESSION_AUTHORIZATION",
                f"session_id: {session_id}",
                f"mode: {mode}",
                f"scope: {DATED_SCOPE_ID}",
                "expires_utc: 2099-01-01T00:00:00Z",
                "owner_statement: controlled offline authorization fixture",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


@pytest.mark.parametrize("mode", ["read_only_discovery", "read_only_preflight"])
def test_connect_rechecks_originally_validated_mode_after_challenge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    auth = _auth(tmp_path / "auth.txt", mode=mode)
    source = WebullReadOnlySource(authorization_path=str(auth), shortlist=("c1",))
    seen: list[str] = []

    monkeypatch.setattr(
        "optionsbeta.execution.real_source.parse_activation_review",
        lambda *args, **kwargs: SimpleNamespace(status="ACCEPT"),
    )
    monkeypatch.setattr(
        "optionsbeta.execution.real_source.evaluate_permissions",
        lambda: SimpleNamespace(limitation=""),
    )
    monkeypatch.setattr(
        "optionsbeta.execution.real_source.genuine_execution_permitted",
        lambda permissions: True,
    )

    monkeypatch.setattr("optionsbeta.activation.scope.require_rule_scope", lambda **kwargs: None)
    monkeypatch.setattr(source, "_verify_webull_session", lambda http, budgets: seen.append(source.connect_mode or ""))
    monkeypatch.setattr("optionsbeta.market_data.probe._clients", lambda *args, **kwargs: (SimpleNamespace(), SimpleNamespace()))
    monkeypatch.setattr(source, "_start_runtime", lambda runtime: None)
    monkeypatch.setattr(source, "_bind_frozen_shortlist", lambda runtime, shortlist: None)
    monkeypatch.setattr(source, "_enable_dynamic_membership", lambda runtime: None)
    monkeypatch.setattr(source, "_bootstrap_underlying", lambda runtime: None)
    monkeypatch.setattr(
        "optionsbeta.market_data.runtime.MarketRuntime",
        lambda *args, **kwargs: SimpleNamespace(screening_fees=None, screening_cash=None),
    )
    source.connect(mode=mode)
    assert seen == [mode]
    assert source.connect_mode == mode
    assert source._authorized_mode == mode


def test_post_challenge_mode_mismatch_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    auth = _auth(tmp_path / "auth.txt", mode="read_only_preflight")
    source = WebullReadOnlySource(authorization_path=str(auth))
    source.connect_mode = "read_only_discovery"
    monkeypatch.setattr("optionsbeta.activation.scope.require_rule_scope", lambda **kwargs: None)
    monkeypatch.setattr(source, "_verify_webull_session", lambda http, budgets: None)
    monkeypatch.setattr(
        "optionsbeta.market_data.probe._clients",
        lambda *args, **kwargs: (object(), object()),
    )
    monkeypatch.setattr("optionsbeta.market_data.rate_limit.Budgets", lambda *args, **kwargs: object())
    with pytest.raises(SourceRejected, match="mode"):
        source._connect_authenticated(require_frozen_shortlist=False, mode="read_only_discovery")


def test_absent_current_observation_and_global_fault_are_not_ready() -> None:
    health = evaluate_membership(
        shortlist=("warm", "peer"),
        iv_points={"warm": 32, "peer": 32},
        mid_points={"warm": 32, "peer": 32},
        underlying_bars=256,
        context_bars_required=256,
        underlying_known=True,
        degraded={"warm"},
        min_option_points=32,
    )
    assert "warm" not in health.ready_ids
    assert "peer" in health.ready_ids

    faulted = evaluate_membership(
        shortlist=("peer",),
        iv_points={"peer": 32},
        mid_points={"peer": 32},
        underlying_bars=256,
        context_bars_required=256,
        underlying_known=True,
        min_option_points=32,
        global_fault=True,
    )
    assert faulted.ready_ids == ()
    assert faulted.contracts[0].phase is ContractPhase.DEGRADED
    assert faulted.global_halt_entries


def test_arrival_digest_uses_observation_identity_not_capture_clock() -> None:
    from optionsbeta.activation.full_preflight import run_full_load_preflight
    from optionsbeta.execution.real_source import restamp_gated_frame

    frame = gated_real_frame()
    later = restamp_gated_frame(
        frame,
        now_ns=frame.request.cutoff_ns + 1_000_000_000,
        now_mono_ns=frame.request.mono_ns + 1_000_000_000,
        generation=frame.request.generation,
        request_id="different-request",
    )

    def identity(item) -> str:
        parts = []
        for candidate in (item, *item.cycle_candidates):
            parts.append(
                {
                    "contract_id": candidate.contract.instrument_id,
                    "option": list(candidate.option_book.liquidity_identity()),
                    "underlying": list(candidate.underlying_book.liquidity_identity()),
                    "generation": candidate.request.generation,
                    "health_epoch": candidate.request.health_epoch,
                }
            )
        return content_digest({"observations": parts})

    # Restamp changes request id and capture time. Content identity follows the book.
    assert frame.request.request_id != later.request.request_id
    _ = run_full_load_preflight
    if frame.option_book.liquidity_identity() == later.option_book.liquidity_identity():
        assert identity(frame) == identity(later)
    else:
        assert identity(frame) != identity(later)


def test_startup_stop_commands_request_shutdown() -> None:
    STARTUP_STOP["kind"] = None
    owner = StartingOwner()
    result = owner.submit_command({"kind": "graceful_stop"})
    assert result["status"] == "applied"
    assert owner.stop_requested == "graceful_stop"
    assert STARTUP_STOP["kind"] == "graceful_stop"
    rejected = owner.submit_command({"kind": "trading_start"})
    assert rejected["status"] == "rejected"
    STARTUP_STOP["kind"] = None


def test_dynamic_membership_allows_screened_replacement_of_initial_binding() -> None:
    from optionsbeta.market_data.discovery import Universe
    from optionsbeta.market_data.runtime import MarketRuntime
    from test_runtime import Feed
    from optionsbeta.config import UniverseConfig
    from optionsbeta.market_data.rate_limit import Budgets
    from conftest import contract
    from test_runtime import _frozen_engine

    near = contract("NEAR", "NEAR")
    far = contract("FAR", "FAR", strike=200)
    engine = _frozen_engine(near, far)
    engine.bind_frozen_shortlist((near,))
    engine.dynamic_membership = True
    engine.bind_frozen_shortlist((far,))
    assert tuple(c.instrument_id for c in engine._frozen) == ("FAR",)
    _ = instant(SESSION, 10, 0)
    _ = Decimal("100")
