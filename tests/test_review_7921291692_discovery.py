"""Targeted discovery checks for review comment 7921291692.

Sources, quotes, and credentials here are controlled offline fixtures.
They are not Webull observations, and these tests do not authenticate.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from optionsbeta.activation.review import current_git_head
import optionsbeta.config  # noqa: F401  Load configuration before runtime to avoid a circular import.
from optionsbeta.market_data.runtime import MarketRuntime
from optionsbeta.market_data.discovery import Universe
from optionsbeta.market_data.polling import DEFAULT_POLICY
from optionsbeta.operator import __main__ as operator_module
from test_review_7876059189_evidence import _contract

SESSION_ID = "monday-discovery-7921291692"
MONDAY = datetime(2026, 12, 21, 15, 0, tzinfo=timezone.utc)
REPO = Path(__file__).resolve().parents[1]


def _write(path: Path, lines: list[str]) -> Path:
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _prepare(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GIT_DIR", str(REPO / ".git"))
    monkeypatch.setenv("GIT_WORK_TREE", str(REPO))
    (tmp_path / "config").symlink_to(REPO / "config", target_is_directory=True)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: int(MONDAY.timestamp() * 1_000_000_000))
    monkeypatch.setenv("WEBULL_APP_KEY", "controlled-fixture-key")
    monkeypatch.setenv("WEBULL_APP_SECRET", "controlled-fixture-secret")
    auth = _write(
        tmp_path / "session_discovery_20261221.txt",
        [
            "OPTIONSBETA_SESSION_AUTHORIZATION",
            f"session_id: {SESSION_ID}",
            "mode: read_only_discovery",
            "scope: aapl_rule_v1_0_14_dte",
            "expires_utc: 2026-12-21T20:50:00Z",
            "owner_statement: controlled offline authorization fixture",
        ],
    )
    review = _write(
        tmp_path / "activation_review_20261221.txt",
        [
            "OPTIONSBETA_ACTIVATION_REVIEW",
            f"git_head: {current_git_head()}",
            "status: ACCEPT",
            "reviewer: controlled-fixture",
            "reviewed_utc: 2026-12-21T00:00:00Z",
        ],
    )
    attestation = _write(
        tmp_path / "owner_attestation_20261221.txt",
        [
            "OPTIONSBETA_OWNER_ATTESTATION",
            "owner_statement: synthetic test attestation; no Webull access",
            "policy_amendment: 7818703537",
            "mode: no_market_data_retention",
            "scope: aapl_rule_v1_0_14_dte",
            "authorization_basis: owner_confirmed_webull_licensing_processing_retention",
            "expires_utc: 2026-12-21T20:50:00Z",
        ],
    )
    inputs = _write(
        tmp_path / "verified_inputs_20261221.txt",
        [
            "# Controlled fixture copy of Monday input assumptions.",
            "fee_version: owner-approved-conservative-simulated-cost-20261221-v1",
            "fee_per_contract_open: 0.55",
            "fee_per_contract_close: 0.55",
            "rate_assumption_version: treasury-1m-cmt-20261218-continuous-v1",
            "risk_free_rate: 0.042642",
            "dividend_assumption_version: aapl-zero-cash-dividend-horizon-through-20270104-v1",
            "dividend_schedule_kind: continuous_yield",
            "dividend_yield: 0",
        ],
    )
    monkeypatch.setenv("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", str(auth))
    monkeypatch.setenv("OPTIONSBETA_ACTIVATION_REVIEW_PATH", str(review))
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(attestation))
    monkeypatch.setenv("OPTIONSBETA_VERIFIED_INPUTS_PATH", str(inputs))
    monkeypatch.setenv("OPTIONSBETA_SHORTLIST_PATH", str(tmp_path / "shortlist_20261221.txt"))


def _observation(*, bid: str, ask: str, option: bool) -> object:
    now = int(MONDAY.timestamp() * 1_000_000_000)
    quote = SimpleNamespace(
        bid=Decimal(bid),
        ask=Decimal(ask),
        bid_size=10,
        ask_size=10,
        implied_volatility=Decimal("0.25") if option else None,
        volume=None,
        open_interest=None,
    )
    return SimpleNamespace(quote=quote, available_ns=now - 100_000_000, received_ns=now - 100_000_000)


class Runtime:
    def __init__(self, contracts, *, option_mode: str) -> None:
        self.contracts = tuple(contracts)
        self.universe = Universe(contracts=self.contracts, rejected=0, duplicates=0, pages=1, synthetic=False)
        self.config = SimpleNamespace(tickers=("AAPL",))
        self.poller = SimpleNamespace(policy=DEFAULT_POLICY, _busy=False, contracts={})
        self.clock = SimpleNamespace(monotonic_ns=time.monotonic_ns, utc_now_ns=lambda: int(MONDAY.timestamp() * 1_000_000_000))
        self.position = None
        self._identities = {"AAPL": "AAPL"}
        self.option_mode = option_mode
        self.option_reads = 0
        self.probe_coverage = {"candidates": len(self.contracts), "probed": len(self.contracts), "expiries": 1}
        self._probe_ids = {contract.instrument_id for contract in self.contracts}
        self.discovery_failure = None
        self.screening_abstention = None
        self.screening_fees = None
        self.screening_cash = None
        runtime = self

        class State:
            synthetic = False

            def latest(self, key, now_ns, max_age, *, now_mono_ns=None):
                if key == "AAPL":
                    return _observation(bid="100.00", ask="100.02", option=False)
                runtime.option_reads += 1
                if runtime.option_mode == "none":
                    return None
                if runtime.option_mode == "later" and runtime.option_reads <= len(runtime.contracts):
                    return None
                if runtime.option_mode == "ineligible":
                    return _observation(bid="0.05", ask="0.40", option=True)
                return _observation(bid="0.20", ask="0.22", option=True)

        self.state = State()


class Source:
    instances: list["Source"] = []
    option_mode = "later"
    contracts: tuple = ()

    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs
        self.connected = False
        self.disconnected = False
        self._runtime_error = None
        self._runtime = Runtime(Source.contracts, option_mode=Source.option_mode)
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._thread.start()
        Source.instances.append(self)

    def connect(self, *, mode: str) -> None:
        self.connected = True
        self.mode = mode
        self._runtime.screening_fees = self.kwargs.get("screening_fees")
        self._runtime.screening_cash = self.kwargs.get("screening_cash")

    def require_authorized_session(self) -> None:
        return None

    def disconnect(self) -> None:
        self.disconnected = True
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=2)


def _install(monkeypatch: pytest.MonkeyPatch, *, option_mode: str) -> None:
    Source.instances.clear()
    Source.option_mode = option_mode
    Source.contracts = (_contract("contract-a", "100"), _contract("contract-b", "101"))
    monkeypatch.setattr(operator_module, "WebullReadOnlySource", Source)


def _run() -> int:
    try:
        operator_module.cmd_discover(argparse.Namespace(authorize_read_only=True))
    except SystemExit as exc:
        return int(exc.code or 0)
    return 0


def _lines(text: str) -> list[dict]:
    return [json.loads(line) for line in text.splitlines() if line.strip().startswith("{")]


def test_discovery_continues_after_unscreened_result_until_screened_quote(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _install(monkeypatch, option_mode="later")

    assert _run() == 0
    output = _lines(capsys.readouterr().out)
    final = output[-1]
    assert final["status"] == "discovered"
    assert final["shortlist_screened"] is True
    assert final["discovery"]["attempts"] >= 2
    assert final["discovery"]["option_quote_count"] >= 1
    assert final["discovery"]["last_outcome"] == "screened"
    assert final["screening_budget"] == "50.00"
    assert final["screening_fee_version"] == "owner-approved-conservative-simulated-cost-20261221-v1"
    assert (tmp_path / "shortlist_20261221.txt").is_file()
    assert (tmp_path / "shortlist_20261221.txt.screened").is_file()
    source = Source.instances[0]
    assert source.kwargs["screening_cash"] == Decimal("50.00")
    assert source.kwargs["screening_fees"].version == "owner-approved-conservative-simulated-cost-20261221-v1"
    assert source.kwargs["screening_fees"].per_contract_open == Decimal("0.55")
    assert source._runtime.screening_cash == Decimal("50.00")
    assert source.mode == "read_only_discovery"
    assert source.disconnected is True
    assert "controlled-fixture-secret" not in json.dumps(output)
    assert "controlled-fixture-key" not in json.dumps(output)


def test_permanent_ineligible_quotes_end_at_bounded_deadline_without_freeze(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _install(monkeypatch, option_mode="ineligible")
    monkeypatch.setattr(operator_module, "DISCOVERY_WINDOW_S", 1.5)

    assert _run() == 2
    final = _lines(capsys.readouterr().out)[-1]
    assert final["status"] == "NO-GO"
    assert "discovery deadline expired" in final["reason"]
    assert final["shortlist_frozen"] is False
    assert final["discovery"]["attempts"] >= 2
    assert final["discovery"]["last_outcome"] == "no_eligible_contracts"
    assert "relative_spread_above_threshold" in final["discovery"]["rejection_categories"]
    assert not (tmp_path / "shortlist_20261221.txt").exists()
    assert not (tmp_path / "shortlist_20261221.txt.screened").exists()
    assert Source.instances[0].disconnected is True


def test_missing_option_quotes_continue_until_deadline_and_report_missing_observations(
    tmp_path, monkeypatch, capsys
) -> None:
    _prepare(tmp_path, monkeypatch)
    _install(monkeypatch, option_mode="none")
    monkeypatch.setattr(operator_module, "DISCOVERY_WINDOW_S", 1.2)

    assert _run() == 2
    final = _lines(capsys.readouterr().out)[-1]
    assert final["discovery"]["attempts"] >= 2
    assert final["discovery"]["last_outcome"] == "missing_option_observations"
    assert final["discovery"]["option_quote_count"] == 0
    assert not (tmp_path / "shortlist_20261221.txt").exists()


def test_missing_credentials_refuse_before_source_construction(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _install(monkeypatch, option_mode="later")
    monkeypatch.delenv("WEBULL_APP_KEY")
    monkeypatch.delenv("WEBULL_APP_SECRET")

    assert _run() == 2
    final = _lines(capsys.readouterr().out)[-1]
    assert final["reason"].startswith("credential failure")
    assert final["connected"] is False
    assert Source.instances == []


def test_local_env_credentials_are_loaded_without_being_printed(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _install(monkeypatch, option_mode="later")
    monkeypatch.delenv("WEBULL_APP_KEY")
    monkeypatch.delenv("WEBULL_APP_SECRET")
    env_file = tmp_path / ".env"
    env_file.write_text(
        "WEBULL_APP_KEY=controlled-local-key\nWEBULL_APP_SECRET=controlled-local-secret\n",
        encoding="utf-8",
    )
    env_file.chmod(0o600)

    assert _run() == 0
    text = capsys.readouterr().out
    final = _lines(text)[-1]
    assert final["credential_source"] == "local_env_file"
    assert "controlled-local-key" not in text
    assert "controlled-local-secret" not in text


def test_missing_inputs_and_unknown_budget_refuse_before_connection(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _install(monkeypatch, option_mode="later")
    monkeypatch.setenv("OPTIONSBETA_VERIFIED_INPUTS_PATH", str(tmp_path / "missing-inputs.txt"))
    assert _run() == 2
    assert Source.instances == []
    assert "verified inputs unavailable before discovery connection" in capsys.readouterr().out

    monkeypatch.setenv("OPTIONSBETA_VERIFIED_INPUTS_PATH", str(tmp_path / "verified_inputs_20261221.txt"))
    monkeypatch.setattr(operator_module, "_screening_cash_from_ledger", lambda: None)
    assert _run() == 2
    assert Source.instances == []
    assert "screening budget is unknown or unavailable" in capsys.readouterr().out


def test_insufficient_remaining_session_time_refuses_before_connection(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _install(monkeypatch, option_mode="later")
    late = datetime(2026, 12, 21, 20, 25, tzinfo=timezone.utc)
    monkeypatch.setattr(operator_module, "_now_ns", lambda: int(late.timestamp() * 1_000_000_000))

    assert _run() == 2
    assert Source.instances == []
    assert "insufficient regular-session time" in capsys.readouterr().out


def test_source_fault_stops_discovery_and_disconnects(tmp_path, monkeypatch, capsys) -> None:
    _prepare(tmp_path, monkeypatch)
    _install(monkeypatch, option_mode="none")

    original_connect = Source.connect

    def connect(self, *, mode: str) -> None:
        original_connect(self, mode=mode)
        self._runtime_error = "controlled transport fault"

    monkeypatch.setattr(Source, "connect", connect)
    assert _run() == 2
    final = _lines(capsys.readouterr().out)[-1]
    assert "source fault during discovery: controlled transport fault" in final["reason"]
    assert Source.instances[0].disconnected is True
    assert not (tmp_path / "shortlist_20261221.txt").exists()


def test_probe_window_advances_to_unqueried_names_after_a_completed_batch() -> None:
    from optionsbeta.activation.search import DiscoverySearch

    contracts = tuple(_contract(f"probe-{index}", str(90 + index)) for index in range(40))
    clock_now = {"ns": int(MONDAY.timestamp() * 1_000_000_000)}
    runtime = SimpleNamespace(
        universe=Universe(contracts=contracts, rejected=0, duplicates=0, pages=1, synthetic=False),
        poller=SimpleNamespace(policy=DEFAULT_POLICY),
        clock=SimpleNamespace(utc_now_ns=lambda: clock_now["ns"], monotonic_ns=lambda: clock_now["ns"]),
        position=None,
        pending_ids=(),
        screening_cash=None,
        screening_fees=None,
        search=DiscoverySearch(),
        probe_coverage={},
        state=SimpleNamespace(latest=lambda *args, **kwargs: None),
    )
    runtime._underlying_book = lambda now, mono: MarketRuntime._underlying_book(runtime, now, mono)
    first = MarketRuntime._bounded_probe_contracts(runtime, ())
    runtime.search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in first),
        received_symbols=tuple(item.option_symbol for item in first),
        usable_symbols=tuple(item.option_symbol for item in first),
        now_ns=clock_now["ns"],
    )
    second = MarketRuntime._bounded_probe_contracts(runtime, ())
    assert tuple(item.instrument_id for item in second) != tuple(item.instrument_id for item in first)
    assert set(item.instrument_id for item in first).isdisjoint(item.instrument_id for item in second)
