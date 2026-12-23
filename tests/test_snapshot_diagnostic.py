"""Targeted offline checks for the sanitized snapshot diagnostic.

Fixtures are synthetic. They are not Webull observations and do not authenticate.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from optionsbeta.broker.webull_read_only import OPTIONS_SNAPSHOT_PATH, WebullReadOnlyAdapter
from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.schemas import EquityTerms, OptionContract
from optionsbeta.market_data.rate_limit import WINDOW, Budgets
from optionsbeta.market_data.sdk import WebullHTTP
from optionsbeta.activation.scope import ScopeRejected
from optionsbeta.market_data.snapshot_diagnostic import (
    DIAGNOSTIC_MODE,
    DeadlineGuard,
    DiagnosticStopped,
    DiagnosticTransport,
    DiagnosticWindow,
    RecordingClient,
    SnapshotSink,
    assert_sanitized,
    bounded_probe_contracts,
    effective_window,
    fallback_contract,
    inspect_snapshot_body,
    observe_snapshot_call,
    probe_batch_including,
    run_cli,
    scoped_universe_config,
    select_spot_contract,
    validate_diagnostic_contracts,
    wait_http_idle,
)
from optionsbeta.market_data.sessions import instant as session_instant
from optionsbeta.market_data.sessions import instant
from optionsbeta.market_data.webull_contracts import rule_revision_for_expiry
from test_broker import FakeReadOnlyTransport, documented_shape

SESSION = datetime(2026, 12, 23, tzinfo=timezone.utc).date()
EXPIRY = datetime(2026, 12, 24, tzinfo=timezone.utc).date()


class Time(ReplayClock):
    def advance(self, ns: int = 1) -> None:
        self.advance_to(self.utc_now_ns() + ns)

    async def sleep(self, seconds: float) -> None:
        self.advance(round(seconds * 1_000_000_000))


def _contract(instrument_id: str, strike: str, expiry=EXPIRY) -> OptionContract:
    expiry_ns = instant(expiry, 23, 59)
    close = instant(expiry, 16, 0)
    terms = EquityTerms(
        clearing_method="PHYSICAL",
        source_revision=rule_revision_for_expiry(expiry),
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
        option_symbol=f"AAPL{expiry:%y%m%d}C{int(Decimal(strike) * 1000):08d}",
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


def test_inspect_documented_array_records_types_without_values() -> None:
    body = [documented_shape()]
    report = inspect_snapshot_body(body, ["SIM-20261214-P-100"], {"SIM-20261214-P-100": "SIM-INSTRUMENT-0002"})
    assert report["top_level_type"] == "list"
    assert report["top_level_count"] == 1
    assert report["field_present"]["instrument_id"] == 1
    assert report["field_types"]["instrument_id"]["str"] == 1
    assert report["field_types"]["quote_time"]["int"] == 1
    assert report["chain_identity_match_count"] == 1
    assert report["validation_reason"] is None
    encoded = json.dumps(report)
    assert "SIM-20261214-P-100" not in encoded
    assert "SIM-INSTRUMENT-0002" not in encoded
    assert "1.20" not in encoded
    assert_sanitized(report)


@pytest.mark.parametrize(
    ("body", "stage", "reason", "field"),
    [
        ({"data": []}, "envelope", "not_array", None),
        (["not-an-object"], "envelope", "record_not_object", None),
        ([documented_shape(instrument_id=1001)], "normalization", "missing_or_invalid_string", "instrument_id"),
        ([documented_shape(quote_time=None)], "normalization", "missing_timestamp", "quote_time"),
        ([documented_shape(quote_time=1.5)], "normalization", "invalid_timestamp", "quote_time"),
        ([documented_shape(bid="1.40", ask="1.30")], "normalization", "ask_below_bid", "ask"),
        ([documented_shape(delta="1.5")], "normalization", "delta_out_of_range", "delta"),
        ([documented_shape(symbol="SIM-OTHER")], "adapter_identity", "unrequested_symbol", None),
    ],
)
def test_inspect_classifies_stage_without_values(body, stage, reason, field) -> None:
    report = inspect_snapshot_body(body, ["SIM-20261214-P-100"], {"SIM-20261214-P-100": "SIM-INSTRUMENT-0002"})
    assert report["validation_stage"] == stage
    assert report["validation_reason"] == reason
    assert report["validation_field"] == field
    encoded = json.dumps(report)
    assert "1.40" not in encoded
    assert "1.5" not in encoded
    assert "SIM-OTHER" not in encoded
    assert_sanitized(report)


def test_inspect_records_chain_identity_mismatch_count_only() -> None:
    report = inspect_snapshot_body(
        [documented_shape()],
        ["SIM-20261214-P-100"],
        {"SIM-20261214-P-100": "SIM-OTHER-ID"},
    )
    assert report["chain_identity_mismatch_count"] == 1
    assert report["validation_stage"] == "poller_identity"
    assert report["validation_reason"] == "chain_instrument_mismatch"
    assert "SIM-OTHER-ID" not in json.dumps(report)


def test_scoped_universe_is_aapl_0_14_call_put() -> None:
    config = scoped_universe_config()
    assert config.tickers == ("AAPL",)
    assert config.directions == ("CALL", "PUT")
    assert config.min_dte == 0
    assert config.max_dte == 14


def test_probe_batch_selects_from_full_chain_and_includes_choice() -> None:
    contracts = tuple(_contract(f"ID-{index}", str(100 + index)) for index in range(25))
    probes = bounded_probe_contracts(contracts, limit=20)
    assert len(probes) == 20
    chosen = select_spot_contract(contracts, Decimal("112"))
    assert chosen.strike == Decimal("112")
    batch, replaced = probe_batch_including(probes, chosen)
    assert chosen in batch
    assert len(batch) == 20
    if chosen not in probes:
        assert replaced is True
    fallback = fallback_contract(contracts)
    assert fallback.expiration_timestamp_ns == min(item.expiration_timestamp_ns for item in contracts)
    now_ns = session_instant(SESSION, 10, 0)
    validate_diagnostic_contracts(batch, now_ns=now_ns)
    far = _contract("ID-FAR", "100", expiry=datetime(2027, 1, 7, tzinfo=timezone.utc).date())
    with pytest.raises(ScopeRejected):
        validate_diagnostic_contracts((far,), now_ns=now_ns)
    assert bounded_probe_contracts(contracts, limit=20) == probes


def test_deadline_window_requires_open_session_and_min_caps() -> None:
    open_ns = session_instant(SESSION, 10, 0)
    window = effective_window(datetime(2026, 12, 23, 20, 40, tzinfo=timezone.utc), open_ns)
    assert window.deadline_utc == datetime(2026, 12, 23, 20, 40, tzinfo=timezone.utc)
    with pytest.raises(DiagnosticStopped):
        effective_window(datetime(2026, 12, 23, 20, 50, tzinfo=timezone.utc), session_instant(SESSION, 9, 0))


def test_deadline_guard_blocks_later_dispatch_after_expiry() -> None:
    open_ns = session_instant(SESSION, 10, 0)
    window = DiagnosticWindow(
        deadline_utc=datetime(2026, 12, 23, 20, 50, tzinfo=timezone.utc),
        session_open_ns=session_instant(SESSION, 9, 30),
        session_close_ns=session_instant(SESSION, 16, 0),
    )
    now = {"ns": open_ns}
    guard = DeadlineGuard(window, now_ns=lambda: now["ns"], cleanup_reserve_s=0)
    dispatched: list[str] = []

    def dispatch(name: str) -> None:
        guard.check(reserve_cleanup=False)
        dispatched.append(name)

    dispatch("verify")
    now["ns"] = session_instant(SESSION, 16, 0)
    with pytest.raises(DiagnosticStopped):
        dispatch("chain")
    with pytest.raises(DiagnosticStopped):
        dispatch("batch")
    assert dispatched == ["verify"]


class FakeSnapshotClient:
    status_code = 200

    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def get_response(self, request):
        self.calls.append((request.get_action_name(), request.get_query_params()))
        return self

    def json(self, *, parse_float):
        assert parse_float is Decimal
        return self.payload

    def close(self):
        return None

    def set_token(self, token):
        self.token = token


def test_observe_path_keeps_accepted_adapter_behavior_and_classifies_envelope() -> None:
    from optionsbeta.broker.webull_read_only import BrokerDataError

    async def scenario() -> None:
        clock = Time(1)
        budgets = Budgets(clock, environment="production", sleep=clock.sleep)
        sink = SnapshotSink()
        fake = FakeSnapshotClient({"quotes": []})
        http = WebullHTTP(RecordingClient(fake, sink))
        adapter = WebullReadOnlyAdapter(DiagnosticTransport(http, sink))
        report = await observe_snapshot_call(
            label="single",
            adapter=adapter,
            budgets=budgets,
            sink=sink,
            symbols=("SIM-20261214-P-100",),
            chain_ids={"SIM-20261214-P-100": "SIM-INSTRUMENT-0002"},
        )
        assert clock.monotonic_ns() >= WINDOW
        assert report["adapter_failure"] == "malformed"
        assert report["admitted_count"] == 0
        assert report["decode"] == "ok"
        assert report["http_status"] == 200
        assert report["inspection"]["validation_reason"] == "not_array"
        assert sink.body is None

        fake.payload = [documented_shape()]
        ok = await observe_snapshot_call(
            label="single",
            adapter=adapter,
            budgets=budgets,
            sink=sink,
            symbols=("SIM-20261214-P-100",),
            chain_ids={"SIM-20261214-P-100": "SIM-INSTRUMENT-0002"},
        )
        assert ok["adapter_failure"] is None
        assert ok["admitted_count"] == 1
        assert ok["inspection"]["chain_identity_match_count"] == 1
        await http.close()

        # The accepted adapter still rejects a non-array body.
        with pytest.raises(BrokerDataError):
            await WebullReadOnlyAdapter(FakeReadOnlyTransport({"quotes": []})).get_option_snapshots(
                ["SIM-20261214-P-100"]
            )

    asyncio.run(scenario())


def test_recording_client_captures_decode_and_http_status_without_changing_request() -> None:
    class Fake:
        status_code = 200
        closed = 0

        def __init__(self, payload):
            self.payload = payload
            self.calls = []

        def get_response(self, request):
            self.calls.append((request.get_action_name(), request.get_query_params()))
            return self

        def json(self, *, parse_float):
            assert parse_float is Decimal
            return self.payload

        def close(self):
            self.closed += 1

        def set_token(self, token):
            self.token = token

    async def scenario() -> None:
        sink = SnapshotSink()
        fake = Fake([documented_shape()])
        http = WebullHTTP(RecordingClient(fake, sink))
        adapter = WebullReadOnlyAdapter(DiagnosticTransport(http, sink))
        sink.begin(1)
        quotes = await adapter.get_option_snapshots(["SIM-20261214-P-100"])
        assert len(quotes) == 1
        assert sink.request_construction == "ok"
        assert sink.http_status == 200
        assert sink.decode == "ok"
        assert fake.calls == [
            (
                OPTIONS_SNAPSHOT_PATH,
                {"category": "US_OPTION", "symbols": "SIM-20261214-P-100"},
            )
        ]
        sink.finish()

        sink.begin(1)
        fake.payload = {"not": "array"}
        from optionsbeta.broker.webull_read_only import BrokerDataError

        with pytest.raises(BrokerDataError):
            await adapter.get_option_snapshots(["SIM-20261214-P-100"])
        inspection = inspect_snapshot_body(sink.body, ["SIM-20261214-P-100"], {})
        assert inspection["validation_reason"] == "not_array"
        sink.finish()
        await http.close()

    asyncio.run(scenario())


def test_cli_refuses_without_authorization_flag(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        run_cli(authorize=False)
    assert caught.value.code == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "NO-GO"
    assert payload["go"] is False


def test_operator_parser_exposes_snapshot_diagnostic() -> None:
    source = Path(__file__).resolve().parents[1] / "src/optionsbeta/operator/__main__.py"
    text = source.read_text(encoding="utf-8")
    assert 'sub.add_parser("snapshot-diagnostic")' in text
    assert '"snapshot-diagnostic": cmd_snapshot_diagnostic' in text


def test_diagnostic_mode_is_distinct_from_discovery() -> None:
    from optionsbeta.activation.authorization import ALLOWED_MODES

    assert DIAGNOSTIC_MODE in ALLOWED_MODES
    assert DIAGNOSTIC_MODE != "read_only_discovery"


def test_sanitizer_rejects_occ_symbol_leak() -> None:
    with pytest.raises(ValueError):
        assert_sanitized({"note": "AAPL261224C00100000"})


def test_late_timeout_response_cannot_overwrite_next_call_sink() -> None:
    import threading
    import time

    first_started = threading.Event()
    release_first = threading.Event()

    class SlowFirst:
        status_code = 200

        def __init__(self) -> None:
            self.calls = 0

        def get_response(self, request):
            self.calls += 1
            call = self.calls
            if call == 1:
                first_started.set()
                release_first.wait(2)
                self.payload = [documented_shape(bid="9.99")]
            else:
                self.payload = [documented_shape()]
            return self

        def json(self, *, parse_float):
            assert parse_float is Decimal
            return self.payload

        def close(self):
            return None

        def set_token(self, token):
            self.token = token

    async def scenario() -> None:
        clock = Time(1)
        budgets = Budgets(clock, environment="production", sleep=clock.sleep)
        first_sink = SnapshotSink()
        second_sink = SnapshotSink()
        client = SlowFirst()
        recording = RecordingClient(client, first_sink)
        http = WebullHTTP(recording, timeout=0.2, workers=2)
        transport = DiagnosticTransport(http, first_sink)
        adapter = WebullReadOnlyAdapter(transport)

        first = asyncio.create_task(
            observe_snapshot_call(
                label="single",
                adapter=adapter,
                budgets=budgets,
                sink=first_sink,
                symbols=("SIM-20261214-P-100",),
                chain_ids={"SIM-20261214-P-100": "SIM-INSTRUMENT-0002"},
            )
        )
        await asyncio.to_thread(first_started.wait, 2)
        first_report = await first
        assert first_report["adapter_failure"] == "timeout"
        assert first_sink.body is None

        recording.bind_sink(second_sink)
        transport.bind_sink(second_sink)
        second_report = await observe_snapshot_call(
            label="batch",
            adapter=adapter,
            budgets=budgets,
            sink=second_sink,
            symbols=("SIM-20261214-P-100",),
            chain_ids={"SIM-20261214-P-100": "SIM-INSTRUMENT-0002"},
        )
        release_first.set()
        idle = await wait_http_idle(http, timeout=2)
        assert idle
        assert second_report["adapter_failure"] is None
        assert second_report["inspection"]["validation_reason"] is None
        assert first_sink.body is None
        assert second_sink.body is None
        encoded = json.dumps(second_report)
        assert "9.99" not in encoded
        await http.close()

    asyncio.run(scenario())
