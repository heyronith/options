from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from optionsbeta.broker.mock import MockFixtureError, MockReadOnlyBroker
from optionsbeta.broker.webull_read_only import (
    OPTIONS_SNAPSHOT_PATH,
    BrokerDataError,
    IncompleteSnapshotBatchError,
    WebullReadOnlyAdapter,
)
from optionsbeta.core.schemas import DataQuality

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests" / "fixtures" / "option_snapshots.synthetic.json"


class FakeReadOnlyTransport:
    def __init__(self, response: object) -> None:
        self.response = response
        self.calls: list[tuple[str, dict[str, str]]] = []

    async def get_json(self, path: str, params) -> object:
        self.calls.append((path, dict(params)))
        return self.response


def documented_shape(**updates: Any) -> dict[str, Any]:
    record = {
        "instrument_id": "SIM-INSTRUMENT-0002",
        "symbol": "SIM-20261214-P-100",
        "price": "1.25",
        "volume": "14",
        "last_trade_time": 1797260399000,
        "gamma": "0.004",
        "delta": "-0.45",
        "rho": "-0.02",
        "theta": "-0.03",
        "vega": "0.07",
        "imp_vol": "0.31",
        "open_interest": "120",
        "quote_time": 1797260400000,
        "bid": "1.20",
        "ask": "1.30",
        "ask_size": "2",
        "bid_size": "1",
    }
    record.update(updates)
    return record


def test_read_only_adapter_calls_documented_get_and_normalizes_exact_fields() -> None:
    async def scenario() -> None:
        transport = FakeReadOnlyTransport([documented_shape()])
        adapter = WebullReadOnlyAdapter(transport)

        quotes = await adapter.get_option_snapshots(["SIM-20261214-P-100"])

        assert len(quotes) == 1
        quote = quotes[0]
        assert quote.timestamp_ns == 1_797_260_400_000_000_000
        assert quote.last_trade_timestamp_ns == 1_797_260_399_000_000_000
        assert quote.bid == Decimal("1.20")
        assert quote.ask == Decimal("1.30")
        assert quote.delta == Decimal("-0.45")
        assert quote.implied_volatility == Decimal("0.31")
        assert quote.data_quality is DataQuality.COMPLETE_FIELDS
        assert transport.calls == [
            (
                OPTIONS_SNAPSHOT_PATH,
                {"symbols": "SIM-20261214-P-100", "category": "US_OPTION"},
            )
        ]

    asyncio.run(scenario())


def test_missing_quotes_are_preserved_as_partial_not_fabricated() -> None:
    async def scenario() -> None:
        adapter = WebullReadOnlyAdapter(FakeReadOnlyTransport([documented_shape(bid="", ask=None)]))
        quote = (await adapter.get_option_snapshots(["SIM-20261214-P-100"]))[0]
        assert quote.bid is None
        assert quote.ask is None
        assert quote.quoted_midpoint is None
        assert quote.data_quality is DataQuality.PARTIAL

    asyncio.run(scenario())


def test_snapshot_adapter_enforces_documented_batch_limit_and_symbols() -> None:
    async def scenario() -> None:
        adapter = WebullReadOnlyAdapter(FakeReadOnlyTransport([]))
        with pytest.raises(ValueError, match="at most 20"):
            await adapter.get_option_snapshots([f"SIM-{index}" for index in range(21)])
        with pytest.raises(ValueError, match="unique"):
            await adapter.get_option_snapshots(["SIM-1", "SIM-1"])
        with pytest.raises(ValueError, match="single symbol"):
            await adapter.get_option_snapshots(["SIM-1,SIM-2"])

    asyncio.run(scenario())


def test_malformed_or_unrequested_provider_data_fails_closed() -> None:
    async def scenario() -> None:
        malformed = WebullReadOnlyAdapter(FakeReadOnlyTransport([documented_shape(quote_time=None)]))
        with pytest.raises(BrokerDataError, match="timestamp"):
            await malformed.get_option_snapshots(["SIM-20261214-P-100"])

        unrequested = WebullReadOnlyAdapter(FakeReadOnlyTransport([documented_shape()]))
        with pytest.raises(BrokerDataError, match="not requested"):
            await unrequested.get_option_snapshots(["SIM-OTHER"])

        missing_identifier = WebullReadOnlyAdapter(FakeReadOnlyTransport([documented_shape(instrument_id=None)]))
        with pytest.raises(BrokerDataError, match="string field"):
            await missing_identifier.get_option_snapshots(["SIM-20261214-P-100"])

    asyncio.run(scenario())


def test_empty_or_partial_response_reports_explicit_missing_symbols_without_cache_fallback() -> None:
    async def scenario() -> None:
        requested = ["SIM-20261214-P-100", "SIM-20261214-C-100"]
        transport = FakeReadOnlyTransport(
            [
                documented_shape(symbol=requested[0], instrument_id="SIM-ID-1"),
                documented_shape(symbol=requested[1], instrument_id="SIM-ID-2"),
            ]
        )
        adapter = WebullReadOnlyAdapter(transport)
        assert len(await adapter.get_option_snapshots(requested)) == 2

        transport.response = []
        with pytest.raises(IncompleteSnapshotBatchError) as empty_error:
            await adapter.get_option_snapshots(requested)
        assert empty_error.value.requested_symbols == tuple(requested)
        assert empty_error.value.missing_symbols == tuple(requested)
        assert empty_error.value.quotes == ()

        partial_record = documented_shape(symbol=requested[0], instrument_id="SIM-ID-1")
        transport.response = [partial_record]
        with pytest.raises(IncompleteSnapshotBatchError) as partial_error:
            await adapter.get_option_snapshots(requested)
        assert partial_error.value.missing_symbols == (requested[1],)
        assert tuple(quote.symbol for quote in partial_error.value.quotes) == (requested[0],)
        assert all(quote.symbol != requested[1] for quote in partial_error.value.quotes)

        calls_before_empty_request = len(transport.calls)
        assert await adapter.get_option_snapshots([]) == ()
        assert len(transport.calls) == calls_before_empty_request

    asyncio.run(scenario())


def test_duplicate_instrument_ids_and_identity_changes_are_rejected() -> None:
    async def scenario() -> None:
        first_symbol = "SIM-20261214-P-100"
        second_symbol = "SIM-20261214-C-100"
        duplicate_id_transport = FakeReadOnlyTransport(
            [
                documented_shape(symbol=first_symbol, instrument_id="SIM-ID-1"),
                documented_shape(symbol=second_symbol, instrument_id="SIM-ID-1"),
            ]
        )
        duplicate_adapter = WebullReadOnlyAdapter(duplicate_id_transport)
        with pytest.raises(BrokerDataError, match="duplicate instrument"):
            await duplicate_adapter.get_option_snapshots([first_symbol, second_symbol])

        transport = FakeReadOnlyTransport(
            [documented_shape(symbol=first_symbol, instrument_id="SIM-ID-1")]
        )
        adapter = WebullReadOnlyAdapter(transport)
        assert len(await adapter.get_option_snapshots([first_symbol])) == 1

        transport.response = [
            documented_shape(symbol=first_symbol, instrument_id="SIM-ID-2")
        ]
        with pytest.raises(BrokerDataError, match="changed instrument identity"):
            await adapter.get_option_snapshots([first_symbol])

        transport.response = [
            documented_shape(symbol=second_symbol, instrument_id="SIM-ID-1")
        ]
        with pytest.raises(BrokerDataError, match="changed symbol identity"):
            await adapter.get_option_snapshots([second_symbol])

    asyncio.run(scenario())


def test_optional_last_trade_time_zero_is_absent_without_changing_quote_fields() -> None:
    async def scenario() -> None:
        rows = []
        requested = []
        for index in range(20):
            symbol = f"SIM-20261214-C-{100 + index}"
            requested.append(symbol)
            updates = {
                "symbol": symbol,
                "instrument_id": f"SIM-ID-{index}",
            }
            if index == 7:
                updates["last_trade_time"] = 0
            rows.append(documented_shape(**updates))
        quotes = await WebullReadOnlyAdapter(FakeReadOnlyTransport(rows)).get_option_snapshots(requested)
        assert len(quotes) == 20
        zero_row = quotes[7]
        assert zero_row.last_trade_timestamp_ns is None
        assert zero_row.timestamp_ns == 1_797_260_400_000_000_000
        assert zero_row.implied_volatility == Decimal("0.31")
        assert zero_row.instrument_id == "SIM-ID-7"
        assert zero_row.symbol == requested[7]
        assert quotes[0].last_trade_timestamp_ns == 1_797_260_399_000_000_000

        string_zero = (
            await WebullReadOnlyAdapter(
                FakeReadOnlyTransport([documented_shape(last_trade_time="0")])
            ).get_option_snapshots(["SIM-20261214-P-100"])
        )[0]
        assert string_zero.last_trade_timestamp_ns is None
        decimal_zero = (
            await WebullReadOnlyAdapter(
                FakeReadOnlyTransport([documented_shape(last_trade_time="0.0")])
            ).get_option_snapshots(["SIM-20261214-P-100"])
        )[0]
        assert decimal_zero.last_trade_timestamp_ns is None

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "updates,match",
    [
        ({"last_trade_time": -1}, "timestamp"),
        ({"last_trade_time": 9223372036855}, "timestamp"),
        ({"last_trade_time": False}, "timestamp"),
        ({"last_trade_time": 0.0}, "timestamp"),
        ({"last_trade_time": "0.5"}, "fractional timestamp"),
        ({"quote_time": 0}, "timestamp"),
        ({"quote_time": None}, "timestamp"),
        ({"last_trade_time": float("nan")}, "timestamp"),
    ],
)
def test_invalid_snapshot_timestamps_still_fail_closed(updates, match) -> None:
    async def scenario() -> None:
        adapter = WebullReadOnlyAdapter(FakeReadOnlyTransport([documented_shape(**updates)]))
        with pytest.raises(BrokerDataError, match=match):
            await adapter.get_option_snapshots(["SIM-20261214-P-100"])

    asyncio.run(scenario())


def test_fractional_snapshot_timestamps_are_rejected_not_truncated() -> None:
    async def scenario() -> None:
        adapter = WebullReadOnlyAdapter(
            FakeReadOnlyTransport([documented_shape(quote_time="1797260400000.5")])
        )
        with pytest.raises(BrokerDataError, match="fractional timestamp"):
            await adapter.get_option_snapshots(["SIM-20261214-P-100"])

    asyncio.run(scenario())


def test_mock_broker_requires_synthetic_fixture_and_returns_marked_data() -> None:
    async def scenario() -> None:
        broker = MockReadOnlyBroker(FIXTURE)
        quotes = await broker.get_option_snapshots(["SIM-20261214-C-100"])
        assert len(quotes) == 1
        assert quotes[0].data_quality is DataQuality.SYNTHETIC
        assert quotes[0].quoted_midpoint == Decimal("1.05")
        assert await broker.get_option_snapshots(["NOT-IN-FIXTURE"]) == ()

    asyncio.run(scenario())


def test_mock_broker_rejects_fixture_without_simulation_marker(tmp_path: Path) -> None:
    path = tmp_path / "fixture.json"
    path.write_text(
        json.dumps({"fixture_metadata": {"origin": "unknown", "simulated": False}, "snapshots": []}),
        encoding="utf-8",
    )
    with pytest.raises(MockFixtureError, match="synthetic"):
        MockReadOnlyBroker(path)
