import pytest

from optionsbeta.market_data.webull_contracts import CONTRACTS_PATH, ContractRequest
from optionsbeta.market_data.webull_stream import timestamp_ns


def test_sdk_timestamp_is_exact_integer_epoch_milliseconds() -> None:
    assert timestamp_ns("1797260400123") == 1797260400123000000
    for value in (True, "1.5", "-1", 0, 1.0):
        with pytest.raises(ValueError):
            timestamp_ns(value)


def test_contract_request_includes_sdk_category_and_pagination() -> None:
    assert CONTRACTS_PATH == "/trading/instruments/options/contracts/list"
    assert ContractRequest("SPY", "next").params() == {
        "category": "US_OPTION",
        "underlying_symbols": "SPY",
        "pagination_key": "next",
    }
