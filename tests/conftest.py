"""Exclusively synthetic contract and quote builders."""

import time
from datetime import datetime, timezone

import pytest

from optionsbeta.core.schemas import OptionContract, OptionQuote, UnderlyingQuote

# Monday fixtures use authorization and attestation files that expire at
# 2026-12-21T20:50:00Z. These modules pin the wall clock to Monday 15:00 UTC so
# the fixtures stay valid regardless of when the suite runs. Tests that need a
# later time still set their own clock explicitly.
_MONDAY_FIXTURE_MODULES = {
    "test_continuous_session",
    "test_phase8_real_runtime",
    "test_review_7876959060_residual",
    "test_review_7891200762_integration",
    "test_review_7919708033_diagnostic",
    "test_review_7921291692_discovery",
}
_MONDAY_FIXTURE_UTC = datetime(2026, 12, 21, 15, 0, tzinfo=timezone.utc)


class _MondayDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        if tz is None:
            return _MONDAY_FIXTURE_UTC.replace(tzinfo=None)
        return _MONDAY_FIXTURE_UTC.astimezone(tz)


@pytest.fixture(autouse=True)
def _pin_monday_fixture_clock(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    module = request.module.__name__.rsplit(".", 1)[-1]
    if module not in _MONDAY_FIXTURE_MODULES:
        yield
        return
    import optionsbeta.activation.authorization as authorization
    import optionsbeta.activation.retention as retention
    import optionsbeta.core.clock as clock_module

    target_ns = int(_MONDAY_FIXTURE_UTC.timestamp() * 1_000_000_000)
    real_ns = time.time_ns
    started = real_ns()
    monkeypatch.setattr(authorization, "datetime", _MondayDatetime)
    monkeypatch.setattr(retention, "datetime", _MondayDatetime)
    monkeypatch.setattr(time, "time_ns", lambda: target_ns + (real_ns() - started))
    monkeypatch.setattr(time, "time", lambda: (target_ns + (real_ns() - started)) / 1_000_000_000)
    _ = clock_module
    yield


def contract(symbol="SIM-OPT", key="id", stock="SIM", **changes):
    fields = dict(
        instrument_id=key,
        option_symbol=symbol,
        underlying=stock,
        strike="100",
        expiration_timestamp_ns=1_798_000_000_000_000_000,
        right="CALL",
        exercise_style="AMERICAN",
        settlement_type="PHYSICAL",
        contract_multiplier=100,
        deliverable=f"100 shares {stock}",
        tick_size="0.01",
        tradable=True,
    )
    return OptionContract(**(fields | changes))


def synthetic(symbol="SIM", timestamp_ns=100, key=None, **changes):
    values = (
        dict(
            symbol=symbol,
            timestamp_ns=timestamp_ns,
            bid="1",
            ask="2",
            bid_size=1,
            ask_size=1,
            data_quality="synthetic",
        )
        | changes
    )
    return UnderlyingQuote(**values) if key is None else OptionQuote(instrument_id=key, **values)
