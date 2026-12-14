"""Synthetic diagnostics. Never read the user's environment."""
import asyncio
import json
import logging

import pytest

from conftest import synthetic
from test_polling import Time
from optionsbeta.market_data.probe import diagnose, probe, history_coverage
from optionsbeta.market_data.rate_limit import Budgets
from optionsbeta.market_data.state import Observation
from optionsbeta.market_data.sdk import ProviderError


def test_disabled_and_invalid_never_load_and_failures_are_redacted(capsys, caplog):
    def reject(name):
        logging.critical("synthetic-sensitive")
        raise RuntimeError("synthetic-sensitive")
    assert probe(getenv=reject) == {"status": "disabled"}
    assert probe(authorized=True, getenv=reject)["status"] == "invalid_arguments"
    result = probe(authorized=True, stock="SIM", option="SIM261214C00100000", getenv=reject)
    assert result == {"status": "sdk"}
    assert "synthetic-sensitive" not in caplog.text + str(capsys.readouterr())


def test_probe_coverage_latency_and_isolated_failure():
    async def run():
        t = Time(1_000_000_000)
        b = Budgets(t, sleep=t.sleep)
        class HTTP:
            async def check_config(self): pass
            async def stocks(self, symbols, category):
                return [dict(symbol="SIM", price="1", instrument_id="stock")]
            async def depth(self, symbol, category):
                return dict(symbol="SIM", instrument_id="stock", quote_time="60999",
                            bids=[dict(price="1", size="1")], asks=[dict(price="2", size="2")])
            async def contracts(self, page):
                return {"data": [{"instrument_id": "hidden-id"}]}
            async def get_json(self, *args):
                t.advance(1000)
                return [dict(instrument_id="hidden-id", symbol="OPT", quote_time=61000,
                             bid="1", ask="2", bid_size="1", ask_size="2")]
            async def history(self, option):
                raise ValueError("hidden-id")
            async def close(self):
                self.closed = True
        class Stream:
            async def connect(self): pass
            async def subscribe(self, symbols): pass
            async def receive(self):
                return Observation(synthetic(timestamp_ns=t.utc_now_ns()), t.utc_now_ns(),
                                   "synthetic", "stock")
            async def close(self):
                self.closed = True
        http, stream = HTTP(), Stream()
        result = await diagnose(http, stream, b, "SIM", "US_STOCK", "OPT", 2)
        assert http.closed and stream.closed and result["subscription_ack"]
        assert result["history"] == "malformed" and result["excluded"] == 1
        assert result["option_age_ns"] == [1000, 2000] and result["depth_age_ns"] == 1_000_000
        assert "hidden-id" not in json.dumps(result)
    asyncio.run(run())


def test_historical_bar_coverage_counts_only_aware_unique_times():
    row = dict(open="1", close="1", high="1", low="1", volume="5")
    bars = [dict(row, time=f"2026-12-14T16:0{i}:00.000+0000") for i in (1, 2)]
    body = dict(result=[dict(symbol="SIM", instrument_id="id", result=bars)])
    assert history_coverage(body, "SIM", "id") == {"bars": 2, "span_seconds": 60}
    bars.append(bars[0])
    with pytest.raises(ProviderError):
        history_coverage(body, "SIM", "id")
