"""Synthetic diagnostics. Never read the user's environment."""

import asyncio
import json
import logging

import pytest
from conftest import synthetic
from test_polling import Time

from optionsbeta.market_data.probe import diagnose, history_coverage, probe
from optionsbeta.market_data.rate_limit import Budgets
from optionsbeta.market_data.sdk import ProviderError
from optionsbeta.market_data.state import Observation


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
            async def check_config(self):
                pass

            async def stocks(self, symbols, category):
                return [dict(symbol="SIM", price="1", instrument_id="stock")]

            async def depth(self, symbol, category):
                return dict(
                    symbol="SIM",
                    instrument_id="stock",
                    quote_time="60999",
                    bids=[dict(price="1", size="1")],
                    asks=[dict(price="2", size="2")],
                )

            async def contracts(self, page):
                return {"data": [{"instrument_id": "hidden-id"}]}

            async def get_json(self, *args):
                t.advance(1000)
                return [
                    dict(
                        instrument_id="hidden-id",
                        symbol="OPT",
                        quote_time=61000,
                        bid="1",
                        ask="2",
                        bid_size="1",
                        ask_size="2",
                    )
                ]

            async def history(self, option):
                raise ValueError("hidden-id")

            async def close(self):
                self.closed = True

        class Stream:
            async def connect(self):
                pass

            async def subscribe(self, symbols):
                pass

            async def receive(self):
                return Observation(
                    synthetic(timestamp_ns=t.utc_now_ns()), t.utc_now_ns(), "synthetic", "stock"
                )

            async def close(self):
                self.closed = True

        http, stream = HTTP(), Stream()
        result = await diagnose(http, stream, b, "SIM", "US_STOCK", "OPT", 2)
        assert http.closed and stream.closed and result["subscription_ack"]
        assert result["history"] == "malformed" and result["excluded"] == 1
        assert (
            result["option_age_ns"] == [1000, 2_500_001_000] and result["depth_age_ns"] == 1_000_000
        )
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


def test_local_file_requires_owner_only_and_does_not_interpret_shell(tmp_path):
    from optionsbeta.market_data.local_config import NAMES, local_values

    path = tmp_path / "synthetic.env"
    path.write_text("\n".join(f"{name}=$(synthetic)" for name in NAMES))
    path.chmod(0o644)
    with pytest.raises(ProviderError, match="denied"):
        local_values(path)
    path.chmod(0o600)
    assert list(local_values(path).values()) == ["$(synthetic)"] * 2
    link = tmp_path / "link"
    link.symlink_to(path)
    with pytest.raises(ProviderError):
        local_values(link)
    path.write_text(path.read_text() + "\n" + path.read_text())
    with pytest.raises(ProviderError):
        local_values(path)


def test_disabled_probe_cannot_construct_clients(monkeypatch):
    import optionsbeta.market_data.probe as module

    monkeypatch.setattr(module, "_clients", lambda *args: pytest.fail("unexpected access"))
    assert probe(authorized=False, environment="production", stock="SIM")["status"] == "disabled"
    assert (
        probe(authorized=True, environment="untrusted", stock="SIM")["status"]
        == "invalid_arguments"
    )


def test_required_verification_does_not_trigger_login_without_opt_in():
    async def run():
        class Locked:
            async def check_config(self):
                return True

            async def close(self):
                self.closed = True

            async def verify_session(self):
                pytest.fail("unexpected login challenge")

        clock = Time(1)
        http = Locked()
        result = await diagnose(
            http, None, Budgets(clock, sleep=clock.sleep), "SIM", "US_STOCK", "", 1
        )
        assert result == {"status": "app_verification_required"} and http.closed

    asyncio.run(run())


def test_pending_login_is_bounded_and_never_reissued(capsys):
    async def run():
        clock = Time(1)

        class Pending:
            created = checked = 0

            async def check_config(self):
                return True

            async def create_token(self):
                self.created += 1
                return {"status": "PENDING", "token": "synthetic-private", "expires_at": None}

            async def check_token(self, token):
                del token
                self.checked += 1
                return {"status": "PENDING", "token": "synthetic-private", "expires_at": None}

            def set_token(self, token):
                del token

            async def close(self):
                self.closed = True

        from optionsbeta.market_data.token_store import MemoryTokenStore

        http = Pending()
        result = await diagnose(
            http,
            None,
            Budgets(clock, sleep=clock.sleep),
            "SIM",
            "US_STOCK",
            "",
            1,
            verify_in_app=True,
            getenv=lambda name: "synthetic-app-key" if name == "WEBULL_APP_KEY" else None,
            token_store=MemoryTokenStore(),
        )
        assert result["status"] == "verification_timeout"
        assert http.created == 1 and http.checked == 59 and http.closed
        assert "synthetic-private" not in str(capsys.readouterr()) + str(result)

    asyncio.run(run())


def test_diagnostics_exclude_payloads_and_unrecognized_field_names():
    from optionsbeta.market_data.probe import history_shape

    hidden = "synthetic-private"
    body = {
        "result": [
            {
                "symbol": hidden,
                "instrument_id": hidden,
                "result": [{"time": "2026-12-14T16:01:00+0000", hidden: hidden}],
            }
        ]
    }
    diagnosis = history_shape(body, "SIM", "id")
    assert hidden not in json.dumps(diagnosis)
    assert not diagnosis["identity_matches"] and diagnosis["aware_iso"]


def test_synthetic_bare_history_array_matches_documented_wrapper():
    from datetime import datetime, timedelta, timezone

    start = datetime(2026, 12, 14, 15, tzinfo=timezone.utc)
    rows = [
        dict(
            time=(start + timedelta(minutes=i)).isoformat(),
            open="1.00",
            low="0.98",
            high="1.10",
            close="1.05",
            volume="2",
        )
        for i in range(200)
    ]
    body = [dict(symbol="SIM", instrument_id="id", result=rows)]
    assert history_coverage(body, "SIM", "id") == {"bars": 200, "span_seconds": 199 * 60}
    assert history_coverage({"result": body}, "SIM", "id") == history_coverage(body, "SIM", "id")
    with pytest.raises(ProviderError):
        history_coverage(body, "SIM", "wrong")
    rows[-1]["high"] = "0.01"
    with pytest.raises(ProviderError):
        history_coverage(body, "SIM", "id")


def test_static_check_requires_three_matching_identities_without_stream():
    from test_discovery import NOW, synthetic_row

    async def run(change):
        t = Time(NOW)
        b = Budgets(t, environment="production", sleep=t.sleep)
        row = synthetic_row()
        row["deliverables"][0]["settlement_method"] = "CCC"

        class Http:
            async def check_config(self):
                return False

            async def stocks(self, *args):
                return [dict(symbol="AAPL", instrument_id="stock", price="1")]

            async def depth(self, *args):
                return dict(
                    symbol="AAPL",
                    instrument_id="stock",
                    quote_time=t.utc_now_ns() // 1000000,
                    bids=[dict(price="1", size="1")],
                    asks=[dict(price="2", size="1")],
                )

            async def contracts(self, *args):
                return dict(data=[row])

            async def get_json(self, *args):
                return [
                    dict(
                        symbol=row["symbol"],
                        instrument_id="different" if change else "id",
                        quote_time=t.utc_now_ns() // 1000000,
                        bid="1",
                        ask="2",
                        bid_size="1",
                        ask_size="2",
                    )
                ]

            async def history(self, option):
                return []

            async def stock_bars(self, *args):
                return []

            async def close(self):
                pass

        report = await diagnose(
            Http(), None, b, "AAPL", "US_STOCK", "", 1, "production", static_check=True
        )
        assert report["metadata_qualified"] == 1
        assert report["term_checks"]["standard"] and report["term_checks"]["clearing_CCC"]
        assert report["qualified_identity_match"] is not change
        assert report["diagnostic_identity_match"] is not change
        assert report["option"] == ("malformed" if change else "response_validated")
        assert row["symbol"] not in json.dumps(report) and "mqtt" not in report

    asyncio.run(run(False))
    asyncio.run(run(True))
