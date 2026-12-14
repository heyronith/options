"""Synthetic M1 groups only."""

import asyncio
from datetime import date, datetime, timezone

import pytest
from test_polling import Time

from optionsbeta.market_data.candles import CandleIngestor, completed_bars
from optionsbeta.market_data.rate_limit import Budgets
from optionsbeta.market_data.sdk import Failure, WebullHTTP
from optionsbeta.market_data.sessions import MINUTE, SECOND, instant, regular_session
from optionsbeta.market_data.state import MarketState

OPEN = instant(date(2026, 12, 14), 9, 30)


def group(symbol="SIM", count=3, start=OPEN):
    return [
        dict(
            symbol=symbol,
            instrument_id="stock",
            result=[
                dict(
                    time=datetime.fromtimestamp(
                        (start + i * MINUTE) // SECOND, timezone.utc
                    ).isoformat(),
                    open="1",
                    high="3",
                    low="0.8",
                    close="2",
                    volume="50",
                )
                for i in range(count)
            ],
        )
    ]


def test_finality_session_identity_and_duplicates():
    rows = group()
    body = rows[0]["result"]
    body.reverse()
    body.append(body[1].copy())

    def read():
        return completed_bars(rows, "SIM", "stock", OPEN + 3 * MINUTE - 1, synthetic=True)

    assert [b.start_ns for b in read()] == [OPEN, OPEN + MINUTE]
    body[-1]["volume"] = "51"
    with pytest.raises(ValueError):
        read()
    body.pop()
    for change in [
        dict(time="2026-12-14T14:30:01Z"),
        dict(time="2026-12-14T14:30"),
        dict(time="2026-12-14T14:29Z"),
        dict(time="2026-12-14T14:33Z"),
        dict(high="1"),
        dict(volume="2.3"),
        dict(close=False),
    ]:
        saved = body[1]
        body[1] = saved | change
        with pytest.raises(ValueError):
            read()
        body[1] = saved
    rows[0]["instrument_id"] = "other"
    with pytest.raises(ValueError):
        read()
    short = regular_session(date(2026, 11, 27))
    with pytest.raises(ValueError):
        completed_bars(
            group(start=short.close_ns), "SIM", "stock", short.close_ns + 3 * MINUTE, synthetic=True
        )


def test_receipt_boundary_gap_correction_and_reconnect():
    async def run():
        t = Time(OPEN + MINUTE - 1)
        b = Budgets(t, sleep=t.sleep)
        await b.warmup()
        state = MarketState(max_instruments=1, candles_per_instrument=2, synthetic=True)
        state.replace(("SIM",), ())

        class Query:
            rows = group(count=2)
            disconnect = False

            async def stock_bars(self, symbol, category):
                t.advance(1)
                if self.disconnect:
                    state.invalidate()
                return self.rows

        query = Query()
        ingest = CandleIngestor(query, b, state)

        async def read():
            return await ingest.refresh("SIM", "US_STOCK", "stock")

        assert (await read()).received == 1
        assert not state.bar_history("SIM", t.utc_now_ns() - 1)
        first = state.bar_history("SIM", t.utc_now_ns())[0]
        assert first.received_ns == OPEN + 2 * MINUTE and first.candle.end_ns == OPEN + MINUTE
        assert (await read()).received == 2
        assert state.bar_history("SIM", t.utc_now_ns())[0] == first
        query.rows[0]["result"][0]["volume"] = "9"
        assert (await read()).failure == Failure.MALFORMED
        assert not state.bar_history("SIM", t.utc_now_ns())
        query.rows = group()
        t.advance(MINUTE)
        del query.rows[0]["result"][1]
        report = await read()
        assert report.failure == Failure.INCOMPLETE and report.missing == 1
        query.rows = group()
        assert (await read()).received == 3
        assert len(state.bar_history("SIM", t.utc_now_ns())) == 2
        query.disconnect = True
        assert (await read()).failure == Failure.OBSOLETE
        assert not state.bar_history("SIM", t.utc_now_ns())

    asyncio.run(run())


def test_sdk_exact_stock_bars_query():
    async def run():
        class Client:
            status_code = 200

            def get_response(self, request):
                self.request = request
                return self

            def json(self, **kwargs):
                return []

            def close(self):
                pass

        c = Client()
        http = WebullHTTP(c)
        try:
            await http.stock_bars("SIM", "US_STOCK")
            req = c.request
            assert req.get_action_name() == "/market-data/stocks/bars/list"
            assert req.get_method() == "POST" and req.get_version() == "v3"
            assert req.get_body_params() == dict(
                symbols=["SIM"],
                category="US_STOCK",
                timespan="M1",
                count=390,
                trading_sessions="RTH",
                adjust_type="NO_ADJ",
                real_time_required=False,
            )
        finally:
            await http.close()

    asyncio.run(run())
