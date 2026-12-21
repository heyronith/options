"""Synthetic SDK responses for controlled production-entrypoint tests.

Every response is labeled synthetic. No network, credentials, or broker orders.
"""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone

from test_discovery import synthetic_row
from test_mqtt import Fake, message

from optionsbeta.market_data.sdk import WebullHTTP


class Response:
    status_code = 200

    def __init__(self, body):
        self.body = body

    def json(self, **kwargs):
        return self.body

    def close(self):
        pass


def contract_row(index: int, strike: int, expiry: str = "2026-12-24", right: str = "CALL") -> dict:
    row = synthetic_row()
    code = "C" if right == "CALL" else "P"
    symbol = f"AAPL{expiry[2:4]}{expiry[5:7]}{expiry[8:10]}{code}{strike * 1000:08d}"
    row.update(
        instrument_id=f"synthetic-{index}",
        symbol=symbol,
        expiration_date=expiry,
        strike_price=str(strike),
        option_type=right,
        underlying_type="EQUITY_CALL_OPTION" if right == "CALL" else "EQUITY_PUT_OPTION",
    )
    return row


class HTTPClient:
    """Synthetic Webull HTTP client. Responses contain controlled fixture quotes."""

    def __init__(self, *, illiquid: set[int] | None = None) -> None:
        self.rows = [
            contract_row(1, 95),
            contract_row(2, 100),
            contract_row(3, 105),
            contract_row(4, 110),
            contract_row(5, 115),
            contract_row(6, 150),
            contract_row(7, 100, right="PUT"),
            contract_row(8, 120, expiry="2026-12-31"),
        ]
        self.illiquid = illiquid or set()
        self.calls: list[str] = []
        self.quote_step = 0

    def get_response(self, request):
        name = request.get_action_name()
        self.calls.append(name)
        ms = time.time_ns() // 1_000_000
        if "config" in name:
            return Response({"token_check_enabled": False})
        if name.endswith("/contracts/list"):
            return Response({"data": self.rows})
        if name.endswith("/stocks/snapshots/list"):
            return Response([dict(symbol="AAPL", price="100", instrument_id="stock")])
        if name.endswith("/depths/list"):
            return Response(
                dict(
                    symbol="AAPL",
                    instrument_id="stock",
                    quote_time=str(ms),
                    bids=[dict(price="99.99", size="10")],
                    asks=[dict(price="100.01", size="10")],
                )
            )
        if "bars" in name:
            from optionsbeta.market_data.sessions import market_date, regular_session

            now_ns = time.time_ns()
            day = market_date(now_ns)
            starts: list[int] = []
            cursor = day
            from datetime import timedelta

            while len(starts) < 300 and (day - cursor).days < 10:
                session = regular_session(cursor)
                if session is not None:
                    minute = session.open_ns
                    session_starts = []
                    while minute + 60 * 1_000_000_000 <= min(session.close_ns, now_ns):
                        session_starts.append(minute)
                        minute += 60 * 1_000_000_000
                    starts = session_starts + starts
                cursor -= timedelta(days=1)
            bars = []
            for start in starts[-300:]:
                stamp = datetime.fromtimestamp(start / 1_000_000_000, timezone.utc)
                bars.append(
                    dict(
                        time=stamp.isoformat(),
                        open="100",
                        high="100.2",
                        low="99.8",
                        close="100",
                        volume="1000",
                    )
                )
            return Response(dict(result=[dict(symbol="AAPL", instrument_id="stock", result=bars)]))
        if name.endswith("/options/snapshots/list"):
            self.quote_step += 1
            params = request.get_query_params() if hasattr(request, "get_query_params") else {}
            requested = str((params or {}).get("symbols", "") or "")
            rows = []
            for index, row in enumerate(self.rows, start=1):
                if requested and row["symbol"] not in requested and row["instrument_id"] not in requested:
                    continue
                illiquid = index in self.illiquid
                bid = "0.01" if illiquid else f"{0.20 + (self.quote_step % 5) * 0.01:.2f}"
                ask = "0.40" if illiquid else f"{0.22 + (self.quote_step % 5) * 0.01:.2f}"
                rows.append(
                    dict(
                        instrument_id=row["instrument_id"],
                        symbol=row["symbol"],
                        quote_time=ms,
                        bid=bid,
                        ask=ask,
                        bid_size="0" if illiquid else "10",
                        ask_size="0" if illiquid else "10",
                        volume="100",
                        open_interest="500",
                        imp_vol="0.25",
                    )
                )
            return Response(rows)
        return Response({})


class StreamClient(Fake):
    def connect_and_loop_forever(self, logger_enable):
        self.on_connect_success(self, None, None)
        while not self.stop.wait(0.2):
            book = message(str(time.time_ns() // 1_000_000), ask="100.01")
            book.basic.symbol = "AAPL"
            book.basic.trading_session = "RTH"
            self.on_quotes_message(self, "quote", book)

    def subscribe(self, *args):
        self.calls.append(args)
        self.on_subscribe_success(self, None, None)


def clients():
    from optionsbeta.market_data.mqtt import MQTT

    http = WebullHTTP(HTTPClient())
    async def admit(send):
        return await send()

    stream = MQTT(
        StreamClient,
        {"AAPL": "US_STOCK"},
        capacity=32,
        admit=admit,
        now=time.time_ns,
        mono=time.monotonic_ns,
    )
    return http, stream


_ = threading
