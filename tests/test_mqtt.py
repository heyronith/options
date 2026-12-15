"""Synthetic protobufs through Webull's installed QuoteDecoder, no client credentials."""

import asyncio
import threading

import pytest
from webull.data.quotes.subscribe.message_pb2 import Quote
from webull.data.quotes.subscribe.quote_decoder import QuoteDecoder

from optionsbeta.market_data.mqtt import MQTT
from optionsbeta.market_data.sdk import ProviderError
from optionsbeta.market_data.webull_stream import decode_quote, snapshot_ids


def message(ts="10", ask="2", size="2"):
    q = Quote()
    q.basic.timestamp, q.basic.symbol, q.basic.instrument_id = ts, "SIM", "stock"
    q.basic.trading_session = "synthetic"
    q.bids.add(price="0.9", size="1")
    q.bids.add(price="1", size=size)
    q.asks.add(price=ask, size="3")
    return QuoteDecoder().parse(q.SerializeToString())


def test_sdk_book_and_recovery():
    item = decode_quote(message(), 10_000_001)
    assert item.quote.timestamp_ns == 10_000_000 and item.quote.bid == 1
    assert item.quote.bid_size == 2 and item.quote.ask_size == 3
    assert item.provider_id == "stock" and item.session == "synthetic"
    # 11ms stamp vs ~10ms receipt is within 150ms uncertainty; still a valid book.
    assert decode_quote(message("11"), 10_000_001).quote.timestamp_ns == 11_000_000
    # Beyond uncertainty (161ms vs 10ms) and other defects remain rejected.
    for q in [message("161"), message(ask=".5"), message(size="0"), message(size="1.1")]:
        with pytest.raises(ValueError):
            decode_quote(q, 10_000_001)
    row = dict(symbol="SIM", price="1.2", instrument_id="stock")
    assert snapshot_ids(("SIM",), [row]) == {"SIM": "stock"}
    for rows in ([], [row, row], [{}], [dict(row, price="")]):
        with pytest.raises(ValueError):
            snapshot_ids(("SIM",), rows)


class Fake:
    def __init__(self):
        self.stop = threading.Event()
        self.calls = []

    def connect_and_loop_forever(self, logger_enable):
        assert not logger_enable
        self.on_connect_success(self, None, None)
        self.stop.wait(3)

    def subscribe(self, *args):
        self.calls.append(args)
        self.on_subscribe_success(self, None, None)

    def disconnect(self):
        self.stop.set()

    def send(self, ts="10"):
        self.on_quotes_message(self, "quote", message(ts))


def test_bounded_callbacks_disconnect_and_late_generation():
    async def run():
        async def admit(send):
            await send()

        clients = []

        def factory():
            clients.append(Fake())
            return clients[-1]

        transport = MQTT(factory, {"SIM": "US_ETF"}, capacity=1, admit=admit)
        for i in range(3):
            await transport.connect()
            await transport.subscribe(("SIM",))
            client = clients[i]
            assert client.calls == [(["SIM"], "US_ETF", ["QUOTE"])]
            if i == 0:
                client.send()
                client.send()
                with pytest.raises(ProviderError, match="overload"):
                    await transport.receive()
            elif i == 1:
                clients[0].send()
                await asyncio.to_thread(client.send, "11")
                assert (await transport.receive()).quote.timestamp_ns == 11_000_000
                client.on_disconnect()
                assert not transport.healthy
                with pytest.raises(ProviderError, match="network"):
                    await transport.receive()
            else:
                client.on_quotes_message(client, "notice", None)
                with pytest.raises(ProviderError, match="malformed"):
                    await transport.receive()
            await transport.close()
            assert client.stop.is_set()
        assert transport.overflows == transport.peak == 1

    asyncio.run(asyncio.wait_for(run(), 3))


def test_status_notice_is_not_a_book_and_preemption_or_drop_fails_closed():
    from optionsbeta.market_data.mqtt import _Bridge

    async def run():
        bridge = _Bridge(2, lambda: 10_000_000, lambda: 0)
        bridge.message(None, "notice", {"type": "1001", "drop": 0})
        assert bridge.notices == 1 and not bridge.inbox and bridge.failure is None
        bridge.message(None, "notice", {"type": "1002", "content": "synthetic-private"})
        with pytest.raises(ProviderError, match="denied"):
            await bridge.wait()
        assert bridge.reason == "preemption"
        bridge = _Bridge(2, lambda: 10_000_000, lambda: 0)
        bridge.message(None, "notice", {"type": "1001", "drop": 1})
        with pytest.raises(ProviderError, match="malformed"):
            await bridge.wait()

    asyncio.run(run())


def test_requested_reconnect_immediately_revokes_and_closes_real_bridge():
    async def run():
        async def admit(send):
            await send()

        client = Fake()
        transport = MQTT(lambda: client, {"SIM": "US_STOCK"}, capacity=2, admit=admit)
        with pytest.raises(ProviderError):
            transport.request_reconnect()
        await transport.connect()
        await transport.subscribe(("SIM",))
        client.send()
        transport.request_reconnect()
        assert not transport.healthy
        with pytest.raises(ProviderError, match="network"):
            await transport.receive()
        await transport.close()
        assert client.stop.is_set()

    asyncio.run(asyncio.wait_for(run(), 3))
