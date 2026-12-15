"""Local CPU timing only. Excludes sockets, callback scheduling and event-loop load."""

from statistics import quantiles
from time import perf_counter_ns

from webull.data.quotes.subscribe.message_pb2 import Quote
from webull.data.quotes.subscribe.quote_decoder import QuoteDecoder

from optionsbeta.market_data.state import MarketState, Update
from optionsbeta.market_data.webull_stream import decode_quote


def main() -> None:
    state = MarketState(max_instruments=1, candles_per_instrument=1)
    state.replace(("SIM",), ())
    decoder = QuoteDecoder()
    q = Quote()
    q.basic.symbol = "SIM"
    q.basic.instrument_id = "synthetic"
    q.basic.trading_session = "synthetic"
    q.bids.add(price="1.00", size="1")
    q.asks.add(price="1.10", size="2")
    samples = []
    for i in range(10100):
        ms = 1797260400000 + i
        q.basic.timestamp = str(ms)
        payload = q.SerializeToString()
        start = perf_counter_ns()
        item = decode_quote(decoder.parse(payload), ms * 1_000_000)
        outcome = state.put_quote("SIM", item, max_provider_event_lag_ns=1_000_000)
        elapsed = perf_counter_ns() - start
        assert outcome == Update.ACCEPTED
        if i >= 100:
            samples.append(elapsed)
    percentiles = quantiles(samples, n=100, method="inclusive")
    print(
        "synthetic protobuf decode + normalize + state write (ns)",
        {p: round(percentiles[p - 1]) for p in (50, 95, 99)},
    )


if __name__ == "__main__":
    main()
