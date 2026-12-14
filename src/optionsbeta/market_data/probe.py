"""Standalone, opt-in sandbox diagnostics. Output contains only allowlisted aggregates."""

import argparse
import asyncio
import json
import logging
import os
import re
from collections.abc import Callable
from datetime import datetime, timezone
from uuid import uuid4

from webull.core.client import ApiClient
from webull.core.retry.retry_policy import NO_RETRY_POLICY
from webull.data.data_streaming_client import DataStreamingClient

from optionsbeta.broker.webull_read_only import WebullReadOnlyAdapter
from optionsbeta.config import UniverseConfig
from optionsbeta.core.clock import SystemClock
from .discovery import Discovery
from .mqtt import MQTT
from .rate_limit import Budgets, Endpoint, SECOND
from .sdk import Failure, ProviderError, WebullHTTP, classify
from .webull_stream import depth_observation, snapshot_ids

HOST = "api.sandbox.webull.com"


class _CheckedStream(DataStreamingClient):
    def _init_client(self) -> None:
        # Pinned 3.1.3 hook. The caller already checked /openapi/config.
        # Never enter TokenManager (local token IO and token creation).
        if not self.config_checked:
            raise ProviderError(Failure.UNSUPPORTED)


def _sandbox(stock: str, category: str, budgets: Budgets,
             getenv: Callable[[str], str | None]) -> tuple[WebullHTTP, MQTT]:
    key, secret = getenv("WEBULL_APP_KEY"), getenv("WEBULL_APP_SECRET")
    if not key or not secret:
        raise ProviderError(Failure.DENIED)
    client = ApiClient(key, secret, "us", connect_timeout=4, timeout=4, verify=True, auto_retry=False)
    client.add_endpoint("us", HOST)

    def factory() -> _CheckedStream:
        stream = _CheckedStream(key, secret, "us", uuid4().hex, http_host=HOST,
                                mqtt_host="data-api.sandbox.webull.com",
                                retry_policy=NO_RETRY_POLICY, tls_enable=True)
        stream.config_checked = True
        return stream

    async def admit(send):
        return await budgets.call(Endpoint.SUBSCRIBE, send)
    return WebullHTTP(client), MQTT(factory, {stock: category}, capacity=32, admit=admit)


def history_coverage(body: object, option: str, expected_id: str | None) -> dict[str, int]:
    if not isinstance(body, dict) or not isinstance(body.get("result"), list):
        raise ProviderError(Failure.MALFORMED)
    records = body["result"]
    if not records:
        return {"bars": 0}
    if len(records) != 1 or not isinstance(records[0], dict):
        raise ProviderError(Failure.MALFORMED)
    group = records[0]
    bars = group.get("result")
    if (not isinstance(bars, list) or len(bars) > 200 or group.get("symbol") != option
            or not group.get("instrument_id") or (expected_id and group["instrument_id"] != expected_id)):
        raise ProviderError(Failure.MALFORMED)
    times = set()
    for bar in bars:
        if not isinstance(bar, dict) or not {"time", "open", "high", "low", "close", "volume"} <= bar.keys():
            raise ProviderError(Failure.MALFORMED)
        stamp = datetime.fromisoformat(bar["time"])
        if stamp.tzinfo is None or stamp in times:
            raise ProviderError(Failure.MALFORMED)
        times.add(stamp.astimezone(timezone.utc))
    return {"bars": len(times), "span_seconds": int((max(times)-min(times)).total_seconds()) if times else 0}


async def diagnose(http: WebullHTTP, stream: MQTT, budgets: Budgets, stock: str,
                   category: str, option: str, samples: int) -> dict:
    result = {"environment": "sandbox", "entitlements": "inferred_access_only"}
    clock = budgets.clock
    ids: dict[str, str] = {}
    option_id = None

    async def stocks():
        rows = await budgets.call(Endpoint.STOCKS, lambda: http.stocks((stock,), category))
        ids.update(snapshot_ids((stock,), rows))
        result["stock_coverage"] = len(ids)
        depth = await budgets.call(Endpoint.DEPTH, lambda: http.depth(stock, category))
        now = clock.utc_now_ns()
        item = depth_observation(stock, ids[stock], depth, now)
        result["depth_age_ns"] = now - item.quote.timestamp_ns

    async def contracts():
        async def fetch(page):
            return await budgets.call(Endpoint.CONTRACTS, lambda: http.contracts(page))
        chain = Discovery(UniverseConfig(tickers=(stock,)), fetch)
        universe = await chain.refresh(clock.utc_now_ns())
        result.update(pages=universe.pages, excluded=universe.rejected, duplicates=universe.duplicates)

    async def snapshots():
        nonlocal option_id
        adapter = WebullReadOnlyAdapter(http)
        ages = []
        start = clock.monotonic_ns()
        for _ in range(samples):
            rows = await budgets.call(Endpoint.OPTIONS, lambda: adapter.get_option_snapshots([option]))
            q, = rows
            option_id = q.instrument_id
            age = clock.utc_now_ns() - q.timestamp_ns
            if age < 0 or not all((q.ask, q.bid, q.ask_size, q.bid_size)):
                raise ProviderError(Failure.MALFORMED)
            ages.append(age)
        elapsed = clock.monotonic_ns() - start
        result.update(option_age_ns=ages, sample_window_ns=elapsed,
                      samples_per_second=samples * SECOND / elapsed if elapsed else None)

    async def bars():
        body = await budgets.call(Endpoint.BARS, lambda: http.history(option))
        result.update(history_coverage(body, option, option_id))

    async def mqtt():
        try:
            async with asyncio.timeout(30):
                await stream.connect()
                await stream.subscribe((stock,))
                result["subscription_ack"] = True
                item = await stream.receive()
                if item.quote.symbol != stock or item.provider_id != ids.get(stock):
                    raise ProviderError(Failure.MALFORMED)
                result["mqtt_age_ns"] = clock.utc_now_ns() - item.quote.timestamp_ns
        finally:
            await stream.close()

    try:
        await budgets.warmup()
        await budgets.call(Endpoint.CONFIG, http.check_config)
        result["authentication"] = "config_read"
        for name, check in (("stock", stocks), ("chain", contracts), ("option", snapshots),
                            ("history", bars), ("mqtt", mqtt)):
            try:
                await check()
                result[name] = "response_validated"
            except Exception as exc:
                result[name] = classify(exc).value
    finally:
        await http.close()
    result["requests"] = [dict(endpoint=a.endpoint.value, latency_ns=a.latency_ns,
                               wait_ns=a.wait_ns, failure=a.failure) for a in budgets.history]
    return result


def probe(*, authorized: bool = False, stock: str = "", option: str = "",
          category: str = "US_STOCK", samples: int = 1, getenv=os.getenv) -> dict:
    if authorized is not True:
        return {"status": "disabled"}
    if (not re.fullmatch(r"[A-Z][A-Z.]{0,9}", stock) or category not in ("US_STOCK", "US_ETF")
            or not re.fullmatch(r"[A-Z0-9.]{1,10}\d{6}[CP]\d{8}", option) or not 1 <= samples <= 10):
        return {"status": "invalid_arguments"}
    # The CLI owns its process. SDK logging may include response bodies and headers.
    previous = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        budgets = Budgets(SystemClock())
        http, stream = _sandbox(stock, category, budgets, getenv)
        return asyncio.run(diagnose(http, stream, budgets, stock, category, option, samples))
    except Exception as exc:
        return {"status": classify(exc).value}
    finally:
        logging.disable(previous)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--authorize-sandbox-read", action="store_true")
    parser.add_argument("--stock", default="")
    parser.add_argument("--option", default="")
    parser.add_argument("--category", default="US_STOCK")
    parser.add_argument("--samples", type=int, default=1)
    args = parser.parse_args()
    print(json.dumps(probe(authorized=args.authorize_sandbox_read, stock=args.stock,
                           option=args.option, category=args.category, samples=args.samples)))


if __name__ == "__main__":
    main()
