"""Standalone, opt-in read-only diagnostics. Output contains only allowlisted aggregates."""

import argparse
import asyncio
import json
import logging
import os
import re
from collections.abc import Callable
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from functools import partial
from pathlib import Path
from uuid import uuid4

from webull.core.client import ApiClient
from webull.core.retry.retry_policy import NO_RETRY_POLICY
from webull.data.data_streaming_client import DataStreamingClient

from optionsbeta.broker.webull_read_only import WebullReadOnlyAdapter
from optionsbeta.config import UniverseConfig
from optionsbeta.core.clock import SystemClock
from optionsbeta.core.schemas import OptionContract

from .candles import completed_bars
from .discovery import Discovery, webull_page
from .local_config import local_values
from .mqtt import MQTT
from .rate_limit import SECOND, Budgets, Endpoint
from .runtime import MarketRuntime
from .sdk import Failure, ProviderError, WebullHTTP, classify
from .sessions import market_date
from .state import identity, standard
from .validation import exercise, pilot_gates, session_window
from .webull_contracts import EQUITY_CLEARING, EXPIRY, documented_row, hundred
from .webull_stream import depth_observation, snapshot_ids

HOSTS = {
    "sandbox": ("api.sandbox.webull.com", "data-api.sandbox.webull.com"),
    "production": ("api.webull.com", "data-api.webull.com"),
}


class _CheckedStream(DataStreamingClient):
    def _init_client(self) -> None:
        # Pinned 3.1.3 hook. The caller already checked /openapi/config.
        # Never enter TokenManager (local token IO and token creation).
        if not self.config_checked:
            raise ProviderError(Failure.UNSUPPORTED)


def _clients(
    environment: str,
    stock: str,
    category: str,
    budgets: Budgets,
    getenv: Callable[[str], str | None],
) -> tuple[WebullHTTP, MQTT]:
    host, mqtt_host = HOSTS[environment]
    key, secret = getenv("WEBULL_APP_KEY"), getenv("WEBULL_APP_SECRET")
    if not key or not secret:
        raise ProviderError(Failure.DENIED)
    client = ApiClient(
        key, secret, "us", connect_timeout=4, timeout=4, verify=True, auto_retry=False
    )
    client.add_endpoint("us", host)

    def factory() -> _CheckedStream:
        stream = _CheckedStream(
            key,
            secret,
            "us",
            uuid4().hex,
            http_host=host,
            mqtt_host=mqtt_host,
            retry_policy=NO_RETRY_POLICY,
            tls_enable=True,
        )
        if client.get_token():
            stream.api_client.set_token(client.get_token())
        stream.config_checked = True
        return stream

    async def admit(send):
        return await budgets.call(Endpoint.SUBSCRIBE, send)

    return WebullHTTP(client), MQTT(factory, {stock: category}, capacity=32, admit=admit)


def history_shape(body: object, option: str, expected_id: str | None) -> dict:
    """Only emit counts and known field/type checks, never provider keys or values."""
    info = {}

    def describe(value: object, level: int) -> None:
        if level > 5:
            return
        if isinstance(value, list):
            info[f"count_{level}"] = len(value)
            if value:
                describe(value[0], level + 1)
        elif isinstance(value, dict):
            fields = (
                "result",
                "symbol",
                "instrument_id",
                "time",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "data",
                "bars",
                "timestamp",
            )
            info[f"fields_{level}"] = [key for key in fields if key in value]
            if "symbol" in value:
                info["symbol_matches"] = value["symbol"] == option
            if "instrument_id" in value:
                info["identity_matches"] = value["instrument_id"] == expected_id
            if "time" in value:
                stamp = value["time"]
                info["time_kind"] = "integer" if type(stamp) is int else "other"
                if isinstance(stamp, str):
                    info["time_kind"] = "digits" if stamp.isdigit() else "text"
                if isinstance(stamp, (str, int)) and str(stamp).isdigit():
                    info["digits"] = len(str(stamp))
                try:
                    info["aware_iso"] = datetime.fromisoformat(stamp).tzinfo is not None
                except (TypeError, ValueError):
                    info["aware_iso"] = False
            if level < 5:
                nested = next((v for v in value.values() if isinstance(v, (list, dict))), None)
                if nested is not None:
                    describe(nested, level + 1)

    describe(body, 0)
    return info


def history_coverage(body: object, option: str, expected_id: str | None) -> dict[str, int]:
    # The 2026-12-14 production response was a bare array of symbol groups.
    # The published v3 reference also specifies an outer result object.
    records = body.get("result") if isinstance(body, dict) else body
    if not isinstance(records, list):
        raise ProviderError(Failure.MALFORMED)
    if not records:
        return {"bars": 0}
    if len(records) != 1 or not isinstance(records[0], dict):
        raise ProviderError(Failure.MALFORMED)
    group = records[0]
    bars = group.get("result")
    if (
        not isinstance(bars, list)
        or len(bars) > 200
        or group.get("symbol") != option
        or not isinstance(group.get("instrument_id"), str)
        or not group["instrument_id"].strip()
        or (expected_id and group["instrument_id"] != expected_id)
    ):
        raise ProviderError(Failure.MALFORMED)
    times = set()
    for bar in bars:
        if (
            not isinstance(bar, dict)
            or not {"time", "open", "high", "low", "close", "volume"} <= bar.keys()
        ):
            raise ProviderError(Failure.MALFORMED)
        try:
            stamp = datetime.fromisoformat(bar["time"])
            fields = [bar[k] for k in ("open", "high", "low", "close", "volume")]
            if any(isinstance(v, (bool, float)) for v in fields):
                raise ValueError
            values = tuple(Decimal(v) for v in fields)
        except (ValueError, TypeError, InvalidOperation):
            raise ProviderError(Failure.MALFORMED) from None
        if any(not v.is_finite() or v < 0 for v in values):
            raise ProviderError(Failure.MALFORMED)
        opening, high, low, close, _ = values
        if low > min(opening, close) or high < max(opening, close):
            raise ProviderError(Failure.MALFORMED)
        if stamp.tzinfo is None or stamp in times:
            raise ProviderError(Failure.MALFORMED)
        times.add(stamp.astimezone(timezone.utc))
    return {
        "bars": len(times),
        "span_seconds": int((max(times) - min(times)).total_seconds()) if times else 0,
    }


def term_checks(row: dict, pid: str | None, now_ns: int) -> dict[str, bool]:
    """Allowlisted comparisons only. Diagnostics never grant eligibility."""
    legs = row.get("deliverables")
    leg = legs[0] if isinstance(legs, list) and len(legs) == 1 and isinstance(legs[0], dict) else {}
    checks = {}
    try:
        checks["strike_text"] = isinstance(row.get("strike_price"), str)
        checks["strike_exact"] = Decimal(row["strike_price"]) == Decimal(row["symbol"][-8:]).scaleb(
            -3
        )
        checks["occ_prefix"] = row["symbol"][:-8] == f"AAPL{EXPIRY:%y%m%d}C"
        checks["valid_id"] = identity(row.get("instrument_id"))
        checks["terms"] = False
        values = documented_row(row, now_ns)
        checks["terms"] = True
        checks["schema"] = False
        c = OptionContract.model_validate(values)
        checks["schema"] = True
        checks["standard"] = standard(c)
        checks["in_date_range"] = (
            0 <= (market_date(c.expiration_timestamp_ns) - market_date(now_ns)).days <= 30
        )
        checks["before_close"] = c.decision_end_ns > now_ns
    except (ValueError, TypeError, InvalidOperation, KeyError, OverflowError, OSError):
        checks["rejected"] = True
    return dict(
        **checks,
        monthly=row.get("expired_cycle") == "MONTHLY",
        penny=row.get("ppind") is True,
        penny_text=row.get("ppind") == "true",
        underlying=bool(pid and row.get("underlying_instrument_id") == pid),
        equity=row.get("underlying_type") == "EQUITY_CALL_OPTION",
        physical=row.get("settlement_method") == "PHYSICAL",
        american=row.get("style") == "AMERICAN",
        usd=row.get("currency") == "USD",
        multiplier=hundred(row.get("multiplier")),
        one_leg=bool(leg),
        stock=leg.get("asset_type") == "EQUITY",
        leg_symbol=leg.get("symbol") == row.get("underlying_symbol"),
        leg_id=bool(pid and leg.get("instrument_id") == pid),
        shares=hundred(leg.get("amount")),
        allocation=hundred(leg.get("allocation_percentage")),
        t1=leg.get("settlement_type") == "T_1",
        delivery=leg.get("settlement_method") in EQUITY_CLEARING,
        **{
            "clearing_" + method: leg.get("settlement_method") == method
            for method in EQUITY_CLEARING
        },
        regular=leg.get("settlement_status") == "REGULAR",
    )


async def diagnose(
    http: WebullHTTP,
    stream: MQTT,
    budgets: Budgets,
    stock: str,
    category: str,
    option: str,
    samples: int,
    environment: str = "sandbox",
    verify_in_app: bool = False,
    static_check: bool = False,
    regular: bool = False,
    getenv=os.getenv,
    token_store=None,
) -> dict:
    result = {"environment": environment, "entitlements": "inferred_access_only"}
    clock = budgets.clock
    ids: dict[str, str] = {}
    option_id = None
    spot = None
    qualified = {}
    diagnostic_ids = {}

    async def stocks():
        nonlocal spot
        rows = await budgets.call(Endpoint.STOCKS, lambda: http.stocks((stock,), category))
        ids.update(snapshot_ids((stock,), rows))
        spot = Decimal(rows[0]["price"])
        result["stock_coverage"] = len(ids)
        depth = await budgets.call(Endpoint.DEPTH, lambda: http.depth(stock, category))
        now = clock.utc_now_ns()
        item = depth_observation(stock, ids[stock], depth, now)
        result["depth_age_ns"] = now - item.quote.timestamp_ns

    async def contracts():
        nonlocal option
        best = None
        observed = 0
        complete = 0
        today = market_date(clock.utc_now_ns())

        async def fetch(page):
            nonlocal best, observed, complete
            body = await budgets.call(Endpoint.CONTRACTS, lambda: http.contracts(page))
            for row in webull_page(body).rows:
                observed += 1
                if not isinstance(row, dict):
                    continue
                if all(
                    row.get(k)
                    for k in (
                        "instrument_id",
                        "underlying_instrument_id",
                        "deliverables",
                        "settlement_method",
                        "style",
                        "multiplier",
                        "expiration_date",
                        "strike_price",
                        "symbol",
                        "tradable_status",
                    )
                ):
                    complete += 1
                if option or not spot:
                    continue
                # Diagnostic query selection only. No position or trading eligibility.
                try:
                    dte = (
                        datetime.strptime(row["expiration_date"], "%Y-%m-%d").date() - today
                    ).days
                    strike = Decimal(row["strike_price"])
                    symbol = row["symbol"]
                    if (
                        row["underlying_symbol"] == stock
                        and row["status"] == "LISTING"
                        and row["option_type"] == "CALL"
                        and row["def_type"] == "STANDARD"
                        and row["root_symbol"] == stock
                        and 0 < dte <= 30
                        and row["tradable_status"] == "OC"
                        and strike.is_finite()
                        and re.fullmatch(r"[A-Z0-9.]{1,10}\d{6}C\d{8}", symbol)
                    ):
                        reviewed = row["expiration_date"] == EXPIRY.isoformat()
                        rank = (not reviewed, dte, abs(strike - spot), symbol)
                        if reviewed and (best is None or rank < best):
                            result["term_checks"] = term_checks(
                                row, ids.get(stock), clock.utc_now_ns()
                            )
                        if best is None or rank < best:
                            best = rank
                            diagnostic_ids.clear()
                            diagnostic_ids[symbol] = row.get("instrument_id")
                except (KeyError, ValueError, TypeError, InvalidOperation):
                    continue
            return body

        chain = Discovery(UniverseConfig(tickers=(stock,)), fetch)
        universe = await chain.refresh(clock.utc_now_ns())
        qualified.update(
            {
                c.option_symbol: c
                for c in universe.contracts
                if c.equity_terms and c.equity_terms.underlying_id == ids.get(stock)
            }
        )
        result["metadata_qualified"] = len(qualified)
        if not option and qualified and spot:
            option = min(qualified, key=lambda s: (abs(qualified[s].strike - spot), s))
        elif best:
            option = best[-1]
        result.update(records=observed, metadata_present=complete)
        result.update(
            pages=universe.pages, excluded=universe.rejected, duplicates=universe.duplicates
        )

    async def snapshots():
        nonlocal option_id
        if not option:
            raise ProviderError(Failure.INCOMPLETE)
        adapter = WebullReadOnlyAdapter(http)
        ages = []
        start = clock.monotonic_ns()
        for _ in range(samples):
            rows = await budgets.call(
                Endpoint.OPTIONS, lambda: adapter.get_option_snapshots([option])
            )
            (q,) = rows
            option_id = q.instrument_id
            if option in diagnostic_ids:
                result["diagnostic_identity_match"] = bool(
                    option_id and q.symbol == option and option_id == diagnostic_ids[option]
                )
            if option in qualified:
                result["qualified_identity_match"] = (
                    option == q.symbol and qualified[option].instrument_id == option_id
                )
                if not result["qualified_identity_match"]:
                    raise ProviderError(Failure.MALFORMED)
            age = clock.utc_now_ns() - q.timestamp_ns
            if age < 0 or not all((q.ask, q.bid, q.ask_size, q.bid_size)):
                raise ProviderError(Failure.MALFORMED)
            ages.append(age)
        elapsed = clock.monotonic_ns() - start
        result.update(
            option_age_ns=ages,
            sample_window_ns=elapsed,
            samples_per_second=samples * SECOND / elapsed if elapsed else None,
        )

    async def bars():
        if not option:
            raise ProviderError(Failure.INCOMPLETE)
        body = await budgets.call(Endpoint.BARS, lambda: http.history(option))
        result["bar_schema"] = history_shape(body, option, option_id)
        result.update(history_coverage(body, option, option_id))

    async def stock_history():
        if not ids.get(stock):
            raise ProviderError(Failure.INCOMPLETE)
        start = clock.utc_now_ns()
        body = await budgets.call(Endpoint.STOCK_BARS, lambda: http.stock_bars(stock, category))
        result["stock_bar_schema"] = history_shape(body, stock, ids[stock])
        result["completed_minutes"] = len(
            completed_bars(body, stock, ids[stock], start, synthetic=False)
        )

    async def mqtt():
        try:
            async with asyncio.timeout(30):
                await stream.connect()
                await stream.subscribe((stock,))
                result["subscription_ack"] = True
                item = await stream.receive()
                result["mqtt_symbol_matches"] = item.quote.symbol == stock
                result["mqtt_id_matches"] = item.provider_id == ids.get(stock)
                if item.quote.symbol != stock or item.provider_id != ids.get(stock):
                    raise ProviderError(Failure.MALFORMED)
                result["mqtt_age_ns"] = clock.utc_now_ns() - item.quote.timestamp_ns
        finally:
            if isinstance(stream, MQTT):
                result["stream_diagnostics"] = stream.diagnostics()
            await stream.close()

    try:
        if regular and not session_window(clock.utc_now_ns()):
            return {"status": "outside_validation_window"}
        await budgets.warmup()
        needs_app = await budgets.call(Endpoint.CONFIG, http.check_config)
        result["authentication"] = "config_read"
        if needs_app:
            if not verify_in_app:
                return {"status": "app_verification_required"}
            from optionsbeta.market_data.token_session import authorize_http_session
            from optionsbeta.market_data.token_store import TokenStoreError, default_token_store

            try:
                status = await authorize_http_session(
                    http,
                    budgets,
                    environment=environment,
                    getenv=getenv,
                    store=default_token_store() if token_store is None else token_store,
                    config_already_checked=True,
                )
            except TokenStoreError:
                return {"status": "token_store_unavailable"}
            except ProviderError as exc:
                if exc.kind is Failure.TIMEOUT:
                    return {"status": "verification_timeout"}
                result["authentication_http_status"] = exc.http_status
                result["authentication_category"] = exc.category
                return {"status": exc.kind.value}
            result["authentication"] = status
        if regular:
            engine = MarketRuntime(
                UniverseConfig(tickers=(stock,)),
                {stock: category},
                budgets,
                http,
                stream,
                WebullReadOnlyAdapter(http),
                synthetic=False,
                staged=True,
                shortlist=5,
            )
            try:
                result["runtime"] = await exercise(engine, stream.request_reconnect)
            except Exception as exc:
                result["runtime"] = {"status": "aborted", "failure": classify(exc).value}
            result["stream"] = engine.stream.journal.report()
            result["gates"] = pilot_gates(result["runtime"])
            result["strict_diagnostic_gates"] = result["runtime"].get("strict_diagnostic_gates")
            return result
        for name, check in (
            ("stock", stocks),
            ("chain", contracts),
            ("option", snapshots),
            ("history", bars),
            ("stock_history", stock_history),
            ("mqtt", mqtt),
        ):
            if static_check and name == "mqtt":
                continue
            try:
                await check()
                result[name] = "response_validated"
            except Exception as exc:
                result[name] = classify(exc).value
    finally:
        await http.close()
    result["requests"] = [
        dict(
            endpoint=a.endpoint.value, latency_ns=a.latency_ns, wait_ns=a.wait_ns, failure=a.failure
        )
        for a in budgets.history
    ]
    return result


def probe(
    *,
    authorized: bool = False,
    stock: str = "",
    option: str = "",
    category: str = "US_STOCK",
    samples: int = 1,
    environment: str = "sandbox",
    verify_in_app: bool = False,
    static_check: bool = False,
    regular: bool = False,
    file: Path | None = None,
    getenv=os.getenv,
) -> dict:
    if authorized is not True:
        return {"status": "disabled"}
    if (
        environment not in HOSTS
        or not re.fullmatch(r"[A-Z][A-Z.]{0,9}", stock)
        or category not in ("US_STOCK", "US_ETF")
        or option
        and not re.fullmatch(r"[A-Z0-9.]{1,10}\d{6}[CP]\d{8}", option)
        or not 1 <= samples <= 10
    ):
        return {"status": "invalid_arguments"}
    if regular and (
        static_check
        or option
        or samples != 1
        or stock != "AAPL"
        or category != "US_STOCK"
        or environment != "production"
    ):
        return {"status": "invalid_arguments"}
    if regular and not session_window(SystemClock().utc_now_ns()):
        return {"status": "outside_validation_window"}
    # The CLI owns its process. SDK logging may include response bodies and headers.
    previous = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        if file is not None:
            getenv = local_values(file).get
        budgets = Budgets(SystemClock(), environment=environment)
        http, stream = _clients(environment, stock, category, budgets, getenv)
        return asyncio.run(
            diagnose(
                http,
                stream,
                budgets,
                stock,
                category,
                option,
                samples,
                environment,
                verify_in_app,
                static_check,
                regular,
                getenv,
            )
        )
    except Exception as exc:
        return {"status": classify(exc).value}
    finally:
        logging.disable(previous)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--authorize-read", choices=HOSTS)
    parser.add_argument("--verify-in-app", action="store_true")
    parser.add_argument("--regular-session", action="store_true")
    parser.add_argument("--static-check", action="store_true")
    parser.add_argument("--local-env", action="store_true")
    parser.add_argument("--stock", default="")
    parser.add_argument("--option", default="")
    parser.add_argument("--category", default="US_STOCK")
    parser.add_argument("--samples", type=int, default=1)
    args = parser.parse_args()
    print(
        json.dumps(
            probe(
                authorized=bool(args.authorize_read),
                environment=args.authorize_read,
                verify_in_app=args.verify_in_app,
                static_check=args.static_check,
                regular=args.regular_session,
                file=Path(".env") if args.local_env else None,
                stock=args.stock,
                option=args.option,
                category=args.category,
                samples=args.samples,
            )
        )
    )


if __name__ == "__main__":
    main()
