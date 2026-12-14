"""Synthetic SDK responses only."""

import asyncio
import threading
from decimal import Decimal
from importlib.metadata import version

import pytest
from webull.core.exception.exceptions import ServerException

from optionsbeta.broker.webull_read_only import OPTIONS_SNAPSHOT_PATH
from optionsbeta.market_data.sdk import Failure, ProviderError, WebullHTTP
from optionsbeta.market_data.webull_contracts import ContractRequest


class Fake:
    status_code = 200
    closed = 0

    def __init__(self):
        self.calls = []

    def get_response(self, request):
        assert threading.current_thread() is not threading.main_thread()
        assert request.get_method() == "GET" and request.get_version() == "v3"
        assert request.get_read_timeout() == request.get_connect_timeout() == 5
        self.calls.append((request.get_action_name(), request.get_query_params()))
        return self

    def json(self, *, parse_float):
        assert parse_float is Decimal
        return []

    def close(self):
        self.closed += 1


def test_real_request_classes_off_loop_and_cleanup():
    assert version("webull-openapi-python-sdk") == "3.1.3"

    async def run():
        fake = Fake()
        http = WebullHTTP(fake)
        options = {"category": "US_OPTION", "symbols": "SIM,SIM2"}
        await http.get_json(OPTIONS_SNAPSHOT_PATH, options)
        await http.contracts(ContractRequest("SIM", "next"))
        await http.stocks(("SIM",), "US_ETF")
        await http.history("SIM")
        assert fake.calls == [
            (OPTIONS_SNAPSHOT_PATH, options),
            (
                "/trading/instruments/options/contracts/list",
                {
                    "category": "US_OPTION",
                    "underlying_symbols": "SIM",
                    "show_deliverables": "true",
                    "pagination_key": "next",
                },
            ),
            ("/market-data/stocks/snapshots/list", {"category": "US_ETF", "symbols": "SIM"}),
            (
                "/market-data/options/bars/list",
                {"category": "US_OPTION", "symbols": "SIM", "timespan": "M1", "count": "200"},
            ),
        ]
        with pytest.raises(ValueError):
            await http.get_json("/unknown", options)
        fake.status_code = 429
        with pytest.raises(ProviderError, match="throttled"):
            await http.history("SIM")
        assert fake.closed == 5
        await http.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "exc,kind",
    [
        (TimeoutError(), Failure.TIMEOUT),
        (OSError(), Failure.NETWORK),
        (ServerException("x", "sensitive", 403), Failure.DENIED),
        (ServerException("x", "sensitive", 503), Failure.UNAVAILABLE),
        (RuntimeError("sensitive"), Failure.SDK),
        (ValueError("sensitive"), Failure.MALFORMED),
    ],
)
def test_sanitized_errors(exc, kind):
    class Bad:
        def get_response(self, request):
            raise exc

    async def run():
        http = WebullHTTP(Bad())
        with pytest.raises(ProviderError) as caught:
            await http.history("SIM")
        assert caught.value.kind == kind and caught.value.__context__ is None
        await http.close()

    asyncio.run(run())


def test_cancellation_keeps_worker_bounded():
    async def run():
        loop = asyncio.get_running_loop()
        entered = asyncio.Event()
        release = threading.Event()

        class Slow(Fake):
            def get_response(self, request):
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(2)
                return self

        fake = Slow()
        http = WebullHTTP(fake, workers=1)
        job = asyncio.create_task(http.history("SIM"))
        await entered.wait()
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
        with pytest.raises(ProviderError, match="overload"):
            await http.history("SIM")
        release.set()
        await http.close()
        assert fake.closed == 1

    asyncio.run(asyncio.wait_for(run(), 3))


def test_depth_and_config_queries():
    class Config(Fake):
        def json(self, *, parse_float):
            return {"token_check_enabled": False}

    async def run():
        client = Config()
        http = WebullHTTP(client)
        await http.check_config()
        await http.depth("SIM", "US_STOCK")
        await http.close()
        assert client.calls == [
            ("/openapi/config", {}),
            (
                "/market-data/stocks/depths/list",
                {
                    "category": "US_STOCK",
                    "symbol": "SIM",
                    "depth": "1",
                    "overnight_required": "false",
                },
            ),
        ]

    asyncio.run(run())


def test_real_stream_subscription_request_without_network():
    from webull.core.retry.retry_policy import NO_RETRY_POLICY

    from optionsbeta.market_data.probe import _CheckedStream

    class SyntheticHTTP:
        def get_response(self, request):
            assert request.get_method() == "POST"
            assert request.get_action_name() == "/market-data/streaming/subscribe"
            assert request.get_body_params() == dict(
                session_id="synthetic", category="US_STOCK", symbols=["SIM"], sub_types=["QUOTE"]
            )
            return Fake()

    stream = _CheckedStream(
        "synthetic", "synthetic", "us", "synthetic", retry_policy=NO_RETRY_POLICY
    )
    stream._api_client = SyntheticHTTP()
    ack = []
    stream.on_subscribe_success = lambda *args: ack.append(True)
    stream.subscribe(["SIM"], "US_STOCK", ["QUOTE"])
    assert ack == [True]


def test_session_login_in_memory():
    class Login(Fake):
        def json(self, **kwargs):
            if len(self.calls) == 1:
                return {"status": "PENDING", "token": "synthetic"}
            return {"status": "NORMAL", "token": "synthetic"}

        def get_response(self, request):
            assert request.get_method() == "POST"
            self.calls.append(request.get_action_name())
            return self

        def set_token(self, value):
            self.verified = True

    async def run():
        client = Login()
        http = WebullHTTP(client)
        challenge = await http.verify_session()
        assert challenge and await http.verify_session(challenge) is None
        await http.close()
        assert client.verified and client.calls == ["/auth/tokens/create", "/auth/tokens/check"]

    asyncio.run(run())
