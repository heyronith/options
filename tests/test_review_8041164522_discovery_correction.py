"""HOLD 8041164522 corrections. Synthetic fixtures only; no authentication."""

from __future__ import annotations

import asyncio
import time
from decimal import Decimal
from types import SimpleNamespace

from test_candles import group
from test_discovery import page
from test_polling import Time
from test_review_8040517915_discovery_search import NOW, NOW_NS, _chain, _contract, _fees, _option_observation

from optionsbeta.activation.discovery import discover_shortlist
from optionsbeta.activation.scope import ScopeRejected
from optionsbeta.activation.search import DISCOVERY_SEARCH_BUDGET_S, DiscoverySearch
from optionsbeta.config import UniverseConfig
from optionsbeta.core.schemas import OptionQuote
from optionsbeta.execution.real_source import WebullReadOnlySource
from optionsbeta.market_data.discovery import Universe
from optionsbeta.market_data.polling import DEFAULT_POLICY
from optionsbeta.market_data.rate_limit import SECOND, Budgets
from optionsbeta.market_data.runtime import MarketRuntime, Status, capture_sample_view
from optionsbeta.market_data.state import Observation
from optionsbeta.operator import __main__ as operator_module

def _runtime(*, shortlist: int = 20) -> MarketRuntime:
    clock = Time(NOW_NS)
    budgets = Budgets(clock, environment="production", sleep=clock.sleep)
    return MarketRuntime(
        UniverseConfig(tickers=("AAPL",), max_dte=14),
        {"AAPL": "US_STOCK"},
        budgets,
        SimpleNamespace(),
        SimpleNamespace(),
        SimpleNamespace(),
        synthetic=True,
        shortlist=shortlist,
    )


def _bind_universe(runtime: MarketRuntime, contracts: tuple) -> None:
    runtime.universe = Universe(
        contracts=contracts, rejected=0, duplicates=0, pages=1, synthetic=True
    )
    runtime.search.bind_chain(contracts)
    for contract in contracts:
        runtime._known[contract.instrument_id] = contract
        runtime._by_symbol[contract.option_symbol] = contract.instrument_id
    runtime.dynamic_membership = True
    runtime.screening_cash = Decimal("50")
    runtime.screening_fees = _fees()


def _prime_source(source: WebullReadOnlySource, view) -> None:
    source._last_stream_generation = int(view.stream_generation)
    source._last_stock_generation = int(view.stock_generation)
    source._last_series_generation = int(view.state_generation)
    source._last_clock_generation = int(getattr(view, "clock_generation", 0) or 0)
    source._maybe_clear_series_on_generation(view)


def _seed_series(source: WebullReadOnlySource, instrument_id: str, admission: int, points: int = 8) -> None:
    now = NOW_NS
    rows = [
        (now - (points - index) * 60_000_000_000, now, now, Decimal("0.22"))
        for index in range(points)
    ]
    with source._series_lock:
        source._iv[instrument_id] = list(rows)
        source._premium[instrument_id] = list(rows)
        source._series_admission[instrument_id] = admission


def test_same_polled_set_promotion_bumps_membership_generation() -> None:
    contracts = _chain(40)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    first = contracts[:5]
    runtime._apply_membership(first, NOW_NS)
    generation = runtime.membership_generation
    polled = tuple(runtime.poller.contracts)
    state_generation = runtime.state.generation
    promoted = (contracts[5], *contracts[1:5])
    runtime._apply_membership(promoted, NOW_NS)
    assert runtime.membership_ids == tuple(item.instrument_id for item in promoted)
    assert runtime.membership_generation == generation + 1
    assert contracts[0].instrument_id not in runtime.member_admission
    assert runtime.member_admission[contracts[5].instrument_id] == runtime.membership_generation
    if tuple(runtime.poller.contracts) == polled:
        assert runtime.state.generation == state_generation
    source = WebullReadOnlySource(runtime=runtime, shortlist=())
    view = capture_sample_view(runtime, None, symbols=("AAPL",))
    _prime_source(source, view)
    _seed_series(source, contracts[0].instrument_id, generation)
    _seed_series(source, contracts[1].instrument_id, runtime.member_admission[contracts[1].instrument_id])
    source._maybe_clear_series_on_generation(view)
    assert contracts[0].instrument_id not in source._iv
    assert contracts[1].instrument_id in source._iv


def test_demote_probe_remove_readmit_does_not_inherit_warmup() -> None:
    contracts = _chain(24)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    original = contracts[:5]
    runtime._apply_membership(original, NOW_NS)
    member = original[0]
    admission = runtime.member_admission[member.instrument_id]
    source = WebullReadOnlySource(runtime=runtime, shortlist=())
    first = capture_sample_view(runtime, None, symbols=("AAPL",))
    _prime_source(source, first)
    _seed_series(source, member.instrument_id, admission, points=31)
    runtime._apply_membership(original[1:], NOW_NS)
    demoted = capture_sample_view(runtime, None, symbols=("AAPL",))
    source._maybe_clear_series_on_generation(demoted)
    assert member.instrument_id not in source._iv
    runtime._apply_membership(original, NOW_NS)
    readmitted = capture_sample_view(runtime, None, symbols=("AAPL",))
    source.last_view = readmitted
    source._maybe_clear_series_on_generation(readmitted)
    assert member.instrument_id not in source._iv
    assert runtime.member_admission[member.instrument_id] != admission
    status = source.warmup_status(now_ns=NOW_NS, view=readmitted)
    assert dict(status.option_points).get(member.instrument_id, 0) == 0


def test_between_capture_readmit_clears_on_admission_mismatch() -> None:
    contracts = _chain(16)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    original = contracts[:5]
    runtime._apply_membership(original, NOW_NS)
    member = original[0]
    source = WebullReadOnlySource(runtime=runtime, shortlist=())
    before = capture_sample_view(runtime, None, symbols=("AAPL",))
    _prime_source(source, before)
    _seed_series(source, member.instrument_id, runtime.member_admission[member.instrument_id], points=12)
    runtime._apply_membership(original[1:], NOW_NS)
    runtime._apply_membership(original, NOW_NS)
    after = capture_sample_view(runtime, None, symbols=("AAPL",))
    assert after.membership_ids == before.membership_ids
    assert after.membership_generation != before.membership_generation
    source._maybe_clear_series_on_generation(after)
    assert member.instrument_id not in source._iv


def test_probe_only_rotation_keeps_retained_member_and_pinned_series() -> None:
    contracts = _chain(40)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    members = contracts[:5]
    runtime.position = members[0].instrument_id
    runtime.pending_ids = (members[1].instrument_id,)
    runtime._apply_membership(members, NOW_NS)
    generation = runtime.membership_generation
    source = WebullReadOnlySource(runtime=runtime, shortlist=())
    first = capture_sample_view(runtime, members[0].instrument_id, symbols=("AAPL",))
    _prime_source(source, first)
    _seed_series(source, members[0].instrument_id, runtime.member_admission[members[0].instrument_id])
    _seed_series(source, members[2].instrument_id, runtime.member_admission[members[2].instrument_id])
    runtime.search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in runtime.poller.contracts.values()),
        received_symbols=tuple(item.option_symbol for item in runtime.poller.contracts.values()),
        usable_symbols=tuple(item.option_symbol for item in runtime.poller.contracts.values()),
        now_ns=NOW_NS,
    )
    runtime._apply_membership(members, NOW_NS)
    assert runtime.membership_generation == generation
    rotated = capture_sample_view(runtime, members[0].instrument_id, symbols=("AAPL",))
    source._maybe_clear_series_on_generation(rotated)
    assert members[0].instrument_id in source._iv
    assert members[2].instrument_id in source._iv
    runtime._apply_membership(members[1:], NOW_NS)
    pinned = capture_sample_view(runtime, members[0].instrument_id, symbols=("AAPL",))
    source._maybe_clear_series_on_generation(pinned)
    assert members[0].instrument_id in source._iv


def test_capture_epoch_detects_membership_churn_with_same_tuple() -> None:
    contracts = _chain(12)
    runtime = _runtime()
    _bind_universe(runtime, contracts)
    original = contracts[:4]
    runtime._apply_membership(original, NOW_NS)
    before = capture_sample_view(runtime, None, symbols=("AAPL",))
    runtime._apply_membership(original[1:], NOW_NS)
    runtime._apply_membership(original, NOW_NS)
    after = capture_sample_view(runtime, None, symbols=("AAPL",))
    before_epoch = (
        before.stream_generation,
        before.stock_generation,
        before.clock_generation,
        before.membership_ids,
        before.membership_generation,
        before.member_admission,
    )
    after_epoch = (
        after.stream_generation,
        after.stock_generation,
        after.clock_generation,
        after.membership_ids,
        after.membership_generation,
        after.member_admission,
    )
    assert before.membership_ids == after.membership_ids
    assert before_epoch != after_epoch


def test_unique_usable_stays_monotonic_after_later_unusable_or_stale() -> None:
    search = DiscoverySearch()
    contract = _contract("USE", "260")
    search.bind_chain((contract,))
    search.note_poll(
        requested_symbols=(contract.option_symbol,),
        received_symbols=(contract.option_symbol,),
        usable_symbols=(contract.option_symbol,),
        now_ns=NOW_NS,
        rows_received=1,
    )
    search.note_poll(
        requested_symbols=(contract.option_symbol,),
        received_symbols=(contract.option_symbol,),
        usable_symbols=(),
        now_ns=NOW_NS + 1,
        rows_received=1,
    )
    diagnostics = search.diagnostics()
    assert diagnostics["unique_ever_usable"] == 1
    assert diagnostics["unique_usable"] == 1
    assert diagnostics["latest_usable"] == 0
    assert diagnostics["rejected_or_suppressed_rows"] == 1
    runtime = SimpleNamespace(
        universe=Universe(contracts=(contract,), rejected=0, duplicates=0, pages=1, synthetic=True),
        poller=SimpleNamespace(policy=DEFAULT_POLICY),
        clock=SimpleNamespace(monotonic_ns=lambda: NOW_NS),
        config=SimpleNamespace(tickers=("AAPL",)),
        position=None,
        screening_fees=_fees(),
        search=search,
        state=SimpleNamespace(
            synthetic=True,
            latest=lambda key, *args, **kwargs: None
            if key != "AAPL"
            else _option_observation(bid="250", ask="250.10", iv=None),
        ),
        _identities={"AAPL": "AAPL"},
    )
    try:
        discover_shortlist(runtime, now_ns=NOW_NS, cash=Decimal("50"), fees=_fees())  # type: ignore[arg-type]
    except ScopeRejected:
        pass
    payload = runtime.last_search_diagnostics
    assert payload["unique_ever_usable"] == 1
    assert payload["current_snapshot"]["stale_or_evicted"] == 1
    assert payload["current_snapshot"]["fresh_observations"] == 0


def test_passing_candidates_beyond_capacity_are_not_labeled_missing_bbo() -> None:
    contracts = tuple(_contract(f"OK-{index}", str(260 + index)) for index in range(6))
    books = {"AAPL": _option_observation(bid="250", ask="250.10", iv=None)}
    for contract in contracts:
        books[contract.instrument_id] = _option_observation(bid="0.40", ask="0.45")
    search = DiscoverySearch()
    search.bind_chain(contracts)
    search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in contracts),
        received_symbols=tuple(item.option_symbol for item in contracts),
        usable_symbols=tuple(item.option_symbol for item in contracts),
        now_ns=NOW_NS,
    )
    runtime = SimpleNamespace(
        universe=Universe(contracts=contracts, rejected=0, duplicates=0, pages=1, synthetic=True),
        poller=SimpleNamespace(policy=DEFAULT_POLICY),
        clock=SimpleNamespace(monotonic_ns=lambda: NOW_NS),
        config=SimpleNamespace(tickers=("AAPL",)),
        position=None,
        screening_fees=_fees(),
        search=search,
        state=SimpleNamespace(synthetic=True, latest=lambda key, *args, **kwargs: books.get(key)),
        _identities={"AAPL": "AAPL"},
    )
    discovered = discover_shortlist(runtime, now_ns=NOW_NS, cash=Decimal("50"), fees=_fees())  # type: ignore[arg-type]
    diagnostics = runtime.last_search_diagnostics
    assert discovered.screened is True
    assert len(discovered.shortlist) == 5
    assert diagnostics["passed"] == 6
    assert diagnostics["selected"] == 5
    assert diagnostics["eligible_not_selected"] == 1
    assert diagnostics["exclusive_screen_reasons"]["eligible_not_selected"] == 1
    assert diagnostics["exclusive_screen_reasons"].get("missing_two_sided_bbo", 0) == 0


def test_rejected_batch_is_not_counted_as_absent_or_raw_coverage() -> None:
    search = DiscoverySearch()
    contracts = _chain(2)
    search.bind_chain(contracts)
    search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in contracts),
        received_symbols=(),
        usable_symbols=(),
        now_ns=NOW_NS,
        rows_received=0,
        batch_rejected=True,
    )
    diagnostics = search.diagnostics()
    assert diagnostics["rejected_batches"] == 1
    assert diagnostics["absent_rows"] == 0
    assert diagnostics["rejected_or_suppressed_rows"] == 2
    assert diagnostics["normalized_adapter_rows"] == 0
    assert "not raw HTTP rows" in str(diagnostics["row_coverage_note"])


def test_missing_underlying_and_partial_rows_and_epoch_reset() -> None:
    search = DiscoverySearch()
    contracts = _chain(3)
    search.bind_chain(contracts)
    search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in contracts),
        received_symbols=(contracts[0].option_symbol,),
        usable_symbols=(contracts[0].option_symbol,),
        now_ns=NOW_NS,
        rows_received=1,
    )
    assert search.diagnostics()["absent_rows"] == 2
    runtime = SimpleNamespace(
        universe=Universe(contracts=contracts, rejected=0, duplicates=0, pages=1, synthetic=True),
        poller=SimpleNamespace(policy=DEFAULT_POLICY),
        clock=SimpleNamespace(monotonic_ns=lambda: NOW_NS),
        config=SimpleNamespace(tickers=("AAPL",)),
        position=None,
        screening_fees=_fees(),
        search=search,
        state=SimpleNamespace(synthetic=True, latest=lambda *args, **kwargs: None),
        _identities={"AAPL": "AAPL"},
    )
    try:
        discover_shortlist(runtime, now_ns=NOW_NS, cash=Decimal("50"), fees=_fees())  # type: ignore[arg-type]
        raise AssertionError("missing underlying must abstain")
    except ScopeRejected as exc:
        assert "underlying observation unavailable" in str(exc)
    replacement = tuple(_contract(f"NEW-{index}", str(210 + index)) for index in range(3))
    search.bind_chain(replacement)
    diagnostics = search.diagnostics()
    assert diagnostics["unique_attempted"] == 0
    assert diagnostics["unique_ever_usable"] == 0
    assert diagnostics["absent_rows"] == 0
    assert diagnostics["not_yet_queried"] == 3
    for _ in range(700):
        search.note_poll(
            requested_symbols=(replacement[0].option_symbol,),
            received_symbols=(replacement[0].option_symbol,),
            now_ns=NOW_NS,
            service_ns=1,
        )
    assert len(search.service_ns) == 640


def test_owner_loop_aggregates_include_capture_epoch_and_ignore_stale_cache() -> None:
    runtime = _runtime()
    contracts = _chain(4)
    _bind_universe(runtime, contracts)
    runtime.last_search_diagnostics = {
        "search_version": "stale",
        "chain_epoch": ("OLD",),
        "unique_attempted": 99,
    }
    snapshot = runtime.discovery_aggregates()
    assert snapshot["capture_ns"] == NOW_NS
    assert snapshot["chain_epoch"] == runtime.search.epoch
    assert snapshot["search"]["chain_epoch"] == runtime.search.epoch
    assert snapshot["search"].get("unique_attempted") != 99
    aggregates = operator_module._discovery_aggregates(
        runtime,
        attempts=1,
        elapsed_s=1.0,
        last={"outcome": "waiting"},
        owner_snapshot=snapshot,
    )
    assert aggregates["capture_ns"] == NOW_NS
    assert aggregates["chain_epoch"] == runtime.search.epoch
    assert aggregates["search"]["unique_attempted"] != 99


class AaplFeed:
    def __init__(self, contracts: tuple, *, cheap: bool, service_s: float = 0.01):
        self.t = Time(NOW_NS)
        self.inbox = asyncio.Queue(maxsize=32)
        self.acks = asyncio.Queue(maxsize=4)
        self.subscriptions = self.closed = 0
        self.http_closed = False
        self.contracts = {item.option_symbol: item for item in contracts}
        self.rows = tuple(item.model_dump() for item in contracts)
        self.cheap = cheap
        self.service_s = service_s
        self.option_calls: list[tuple[str, ...]] = []
        self.poll_entered = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()

    async def connect(self):
        self.inbox = asyncio.Queue(maxsize=32)

    async def subscribe(self, symbols):
        self.subscriptions += 1
        self.acks.put_nowait(self.subscriptions)

    async def receive(self):
        value = await self.inbox.get()
        if isinstance(value, Exception):
            raise value
        return value

    def push(self):
        now = self.t.utc_now_ns()
        self.inbox.put_nowait(
            Observation(
                __import__("conftest").synthetic(
                    "AAPL", now, bid="250", ask="250.05", bid_size=10, ask_size=10
                ),
                now,
                "synthetic",
                "AAPL",
            )
        )

    async def stocks(self, symbols, category):
        return [dict(symbol="AAPL", price="250", instrument_id="AAPL")]

    async def depth(self, symbol, category):
        return dict(
            symbol="AAPL",
            instrument_id="AAPL",
            quote_time=str(self.t.utc_now_ns() // 1_000_000),
            bids=[dict(price="250", size="10")],
            asks=[dict(price="250.05", size="10")],
        )

    async def contracts_page(self, request):
        return page(*self.rows)

    async def get_option_snapshots(self, symbols):
        self.option_calls.append(tuple(symbols))
        self.poll_entered.set()
        await self.release.wait()
        if self.service_s:
            await self.t.sleep(self.service_s)
        now = self.t.utc_now_ns()
        rows = []
        for symbol in symbols:
            contract = self.contracts[symbol]
            bid, ask = ("0.40", "0.45") if self.cheap else ("1.20", "1.25")
            rows.append(
                OptionQuote(
                    instrument_id=contract.instrument_id,
                    symbol=symbol,
                    timestamp_ns=now,
                    bid=bid,
                    ask=ask,
                    bid_size=10,
                    ask_size=10,
                    implied_volatility="0.22",
                    data_quality="synthetic",
                )
            )
        return tuple(rows)

    async def close(self):
        self.closed += 1


class AaplHTTP:
    def __init__(self, feed: AaplFeed):
        self.feed = feed
        self.contracts, self.depth, self.stocks = feed.contracts_page, feed.depth, feed.stocks

    async def stock_bars(self, symbol, category):
        return group(symbol, (self.feed.t.utc_now_ns() - NOW_NS) // (60 * SECOND) + 31)

    async def close(self):
        self.feed.http_closed = True


def _aapl_runtime(feed: AaplFeed) -> MarketRuntime:
    budgets = Budgets(feed.t, environment="production", sleep=feed.t.sleep)
    engine = MarketRuntime(
        UniverseConfig(tickers=("AAPL",), max_dte=14),
        {"AAPL": "US_STOCK"},
        budgets,
        AaplHTTP(feed),
        feed,
        feed,
        synthetic=True,
        shortlist=20,
    )
    engine.screening_cash = Decimal("50")
    engine.screening_fees = _fees()
    return engine


def _runtime_ready(engine: MarketRuntime) -> bool:
    return (
        engine.universe is not None
        and engine.stream.ready
        and engine.transport_status in {Status.READY, Status.DEGRADED}
    )


async def _until(engine: MarketRuntime, predicate, *, timeout_s: float = 20.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("runtime condition was not reached")
        engine.changed.clear()
        try:
            await asyncio.wait_for(engine.changed.wait(), timeout=0.5)
        except TimeoutError:
            continue


async def _pump(feed: AaplFeed, engine: MarketRuntime) -> None:
    while engine._phase != Status.STOPPED:
        try:
            feed.push()
        except asyncio.QueueFull:
            pass
        # Yield without racing ReplayClock; poller/budget sleeps own simulated time.
        await asyncio.sleep(0.01)


def test_production_runtime_covers_484_and_records_search_cpu() -> None:
    async def run() -> dict[str, object]:
        contracts = _chain(484)
        search = DiscoverySearch()
        search.bind_chain(contracts)
        started = time.perf_counter()
        search.rank(
            spot_bid=Decimal("250"),
            spot_ask=Decimal("250.05"),
            cash=Decimal("50"),
            fees=_fees(),
        )
        search.select_probes(reserved_ids=(), limit=20)
        cpu_s = time.perf_counter() - started
        feed = AaplFeed(contracts, cheap=False, service_s=0.01)
        engine = _aapl_runtime(feed)
        task = asyncio.create_task(engine.run())
        pump = None
        try:
            assert await feed.acks.get() == 1
            feed.push()
            await _until(engine, lambda: _runtime_ready(engine))
            engine.enable_dynamic_membership()
            pump = asyncio.create_task(_pump(feed, engine))
            search_started = engine.universe_ready_mono_ns or engine.clock.monotonic_ns()
            await _until(
                engine,
                lambda: engine.search.unique_attempted == 484,
                timeout_s=40.0,
            )
            elapsed_s = (engine.clock.monotonic_ns() - search_started) / SECOND
            assert elapsed_s <= DISCOVERY_SEARCH_BUDGET_S
            assert engine.search.unique_returned == 484
            assert all(len(call) <= 20 for call in feed.option_calls)
            assert engine.budgets.waits >= 0
            try:
                discover_shortlist(
                    engine,
                    now_ns=engine.clock.utc_now_ns(),
                    now_mono_ns=engine.clock.monotonic_ns(),
                    cash=Decimal("50"),
                    fees=_fees(),
                )
                raise AssertionError("zero eligible membership must abstain")
            except ScopeRejected as exc:
                assert "admitted zero" in str(exc)
            snapshot = engine.discovery_aggregates()
            return {
                "cpu_s": cpu_s,
                "elapsed_s": elapsed_s,
                "polls": len(feed.option_calls),
                "waits": engine.budgets.waits,
                "snapshot": snapshot,
            }
        finally:
            if pump is not None:
                pump.cancel()
            engine.stop()
            await task

    result = asyncio.run(asyncio.wait_for(run(), 60))
    assert result["cpu_s"] < 2.0
    assert result["snapshot"]["chain_contracts"] == 484
    assert result["snapshot"]["search"]["first_pass_complete"] is True
    assert "normalized adapter rows" in str(result["snapshot"]["row_coverage_note"]).lower()
    assert result["polls"] >= 25


def test_production_runtime_early_stop_and_held_pending_priority() -> None:
    async def run() -> None:
        contracts = _chain(484)
        feed = AaplFeed(contracts, cheap=True, service_s=0.01)
        engine = _aapl_runtime(feed)
        engine.pending_ids = (contracts[0].instrument_id,)
        task = asyncio.create_task(engine.run())
        pump = None
        try:
            assert await feed.acks.get() == 1
            feed.push()
            await _until(engine, lambda: _runtime_ready(engine))
            engine.monitor(contracts[1].instrument_id)
            engine.enable_dynamic_membership()
            pump = asyncio.create_task(_pump(feed, engine))
            await _until(
                engine,
                lambda: engine.search.unique_attempted >= 1 and bool(engine.membership_ids),
                timeout_s=30.0,
            )
            discovered = discover_shortlist(
                engine,
                now_ns=engine.clock.utc_now_ns(),
                now_mono_ns=engine.clock.monotonic_ns(),
                cash=Decimal("50"),
                fees=_fees(),
            )
            assert discovered.screened is True
            assert 1 <= len(discovered.shortlist) <= 5
            assert engine.search.unique_attempted < 484
            polled = {contract.instrument_id for contract in engine.poller.contracts.values()}
            assert contracts[1].instrument_id in polled
            assert contracts[0].instrument_id in polled
            assert len(engine.poller.contracts) <= 20
        finally:
            if pump is not None:
                pump.cancel()
            engine.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 40))


def test_in_flight_same_set_promotion_does_not_obsolete_poll() -> None:
    async def run() -> None:
        contracts = _chain(40)
        feed = AaplFeed(contracts, cheap=True, service_s=0.0)
        feed.release.clear()
        engine = _aapl_runtime(feed)
        task = asyncio.create_task(engine.run())
        pump = None
        try:
            assert await feed.acks.get() == 1
            feed.push()
            await _until(engine, lambda: _runtime_ready(engine))
            engine.enable_dynamic_membership()
            pump = asyncio.create_task(_pump(feed, engine))
            await feed.poll_entered.wait()
            before = engine.membership_ids
            probes = tuple(engine._probe_ids)
            if before and probes:
                promoted = (probes[0], *before[1:])
                engine._apply_membership(
                    tuple(engine._known[item] for item in promoted),
                    engine.clock.utc_now_ns(),
                )
            feed.release.set()
            await _until(engine, lambda: len(engine.poller.history) >= 1)
            assert engine.poller.history[0].failure != "obsolete"
        finally:
            if pump is not None:
                pump.cancel()
            engine.stop()
            await task

    asyncio.run(asyncio.wait_for(run(), 30))
