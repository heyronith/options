"""Session-aware underlying M1 context bootstrap. Synthetic bars only; never Webull observations."""

from __future__ import annotations

import asyncio
import threading
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from forecast_support import synthetic_candles, synthetic_request, synthetic_series
from test_polling import Time

from optionsbeta.activation.warmup import (
    WarmupState,
    same_session_bar_count,
    session_aware_bar_count,
    warmup_diagnostics,
)
from optionsbeta.core.schemas import Candle, DataQuality
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.forecast_types import FrozenCandle
from optionsbeta.intelligence.leakage import reject_leaky_request
from optionsbeta.market_data.candles import (
    HISTORICAL_BOOTSTRAP,
    LIVE,
    BarGap,
    CandleIngestor,
    completed_bars,
    completed_historical_bars,
)
from optionsbeta.market_data.rate_limit import Budgets
from optionsbeta.market_data.sdk import Failure
from optionsbeta.market_data.sessions import (
    MINUTE,
    SECOND,
    instant,
    last_rth_minute_end,
    m1_follows,
    next_regular_session,
    previous_regular_session,
    regular_session,
)
from optionsbeta.market_data.state import CandleObservation, MarketState

D16, D17, D18 = date(2026, 12, 16), date(2026, 12, 17), date(2026, 12, 18)
D21, D23, D24, D28 = date(2026, 12, 21), date(2026, 12, 23), date(2026, 12, 24), date(2026, 12, 28)
SHORTLIST = ("C1", "C2", "C3", "C4")


def _session(day: date):
    session = regular_session(day)
    assert session is not None
    return session


def starts(day: date, count: int | None = None, *, head: bool = False) -> list[int]:
    session = _session(day)
    every = [session.open_ns + index * MINUTE for index in range((session.close_ns - session.open_ns) // MINUTE)]
    if count is None:
        return every
    return every[:count] if head else every[-count:]


def body(stamps: list[int], *, symbol: str = "SIM", pid: str = "stock") -> list[dict]:
    return [
        dict(
            symbol=symbol,
            instrument_id=pid,
            result=[
                dict(
                    time=datetime.fromtimestamp(start // SECOND, timezone.utc).isoformat(),
                    open="1",
                    high="3",
                    low="0.8",
                    close="2",
                    volume="50",
                )
                for start in stamps
            ],
        )
    ]


# Calendar helpers


def test_overnight_weekend_and_early_close_boundaries() -> None:
    assert m1_follows(_session(D17).close_ns, _session(D18).open_ns)
    assert m1_follows(_session(D18).close_ns, _session(D21).open_ns)
    assert m1_follows(_session(D24).close_ns, _session(D28).open_ns)
    assert not m1_follows(_session(D17).close_ns - MINUTE, _session(D18).open_ns)
    assert not m1_follows(_session(D17).close_ns, _session(D18).open_ns + MINUTE)
    assert not m1_follows(_session(D16).close_ns, _session(D18).open_ns), "a skipped session is a gap"
    assert next_regular_session(D24).day == D28 and previous_regular_session(D28).day == D24
    assert last_rth_minute_end(instant(D18, 8, 0)) == _session(D17).close_ns
    assert last_rth_minute_end(instant(D18, 9, 30) + 30 * SECOND) == _session(D17).close_ns
    assert last_rth_minute_end(instant(D18, 10, 0) + 30 * SECOND) == instant(D18, 10, 0)
    assert last_rth_minute_end(instant(D18, 17, 0)) == _session(D18).close_ns


# Multi-session parsing


def test_historical_parse_keeps_prior_sessions_and_accepts_overnight_gap() -> None:
    cutoff = instant(D18, 9, 32) + 1
    stamps = starts(D17, 387) + starts(D18, 3, head=True)
    bars = completed_historical_bars(body(stamps), "SIM", "stock", cutoff, synthetic=True)
    assert len(bars) == 389, "the in-flight 9:32 minute is excluded, prior-session rows are kept"
    assert bars[386].end_ns == _session(D17).close_ns and bars[387].start_ns == _session(D18).open_ns
    # Today-only parser still drops prior-session rows.
    assert len(completed_bars(body(stamps), "SIM", "stock", cutoff, synthetic=True)) == 2
    two_sessions = starts(D16, 100) + starts(D17, 290, head=True)
    assert len(completed_historical_bars(body(two_sessions), "SIM", "stock", instant(D17, 15, 0), synthetic=True)) == 390


def test_historical_parse_rejects_missing_minutes_and_non_rth() -> None:
    cutoff = instant(D18, 8, 0)
    full = starts(D17)
    with pytest.raises(BarGap):
        completed_historical_bars(body(full[:100] + full[101:]), "SIM", "stock", cutoff, synthetic=True)
    with pytest.raises(BarGap):
        completed_historical_bars(body(starts(D16, 10) + full[1:300]), "SIM", "stock", cutoff, synthetic=True)
    with pytest.raises(BarGap):
        completed_historical_bars(body(starts(D16, 10) + full[-200:-1]), "SIM", "stock", cutoff, synthetic=True)
    with pytest.raises(ValueError, match="non-regular"):
        completed_historical_bars(body(full[-10:] + [_session(D17).close_ns]), "SIM", "stock", cutoff, synthetic=True)
    with pytest.raises(ValueError, match="non-regular"):
        completed_historical_bars(body([_session(D17).open_ns - MINUTE] + full[:10]), "SIM", "stock", cutoff, synthetic=True)
    with pytest.raises(ValueError, match="future"):
        completed_historical_bars(body(full[-10:] + [_session(D18).open_ns]), "SIM", "stock", cutoff, synthetic=True)


# Ingestor bootstrap and live append


class _Bars:
    def __init__(self, clock: Time, stamps: list[int]) -> None:
        self.clock, self.rows, self.calls = clock, body(stamps), 0

    async def stock_bars(self, symbol, category):
        self.calls += 1
        self.clock.advance(1)
        return self.rows


async def _ingestor(now: int, stamps: list[int], *, capacity: int = 256):
    """Warmed budgets with the replay clock pinned at ``now`` afterwards."""
    clock = Time(now - 5 * MINUTE)
    budgets = Budgets(clock, sleep=clock.sleep)
    state = MarketState(max_instruments=1, candles_per_instrument=capacity, synthetic=True)
    state.replace(("SIM",), ())
    query = _Bars(clock, stamps)
    await budgets.warmup()
    assert clock.utc_now_ns() <= now
    clock.advance_to(now)
    return clock, budgets, state, query, CandleIngestor(query, budgets, state)


def test_pre_open_bootstrap_serves_256_bars_then_live_refresh_spans_sessions() -> None:
    async def run():
        clock, budgets, state, query, ingest = await _ingestor(instant(D18, 8, 0), starts(D17))
        report = await ingest.bootstrap_context("SIM", "US_STOCK", "stock", context_bars=256)
        assert report.failure is None and report.source == HISTORICAL_BOOTSTRAP
        assert (report.expected, report.received, report.context, report.prior_session) == (256, 256, 256, 256)
        history = state.bar_history("SIM", clock.utc_now_ns())
        assert len(history) == 256 and history[-1].candle.end_ns == _session(D17).close_ns
        assert {item.session_date for item in history} == {D17}
        boot_receipt = history[-1].received_ns
        ends = [item.candle.end_ns for item in history]
        assert session_aware_bar_count(ends, now_ns=clock.utc_now_ns()) == 256
        assert same_session_bar_count(ends, now_ns=clock.utc_now_ns()) == 0

        clock.advance_to(instant(D18, 9, 32) + SECOND)
        query.rows = body(starts(D17, 388) + starts(D18, 2, head=True))
        live = await ingest.refresh("SIM", "US_STOCK", "stock")
        assert live.failure is None and live.source == LIVE
        assert (live.expected, live.received, live.context, live.prior_session) == (2, 2, 256, 254)
        history = state.bar_history("SIM", clock.utc_now_ns())
        assert len(history) == 256 and history[-1].candle.end_ns == instant(D18, 9, 32)
        assert history[-3].candle.end_ns == _session(D17).close_ns
        assert history[-3].received_ns == boot_receipt, "verified bootstrap bars are not re-stamped"
        ends = [item.candle.end_ns for item in history]
        assert session_aware_bar_count(ends, now_ns=clock.utc_now_ns()) == 256
        assert same_session_bar_count(ends, now_ns=clock.utc_now_ns()) == 2

    asyncio.run(run())


@pytest.mark.parametrize(
    ("now", "stamps"),
    [
        (instant(D21, 8, 0), starts(D18)),
        (instant(D28, 8, 0), starts(D23, 180) + starts(D24)),
    ],
)
def test_bootstrap_across_weekend_and_early_close(now: int, stamps: list[int]) -> None:
    async def run():
        clock, budgets, state, _query, ingest = await _ingestor(now, stamps)
        report = await ingest.bootstrap_context("SIM", "US_STOCK", "stock")
        assert report.failure is None and report.received == 256
        assert len(state.bar_history("SIM", clock.utc_now_ns())) == 256

    asyncio.run(run())


@pytest.mark.parametrize(
    ("stamps", "failure"),
    [
        (starts(D17)[:200] + starts(D17)[201:], Failure.INCOMPLETE),  # missing minute
        (starts(D17, 200), Failure.INCOMPLETE),  # fewer than context bars
        (starts(D16), Failure.INCOMPLETE),  # stale: prior session tail is missing
        (starts(D17)[:-1], Failure.INCOMPLETE),  # stale: prior close bar missing
        (starts(D17, 300) + [_session(D17).close_ns], Failure.MALFORMED),  # non-RTH row
    ],
)
def test_bootstrap_fails_closed_and_never_fills(stamps: list[int], failure: Failure) -> None:
    async def run():
        clock, budgets, state, _query, ingest = await _ingestor(instant(D18, 8, 0), stamps)
        report = await ingest.bootstrap_context("SIM", "US_STOCK", "stock")
        assert report.failure == failure
        assert not state.bar_history("SIM", clock.utc_now_ns())

    asyncio.run(run())


def test_in_session_bootstrap_requires_complete_today() -> None:
    async def run():
        now = instant(D18, 10, 0) + SECOND
        today = starts(D18, 30, head=True)
        clock, budgets, state, query, ingest = await _ingestor(now, starts(D17, 360) + today)
        report = await ingest.bootstrap_context("SIM", "US_STOCK", "stock")
        assert report.failure is None and report.prior_session == 226
        state.clear_candles("SIM")
        query.rows = body(starts(D17, 360) + today[:-1])
        assert (await ingest.bootstrap_context("SIM", "US_STOCK", "stock")).failure == Failure.INCOMPLETE

    asyncio.run(run())


def test_live_refresh_rejects_missing_prior_session_minute() -> None:
    async def run():
        now = instant(D18, 9, 32) + SECOND
        prior = starts(D17, 388)
        clock, budgets, state, _query, ingest = await _ingestor(now, prior[:50] + prior[51:] + starts(D18, 2, head=True))
        report = await ingest.refresh("SIM", "US_STOCK", "stock")
        assert report.failure == Failure.INCOMPLETE and (report.expected, report.received) == (2, 2)
        assert not state.bar_history("SIM", clock.utc_now_ns())

    asyncio.run(run())


# Runtime bootstrap


def test_runtime_bootstrap_serves_pre_open_context_and_reseeds_after_invalidation() -> None:
    from test_runtime import HTTP, Feed

    from optionsbeta.config import UniverseConfig
    from optionsbeta.market_data.runtime import MarketRuntime

    async def run():
        feed = Feed()
        feed.t = Time(instant(D18, 8, 0))
        calls = []

        class Bars(HTTP):
            async def stock_bars(self, symbol, category):
                calls.append(symbol)
                feed.t.advance(1)
                return body(starts(D17))

        budgets = Budgets(feed.t, environment="production", sleep=feed.t.sleep)
        engine = MarketRuntime(
            UniverseConfig(tickers=("SIM",)),
            {"SIM": "US_STOCK"},
            budgets,
            Bars(feed),
            feed,
            feed,
            synthetic=True,
            shortlist=1,
        )
        await budgets.warmup()
        assert not engine.stream.ready
        report = await engine.bootstrap_underlying_context("SIM")
        assert report.failure is None and report.source == HISTORICAL_BOOTSTRAP
        tail = engine.candles("SIM")
        assert len(tail) == 256 and tail[-1].candle.end_ns == _session(D17).close_ns
        assert await engine.bootstrap_underlying_context("SIM") is report and len(calls) == 1
        engine._invalidate()
        assert not engine.candles("SIM") and not engine.bar_coverage
        with pytest.raises(ValueError):
            await engine.bootstrap_underlying_context("OTHER")

    asyncio.run(run())


# Leakage fence


def _segment(day: date, count: int, *, head: bool = False) -> tuple[FrozenCandle, ...]:
    first = starts(day, count, head=head)[0]
    return synthetic_candles(count=count, start_ns=first)


def _request(candles: tuple[FrozenCandle, ...], cutoff: int, *, series_count: int = 32):
    base = synthetic_request(count=32)
    last = candles[-1].candle.end_ns
    iv = synthetic_series(
        instrument_id="SIM-OPT",
        contract_id="SIM-OPT",
        count=series_count,
        start_ns=last - series_count * MINUTE,
        start_value=Decimal("0.25"),
        step=Decimal("0.001"),
    )
    return base.model_copy(
        update={
            "candles": candles,
            "cutoff_ns": cutoff,
            "iv_series": iv,
            "premium_series": (),
            "option_expiration_ns": _session(D18).close_ns,
        }
    )


def test_leakage_accepts_overnight_gap_and_rejects_missing_minutes() -> None:
    prior, today = _segment(D17, 216), _segment(D18, 40, head=True)
    cutoff = instant(D18, 10, 10) + 15 * SECOND
    reject_leaky_request(_request(prior + today, cutoff), min_context_bars=32)
    bad = [
        prior[:100] + prior[101:] + today,  # missing prior-session minute
        prior[:-1] + today,  # prior close bar missing
        prior + today[1:],  # today's open bar missing
        _segment(D16, 216) + today,  # skipped regular session
        today[:20] + today[21:],  # missing today minute
    ]
    for candles in bad:
        with pytest.raises(ForecastRejected, match="gap"):
            reject_leaky_request(_request(candles, cutoff, series_count=19), min_context_bars=16)


def test_leakage_rejects_non_rth_and_stale_prior_session_tail() -> None:
    today = _segment(D18, 40, head=True)
    early = today[0].candle.model_copy(
        update={"start_ns": today[0].candle.start_ns - MINUTE, "end_ns": today[0].candle.start_ns}
    )
    pre_open = (FrozenCandle(candle=early, received_ns=early.end_ns, available_ns=early.end_ns, generation=1),)
    cutoff = instant(D18, 10, 10) + 15 * SECOND
    with pytest.raises(ForecastRejected, match="verified regular session"):
        reject_leaky_request(_request(pre_open + today, cutoff), min_context_bars=32)
    prior = _segment(D17, 256)
    stale = _request(prior, instant(D18, 10, 0)).model_copy(update={"iv_series": (), "contract_id": None})
    with pytest.raises(ForecastRejected, match="latest candle is outside the cutoff session"):
        reject_leaky_request(stale, min_context_bars=32)


def test_option_series_still_require_same_session_live_alignment() -> None:
    prior, today = _segment(D17, 216), _segment(D18, 40, head=True)
    cutoff = instant(D18, 10, 10) + 15 * SECOND
    with pytest.raises(ForecastRejected, match="outside the cutoff session"):
        reject_leaky_request(_request(prior + today, cutoff, series_count=41), min_context_bars=32)
    short_today = _segment(D18, 20, head=True)
    with pytest.raises(ForecastRejected, match="insufficient option context"):
        reject_leaky_request(
            _request(prior + short_today, instant(D18, 9, 50) + SECOND, series_count=20), min_context_bars=32
        )
    misaligned = _request(prior + today, cutoff)
    shifted = tuple(
        point.model_copy(update={"timestamp_ns": point.timestamp_ns - MINUTE, "available_ns": point.available_ns - MINUTE})
        for point in misaligned.iv_series
    )
    with pytest.raises(ForecastRejected, match="aligned|stale"):
        reject_leaky_request(misaligned.model_copy(update={"iv_series": shifted}), min_context_bars=32)


# Warmup


def test_session_aware_bar_count_spans_overnight_and_stops_at_gaps() -> None:
    now = instant(D18, 10, 10) + 30 * SECOND
    prior = [start + MINUTE for start in starts(D17, 300)]
    today = [start + MINUTE for start in starts(D18, 40, head=True)]
    assert session_aware_bar_count(prior + today, now_ns=now) == 340
    assert same_session_bar_count(prior + today, now_ns=now) == 40
    assert session_aware_bar_count(prior[:-1] + today, now_ns=now) == 40
    assert session_aware_bar_count(prior + today[:10] + today[11:], now_ns=now) == 29
    assert session_aware_bar_count(prior + today, now_ns=now + 2 * MINUTE) == 0, "stale tail"
    assert session_aware_bar_count(prior, now_ns=instant(D18, 8, 0)) == 300
    assert session_aware_bar_count(prior[:-1], now_ns=instant(D18, 8, 0)) == 0


def test_warmup_states_with_historical_underlying() -> None:
    session = _session(D18)
    full = {item: 32 for item in SHORTLIST}
    assert WarmupState.COLD is WarmupState.STARTING
    assert WarmupState.INGESTING is WarmupState.WARMING_UP is WarmupState.CONTEXT_PARTIAL
    cold = warmup_diagnostics(now_ns=instant(D18, 8, 0), underlying_bars=0, option_points={}, shortlist=SHORTLIST)
    assert cold.state is WarmupState.STARTING
    pre_open = warmup_diagnostics(
        now_ns=instant(D18, 8, 0),
        underlying_bars=256,
        option_points={},
        shortlist=SHORTLIST,
        underlying_source=HISTORICAL_BOOTSTRAP,
    )
    assert pre_open.state is WarmupState.WARMING_UP
    assert pre_open.earliest_ready_utc_ns == session.open_ns + 32 * MINUTE
    assert pre_open.dump()["underlying_source"] == HISTORICAL_BOOTSTRAP
    assert any("pre-open" in reason for reason in pre_open.reasons)
    early = warmup_diagnostics(
        now_ns=session.open_ns + 10 * MINUTE + SECOND,
        underlying_bars=256,
        option_points={item: 10 for item in SHORTLIST},
        shortlist=SHORTLIST,
        underlying_source=HISTORICAL_BOOTSTRAP,
    )
    assert early.state is WarmupState.WARMING_UP
    assert early.earliest_ready_utc_ns == session.open_ns + 32 * MINUTE
    ready = warmup_diagnostics(
        now_ns=session.open_ns + 32 * MINUTE + SECOND, underlying_bars=256, option_points=full, shortlist=SHORTLIST
    )
    assert ready.ready
    late = warmup_diagnostics(
        now_ns=instant(D18, 15, 45), underlying_bars=256, option_points={}, shortlist=SHORTLIST
    )
    assert late.state is WarmupState.SESSION_INSUFFICIENT
    weekend = warmup_diagnostics(
        now_ns=instant(date(2026, 12, 19), 10, 0), underlying_bars=256, option_points=full, shortlist=SHORTLIST
    )
    assert weekend.state is WarmupState.SESSION_INSUFFICIENT
    with pytest.raises(ValueError):
        warmup_diagnostics(
            now_ns=instant(D18, 8, 0), underlying_bars=0, option_points={}, shortlist=SHORTLIST, underlying_source="x"
        )


# Source wiring


def _observation(start: int) -> CandleObservation:
    candle = Candle(
        instrument_id="AAPL",
        start_ns=start,
        end_ns=start + MINUTE,
        open=Decimal("100"),
        high=Decimal("100"),
        low=Decimal("100"),
        close=Decimal("100"),
        volume=Decimal("1"),
        is_complete=True,
        data_quality=DataQuality.COMPLETE_FIELDS,
    )
    return CandleObservation(candle, start + MINUTE, start + MINUTE, "gated-test-double", "aapl", D17, 1)


def test_source_warmup_status_reports_historical_bootstrap_aggregates() -> None:
    from optionsbeta.execution.real_source import WebullReadOnlySource
    from optionsbeta.market_data.runtime import SampleView

    now = instant(D18, 8, 0)
    view = SampleView(
        coverage=SimpleNamespace(cutoff_ns=now),  # type: ignore[arg-type]
        candle_tails=(("AAPL", tuple(_observation(start) for start in starts(D17, 256))),),
        state_generation=1,
        stream_generation=1,
        revision=1,
        stock_generation=1,
        synthetic=False,
        position=None,
    )
    source = WebullReadOnlySource(shortlist=SHORTLIST)
    source.last_view = view
    status = source.warmup_status(now_ns=now)
    assert status.underlying_bars == 256 and status.underlying_source == HISTORICAL_BOOTSTRAP
    assert status.state is WarmupState.WARMING_UP
    assert dict(status.option_points) == {item: 0 for item in SHORTLIST}


def test_warmup_status_empty_atomic_tail_is_unknown_not_store_peek() -> None:
    """Off-thread store peeks are forbidden; empty atomic tail is UNKNOWN/WARMING."""
    from optionsbeta.execution.real_source import WebullReadOnlySource
    from optionsbeta.market_data.runtime import SampleView

    now = instant(D18, 8, 0)
    empty_view = SampleView(
        coverage=SimpleNamespace(cutoff_ns=now),  # type: ignore[arg-type]
        candle_tails=(),
        state_generation=1,
        stream_generation=1,
        revision=1,
        stock_generation=1,
        synthetic=False,
        position=None,
    )
    source = WebullReadOnlySource(shortlist=SHORTLIST)
    source.last_view = empty_view
    status = source.warmup_status(now_ns=now)
    assert status.underlying_known is False
    assert status.underlying_bars == 0
    assert status.state is not WarmupState.SESSION_INSUFFICIENT
    assert dict(status.option_points) == {item: 0 for item in SHORTLIST}


def test_warmup_status_uses_atomic_view_candle_tails() -> None:
    """Coherent SampleView tails remain the only admitted underlying source."""
    from optionsbeta.execution.real_source import WebullReadOnlySource
    from optionsbeta.market_data.runtime import SampleView

    now = instant(D18, 8, 0)
    view = SampleView(
        coverage=SimpleNamespace(cutoff_ns=now),  # type: ignore[arg-type]
        candle_tails=(("AAPL", tuple(_observation(start) for start in starts(D17, 256))),),
        state_generation=1,
        stream_generation=1,
        revision=1,
        stock_generation=1,
        synthetic=False,
        position=None,
    )
    source = WebullReadOnlySource(shortlist=SHORTLIST)
    source.last_view = view
    status = source.warmup_status(now_ns=now)
    assert status.underlying_bars == 256
    assert status.underlying_known is True
    assert status.state is not WarmupState.SESSION_INSUFFICIENT


def test_source_bootstrap_runs_on_runtime_loop() -> None:
    from optionsbeta.execution.real_source import WebullReadOnlySource
    from optionsbeta.market_data.candles import BarCoverage

    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    seen: dict[str, object] = {}
    coverage = BarCoverage(256, 256, 0, None, HISTORICAL_BOOTSTRAP, 256, 256)

    class _Runtime:
        async def bootstrap_underlying_context(self, symbol, *, context_bars):
            seen.update(thread=threading.get_ident(), symbol=symbol, bars=context_bars)
            return coverage

    try:
        source = WebullReadOnlySource()
        source._loop, source._thread = loop, thread
        source._bootstrap_underlying(_Runtime())  # type: ignore[arg-type]
        assert seen == {"thread": thread.ident, "symbol": "AAPL", "bars": 256}
        assert source.bootstrap_coverage is coverage
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=2)
        loop.close()
