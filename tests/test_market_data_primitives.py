from decimal import Decimal

import pytest
from conftest import contract, synthetic

from optionsbeta.core.schemas import Candle
from optionsbeta.market_data.rate_limit import RollingRateLimit
from optionsbeta.market_data.scheduler import Candidate, PollScheduler, Priority
from optionsbeta.market_data.state import MarketState, Observation, Update


def test_rate_limit_counts_attempts_and_waits_after_restart() -> None:
    limiter = RollingRateLimit(5, 100, Decimal("0.2"), start_ns=10)
    assert limiter.capacity == 4
    assert limiter.reserve(109) == 1
    assert [limiter.reserve(110) for _ in range(5)] == [0, 0, 0, 0, 100]
    with pytest.raises(ValueError):
        limiter.reserve(109)
    assert limiter.reserve(210) == 0


def test_scheduler_prioritizes_positions_and_does_not_retry_failure_early() -> None:
    scheduler = PollScheduler(3)
    scheduler.replace((Candidate("B", Priority.LIQUID, 20), Candidate("A", Priority.POSITION, 10)))
    assert scheduler.due(0, batch_size=1) == ("A",)
    scheduler.mark_attempt(("A",), 0)
    assert scheduler.due(5) == ("B",)
    scheduler.mark_attempt(("B",), 5)
    assert scheduler.due(9) == ()
    assert scheduler.due(10) == ("A",)


def test_scheduler_reserves_capacity_for_lower_priority() -> None:
    scheduler = PollScheduler(2)
    scheduler.replace((Candidate("P", Priority.POSITION, 1), Candidate("L", Priority.OTHER, 1)))
    for now in range(3):
        assert scheduler.due(now, batch_size=1) == ("P",)
        scheduler.mark_attempt(("P",), now)
    assert scheduler.due(3, batch_size=1) == ("L",)


def test_fairness_includes_all_tiers_under_sustained_load() -> None:
    scheduler = PollScheduler(3)
    scheduler.replace(
        tuple(
            Candidate(name, tier, 1)
            for name, tier in (
                ("P", Priority.POSITION),
                ("L", Priority.LIQUID),
                ("O", Priority.OTHER),
            )
        )
    )
    selected = []
    for now in range(12):
        batch = scheduler.due(now, batch_size=1)
        selected.extend(batch)
        scheduler.mark_attempt(batch, now)
    assert set(selected) == {"P", "L", "O"}


def test_as_of_time_excludes_later_received_quotes() -> None:
    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), (contract(),))
    stock = synthetic()
    option = synthetic("SIM-OPT", 100, "id")
    state.put_quote(
        "SIM", Observation(stock, 101, "synthetic"), max_provider_event_lag_ns=1000
    )
    state.put_quote(
        "id", Observation(option, 110, "synthetic"), max_provider_event_lag_ns=1000
    )
    assert (
        state.synchronized(
            "SIM",
            "id",
            now_ns=105,
            max_observation_age_ns=10,
            max_observation_skew_ns=0,
        )
        is None
    )
    # Receipt times differ; observation skew replaces quote-change coincidence.
    assert (
        state.synchronized(
            "SIM",
            "id",
            now_ns=110,
            max_observation_age_ns=10,
            max_observation_skew_ns=9,
        )
        is not None
    )


def test_quote_ordering_does_not_refresh_stream_duplicate_and_observation_skew() -> None:
    state = MarketState(max_instruments=2, candles_per_instrument=2, synthetic=True)
    state.replace(("SIM",), (contract(),))
    stock = synthetic()
    option = synthetic("SIM-OPT", 102, "id")
    assert (
        state.put_quote(
            "SIM", Observation(stock, 103, "synthetic"), max_provider_event_lag_ns=1000
        )
        is Update.ACCEPTED
    )
    assert (
        state.put_quote(
            "id", Observation(option, 104, "synthetic"), max_provider_event_lag_ns=1000
        )
        is Update.ACCEPTED
    )
    assert (
        state.put_quote(
            "id", Observation(option, 999, "synthetic"), max_provider_event_lag_ns=1000
        )
        is Update.DUPLICATE
    )
    # Observation ages: stock retrieval 103, option 104; age at 110 is 7 and 6.
    assert (
        state.synchronized(
            "SIM",
            "id",
            now_ns=110,
            max_observation_age_ns=6,
            max_observation_skew_ns=2,
        )
        is None
    )
    assert (
        state.synchronized(
            "SIM",
            "id",
            now_ns=110,
            max_observation_age_ns=10,
            max_observation_skew_ns=0,
        )
        is None
    )
    assert (
        state.synchronized(
            "SIM",
            "id",
            now_ns=110,
            max_observation_age_ns=10,
            max_observation_skew_ns=1,
        )
        is not None
    )
    older = option.model_copy(update={"timestamp_ns": 99})
    assert (
        state.put_quote(
            "id", Observation(older, 110, "synthetic"), max_provider_event_lag_ns=1000
        )
        is Update.OUT_OF_ORDER
    )
    future = option.model_copy(update={"timestamp_ns": 110 + 150_000_001})
    assert (
        state.put_quote(
            "id",
            Observation(future, 110, "synthetic"),
            max_provider_event_lag_ns=1000,
            max_clock_uncertainty_ns=150_000_000,
        )
        is Update.FUTURE
    )


def test_candle_buffer_bounded_and_rejects_overlap() -> None:
    state = MarketState(max_instruments=1, candles_per_instrument=2, synthetic=True)
    state.replace(("SIM",), ())

    def candle(start: int, end: int) -> Candle:
        return Candle(
            instrument_id="SIM",
            start_ns=start,
            end_ns=end,
            open="1",
            high="1",
            low="1",
            close="1",
            volume="0",
            is_complete=True,
            data_quality="synthetic",
        )

    assert state.put_candle(candle(1, 3), received_ns=3) is Update.ACCEPTED
    assert state.put_candle(candle(2, 4), received_ns=4) is Update.CONFLICT
    assert state.put_candle(candle(3, 5), received_ns=5) is Update.ACCEPTED
    assert state.put_candle(candle(5, 7), received_ns=7) is Update.ACCEPTED
    assert [c.start_ns for c in state.candles("SIM", now_ns=7)] == [3, 5]
    assert state.candles("SIM", now_ns=6) == (candle(3, 5),)
    assert state.put_candle(candle(7, 9), received_ns=8) == Update.FUTURE
    incomplete = candle(7, 9).model_copy(update={"is_complete": False})
    assert state.put_candle(incomplete, received_ns=9) == Update.INCOMPLETE
    state.invalidate()
    assert not state.candles("SIM", now_ns=10)


def test_admission_cutoff_conflicts_quality_and_gap():
    s = MarketState(max_instruments=3, candles_per_instrument=1, synthetic=True)
    s.replace(("SIM", "XYZ"), (contract(),))

    def put(q, t=110):
        return s.put_quote(
            getattr(q, "instrument_id", q.symbol),
            Observation(q, t, "synthetic"),
            max_provider_event_lag_ns=10,
        )

    with pytest.raises(ValueError):
        put(synthetic("WRONG", 100, "id"))
    # Quiet HTTP-like book with old quote_change is accepted; freshness is observational.
    assert put(synthetic(timestamp_ns=99)) == Update.ACCEPTED
    assert put(synthetic()) == put(synthetic("XYZ")) == Update.ACCEPTED
    assert put(synthetic("SIM-OPT", 100, "id")) == Update.ACCEPTED
    # Observation skew between XYZ@110 and option@110 is 0, but different underlyings.
    assert (
        s.synchronized(
            "XYZ",
            "id",
            now_ns=110,
            max_observation_age_ns=10,
            max_observation_skew_ns=1,
        )
        is None
    )
    assert put(synthetic(timestamp_ns=110), 111) == Update.ACCEPTED
    assert s.latest("SIM", 110, 10).quote.timestamp_ns == 100
    assert put(synthetic(timestamp_ns=110, ask="3"), 111) == Update.CONFLICT
    assert s.latest("SIM", 111, 10) is None
    assert put(synthetic(timestamp_ns=111, ask_size=None), 111) == Update.INCOMPLETE
    assert put(synthetic(timestamp_ns=112, data_quality="partial"), 112) == Update.INCOMPLETE
    s.replace(("SIM",), ())
    assert s.latest("id", 110, 10) is None
    assert put(synthetic(timestamp_ns=113), 113) == Update.ACCEPTED
    s.invalidate()
    assert s.latest("SIM", 113, 10) is None


@pytest.mark.parametrize(
    "conflict", [{"bid": "1.1"}, {"ask": "2.1"}, {"bid_size": 2}, {"ask_size": 3}, None]
)
def test_option_book_clock_excludes_auxiliary_updates_and_preserves_suppression(conflict):
    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), (contract(),))
    original = synthetic(
        "SIM-OPT",
        100,
        "id",
        last="1.2",
        last_trade_timestamp_ns=99,
        volume=1,
        open_interest=12,
        delta="0.5",
        implied_volatility=".25",
    )
    changed = original.model_copy(
        update=dict(
            last=Decimal("1.4"),
            last_trade_timestamp_ns=108,
            volume=4,
            open_interest=14,
            delta=Decimal(".6"),
            implied_volatility=Decimal(".3"),
        )
    )

    def put(q, t, requested=None):
        return state.put_quote(
            "id",
            Observation(
                q,
                t,
                "synthetic",
                available_ns=t + 1,
                requested_ns=requested,
            ),
            max_provider_event_lag_ns=20,
        )

    assert put(original, 102) == Update.ACCEPTED
    first = state.latest("id", 103, 20)
    assert first.quote == synthetic("SIM-OPT", 100, "id")
    assert first.auxiliary is not None
    assert first.auxiliary.implied_volatility == Decimal(".25")
    assert first.auxiliary.iv_status == "present"
    assert first.auxiliary.delta == Decimal("0.5")
    assert first.auxiliary.last == Decimal("1.2")
    assert (first.auxiliary.volume, first.auxiliary.open_interest) == (1, 12)
    assert first.auxiliary.last_trade_timestamp_ns == 99
    # Auxiliary-only change with same quote_time remains a duplicate without a new request.
    assert put(changed, 110) == Update.DUPLICATE
    assert state.latest("id", 111, 20) is first
    assert state.latest("id", 111, 20).auxiliary.implied_volatility == Decimal(".25")
    assert (first.received_ns, first.available_ns) == (102, 103)
    if conflict:
        assert put(synthetic("SIM-OPT", 100, "id", **conflict), 112) == Update.CONFLICT
    else:
        state.suppress("id")
    assert put(changed, 113) == Update.DUPLICATE
    assert state.latest("id", 114, 20) is None
    assert put(synthetic("SIM-OPT", 115, "id"), 116) == Update.ACCEPTED
    accepted = state.latest("id", 117, 20)
    assert accepted.quote.timestamp_ns == 115
    assert accepted.auxiliary.iv_status == "missing"
    assert accepted.auxiliary.implied_volatility is None
    # A newer HTTP request with an unchanged BBO is a reobservation: the BBO
    # stamp is preserved and the new payload's auxiliaries ride with it.
    assert put(changed.model_copy(update={"timestamp_ns": 115}), 120, requested=118) == Update.REOBSERVED
    reobserved = state.latest("id", 121, 20)
    assert reobserved.quote == synthetic("SIM-OPT", 115, "id")
    assert reobserved.requested_ns == 118
    assert reobserved.auxiliary.implied_volatility == Decimal(".3")
    assert reobserved.auxiliary.delta == Decimal(".6")
    assert reobserved.auxiliary.last_trade_timestamp_ns == 108
    # Auxiliary-only payload at the same quote_change remains a duplicate; HTTP
    # quote-change age no longer invents ingest STALE.
    assert (
        put(
            changed.model_copy(
                update={
                    "timestamp_ns": 115,
                    "last_trade_timestamp_ns": 136,
                    "implied_volatility": Decimal(".9"),
                }
            ),
            136,
        )
        == Update.DUPLICATE
    )
    assert state.latest("id", 130, 20).quote.timestamp_ns == 115
    assert state.latest("id", 130, 20).auxiliary.implied_volatility == Decimal(".3")
    # Decision-end cutoff still fails closed.
    assert (
        state.put_quote(
            "id",
            Observation(synthetic("SIM-OPT", 200, "id"), 1_798_000_000_000_000_000, "synthetic"),
            max_provider_event_lag_ns=20,
        )
        == Update.STALE
    )


def test_option_auxiliary_iv_status_is_never_invented() -> None:
    from optionsbeta.market_data.state import _bbo_only, _extract_auxiliary

    base = synthetic("SIM-OPT", 100, "id")
    assert _extract_auxiliary(base).iv_status == "missing"
    assert _extract_auxiliary(base).implied_volatility is None
    zero = base.model_copy(update={"implied_volatility": Decimal("0")})
    assert _extract_auxiliary(zero).iv_status == "invalid"
    assert _extract_auxiliary(zero).implied_volatility is None
    nan = base.model_copy(update={"implied_volatility": Decimal("NaN")})
    assert _extract_auxiliary(nan).iv_status == "invalid"
    good = base.model_copy(update={"implied_volatility": Decimal("0.31"), "vega": Decimal("0.02")})
    aux = _extract_auxiliary(good)
    assert (aux.iv_status, aux.implied_volatility, aux.vega) == ("present", Decimal("0.31"), Decimal("0.02"))
    assert _bbo_only(good) == base


def test_supplied_auxiliary_conflicting_with_payload_fails_closed() -> None:
    from optionsbeta.market_data.state import _extract_auxiliary

    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), (contract(),))
    payload = synthetic("SIM-OPT", 100, "id", implied_volatility=".25")
    with pytest.raises(ValueError, match="ambiguous"):
        state.put_quote(
            "id",
            Observation(payload, 102, "synthetic", auxiliary=_extract_auxiliary(payload)),
            max_provider_event_lag_ns=20,
        )
