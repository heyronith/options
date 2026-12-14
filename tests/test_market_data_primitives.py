from decimal import Decimal

import pytest

from optionsbeta.core.schemas import Candle, OptionQuote, UnderlyingQuote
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
    scheduler.replace(tuple(Candidate(name, tier, 1) for name, tier in (("P", Priority.POSITION), ("L", Priority.LIQUID), ("O", Priority.OTHER))))
    selected = []
    for now in range(12):
        batch = scheduler.due(now, batch_size=1)
        selected.extend(batch)
        scheduler.mark_attempt(batch, now)
    assert set(selected) == {"P", "L", "O"}


def test_as_of_time_excludes_later_received_quotes() -> None:
    state = MarketState(max_instruments=2, candles_per_instrument=1)
    stock = UnderlyingQuote(symbol="SIM", timestamp_ns=100, bid="1", ask="2")
    option = OptionQuote(instrument_id="id", symbol="SIM-OPT", timestamp_ns=100, bid="1", ask="2")
    state.put_quote("SIM", Observation(stock, 101, "synthetic"))
    state.put_quote("id", Observation(option, 110, "synthetic"))
    assert state.synchronized("SIM", "id", now_ns=105, max_age_ns=10, max_skew_ns=0) is None
    assert state.synchronized("SIM", "id", now_ns=110, max_age_ns=10, max_skew_ns=0) is not None


def test_quote_ordering_does_not_refresh_duplicate_age_and_sync_checks_skew() -> None:
    state = MarketState(max_instruments=2, candles_per_instrument=2)
    stock = UnderlyingQuote(symbol="SIM", timestamp_ns=100, bid="1", ask="2")
    option = OptionQuote(instrument_id="id", symbol="SIM-OPT", timestamp_ns=102, bid="1", ask="2")
    assert state.put_quote("SIM", Observation(stock, 103, "synthetic")) is Update.ACCEPTED
    assert state.put_quote("id", Observation(option, 104, "synthetic")) is Update.ACCEPTED
    assert state.put_quote("id", Observation(option, 999, "synthetic")) is Update.DUPLICATE
    assert state.synchronized("SIM", "id", now_ns=110, max_age_ns=9, max_skew_ns=2) is None
    assert state.synchronized("SIM", "id", now_ns=110, max_age_ns=10, max_skew_ns=1) is None
    assert state.synchronized("SIM", "id", now_ns=110, max_age_ns=10, max_skew_ns=2) is not None
    older = option.model_copy(update={"timestamp_ns": 99})
    assert state.put_quote("id", Observation(older, 110, "synthetic")) is Update.OUT_OF_ORDER
    future = option.model_copy(update={"timestamp_ns": 200})
    assert state.put_quote("id", Observation(future, 110, "synthetic")) is Update.FUTURE


def test_candle_buffer_bounded_and_rejects_overlap() -> None:
    state = MarketState(max_instruments=1, candles_per_instrument=2)
    def candle(start: int, end: int) -> Candle:
        return Candle(instrument_id="SIM", start_ns=start, end_ns=end, open="1", high="1", low="1", close="1", volume="0", is_complete=True, data_quality="synthetic")
    assert state.put_candle(candle(1, 3)) is Update.ACCEPTED
    assert state.put_candle(candle(2, 4)) is Update.CONFLICT
    assert state.put_candle(candle(3, 5)) is Update.ACCEPTED
    assert state.put_candle(candle(5, 7)) is Update.ACCEPTED
    assert [c.start_ns for c in state.candles("SIM")] == [3, 5]
