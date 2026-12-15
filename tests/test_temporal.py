"""Temporal validity: observation retrieval vs quote-change time."""

from datetime import date

import pytest
from conftest import contract, synthetic

from optionsbeta.core.clock import ReplayClock
from optionsbeta.market_data.sessions import instant, same_session
from optionsbeta.market_data.state import MarketState, Observation, Update
from optionsbeta.market_data.temporal import (
    ClockSample,
    ContinuityGuard,
    TemporalPolicy,
    continuous,
    observation_age_ns,
    observation_fresh,
    paired_elapsed_ok,
    quote_change_age_ns,
)


def test_http_request_start_not_processing_defines_observation_age() -> None:
    assert observation_age_ns(1_000, requested_ns=100, received_ns=400) == 900
    assert observation_fresh(
        1_000,
        requested_ns=100,
        received_ns=400,
        available_ns=950,
        max_observation_age_ns=900,
    )
    assert not observation_fresh(
        1_000,
        requested_ns=100,
        received_ns=400,
        available_ns=950,
        max_observation_age_ns=800,
    )
    assert quote_change_age_ns(1_000, 50) == 950


def test_observation_retrieval_property_uses_request_start() -> None:
    option = synthetic("SIM-OPT", 100, "id")
    item = Observation(option, 520, "synthetic", requested_ns=500, available_ns=521)
    assert item.retrieval_ns == 500


def test_monotonic_age_not_extended_by_backward_wall_clock() -> None:
    assert observation_fresh(
        1_000,
        requested_ns=100,
        received_ns=200,
        available_ns=200,
        max_observation_age_ns=50,
        now_mono_ns=140,
        requested_mono_ns=100,
        received_mono_ns=120,
    )
    # Wall clock stepped backward relative to request UTC, but mono age exceeds budget.
    assert not observation_fresh(
        150,
        requested_ns=100,
        received_ns=200,
        available_ns=200,
        max_observation_age_ns=50,
        now_mono_ns=200,
        requested_mono_ns=100,
        received_mono_ns=120,
    )


def test_clock_discontinuity_and_paired_rtt_guards() -> None:
    start = ClockSample(1_000, 10)
    end = ClockSample(1_050, 60)
    assert paired_elapsed_ok(start, end, max_discontinuity_ns=20)
    assert not paired_elapsed_ok(start, ClockSample(1_200, 60), max_discontinuity_ns=20)
    assert not continuous(start, ClockSample(900, 20), max_discontinuity_ns=20)
    guard = ContinuityGuard(20)
    assert guard.observe(start)
    assert not guard.observe(ClockSample(900, 30))
    assert guard.breaks == 1


def test_quiet_option_book_is_observation_fresh_without_event_time_baseline() -> None:
    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), (contract(),))
    stock = synthetic(timestamp_ns=500)
    option = synthetic("SIM-OPT", 100, "id")
    assert (
        state.put_quote(
            "SIM",
            Observation(stock, 510, "synthetic", available_ns=511),
            max_provider_event_lag_ns=2_000,
        )
        is Update.ACCEPTED
    )
    assert (
        state.put_quote(
            "id",
            Observation(
                option,
                520,
                "synthetic",
                available_ns=521,
                requested_ns=500,
                provider_valid_as_of_ns=None,
            ),
            max_provider_event_lag_ns=2_000,
        )
        is Update.ACCEPTED
    )
    now = 525
    assert state.latest("id", now, 30) is not None
    observed = state.synchronized(
        "SIM",
        "id",
        now_ns=now,
        max_observation_age_ns=30,
        max_observation_skew_ns=20,
        require_event_time_baseline=False,
    )
    assert observed is not None
    assert (
        state.synchronized(
            "SIM",
            "id",
            now_ns=now,
            max_observation_age_ns=30,
            max_observation_skew_ns=20,
            require_event_time_baseline=True,
            max_quote_change_age_ns=200,
            max_quote_change_skew_ns=50,
        )
        is None
    )
    assert quote_change_age_ns(now, option.timestamp_ns) > 200


def test_http_reobservation_preserves_quote_change_and_refreshes_retrieval() -> None:
    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), (contract(),))
    option = synthetic("SIM-OPT", 100, "id")
    first = Observation(option, 110, "synthetic", available_ns=111, requested_ns=100)
    assert state.put_quote("id", first, max_provider_event_lag_ns=1_000) is Update.ACCEPTED
    second = Observation(option, 210, "synthetic", available_ns=211, requested_ns=200)
    assert state.put_quote("id", second, max_provider_event_lag_ns=1_000) is Update.REOBSERVED
    latest = state.latest("id", 220, 30)
    assert latest is not None
    assert latest.quote.timestamp_ns == 100
    assert latest.requested_ns == 200
    assert latest.received_ns == 210
    assert latest.available_ns == 211
    assert observation_age_ns(220, requested_ns=200, received_ns=210) == 20
    assert not observation_fresh(
        500,
        requested_ns=200,
        received_ns=210,
        available_ns=480,
        max_observation_age_ns=30,
    )
    assert (
        state.put_quote(
            "id",
            Observation(option, 211, "synthetic", available_ns=212),
            max_provider_event_lag_ns=1_000,
        )
        is Update.DUPLICATE
    )
    assert state.latest("id", 220, 30).requested_ns == 200


def test_mqtt_rejects_request_timestamp_and_production_http_requires_it() -> None:
    quote = synthetic(timestamp_ns=100)
    with pytest.raises(ValueError, match="mqtt"):
        Observation(quote, 200, "webull.mqtt", provider_id="1", requested_ns=150)
    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=False)
    state.replace(("SIM",), (contract(),))
    option = synthetic("SIM-OPT", 100, "id", data_quality="complete_fields")
    with pytest.raises(ValueError, match="request timestamp"):
        state.put_quote(
            "id",
            Observation(option, 200, "webull.http", available_ns=201),
            max_provider_event_lag_ns=1_000,
        )
    with pytest.raises(ValueError, match="monotonic provenance"):
        state.put_quote(
            "id",
            Observation(option, 200, "webull.http", available_ns=201, requested_ns=180),
            max_provider_event_lag_ns=1_000,
        )
    with pytest.raises(ValueError, match="monotonic provenance"):
        state.put_quote(
            "SIM",
            Observation(quote, 200, "webull.mqtt", provider_id="1", available_ns=201),
            max_provider_event_lag_ns=1_000,
        )
    assert (
        state.put_quote(
            "id",
            Observation(
                option,
                200,
                "webull.http",
                available_ns=201,
                requested_ns=180,
                requested_mono_ns=10,
                received_mono_ns=20,
            ),
            max_provider_event_lag_ns=1_000,
        )
        is Update.ACCEPTED
    )


def test_mqtt_provider_event_lag_still_stale_and_future_rejected() -> None:
    state = MarketState(max_instruments=1, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), ())
    quote = synthetic(timestamp_ns=100)
    assert (
        state.put_quote(
            "SIM",
            Observation(quote, 500, "webull.mqtt", provider_id="1", available_ns=500),
            max_provider_event_lag_ns=200,
        )
        is Update.STALE
    )
    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), (contract(),))
    # Within 150ms uncertainty: accepted. Beyond bound: FUTURE.
    near = synthetic("SIM-OPT", 150 + 100_000_000, "id")
    assert (
        state.put_quote(
            "id",
            Observation(near, 150, "synthetic", requested_ns=140),
            max_provider_event_lag_ns=1_000,
            max_clock_uncertainty_ns=150_000_000,
        )
        is Update.ACCEPTED
    )
    future = synthetic("SIM-OPT", 150 + 150_000_001, "id")
    assert (
        state.put_quote(
            "id",
            Observation(future, 150, "synthetic", requested_ns=140),
            max_provider_event_lag_ns=1_000,
            max_clock_uncertainty_ns=150_000_000,
        )
        is Update.FUTURE
    )


def test_clock_uncertainty_helper_bounds_future_stamps() -> None:
    from optionsbeta.market_data.temporal import not_future_beyond_uncertainty

    assert not_future_beyond_uncertainty(1_000, 1_000, max_clock_uncertainty_ns=150)
    assert not_future_beyond_uncertainty(1_150, 1_000, max_clock_uncertainty_ns=150)
    assert not not_future_beyond_uncertainty(1_151, 1_000, max_clock_uncertainty_ns=150)


def test_suppression_blocks_reobservation_until_newer_quote_change() -> None:
    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), (contract(),))
    option = synthetic("SIM-OPT", 100, "id")
    assert (
        state.put_quote(
            "id",
            Observation(option, 110, "synthetic", requested_ns=100),
            max_provider_event_lag_ns=1_000,
        )
        is Update.ACCEPTED
    )
    state.suppress("id")
    assert (
        state.put_quote(
            "id",
            Observation(option, 210, "synthetic", requested_ns=200),
            max_provider_event_lag_ns=1_000,
        )
        is Update.CONFLICT
    )
    assert state.latest("id", 220, 50) is None
    newer = synthetic("SIM-OPT", 300, "id")
    assert (
        state.put_quote(
            "id",
            Observation(newer, 310, "synthetic", requested_ns=300),
            max_provider_event_lag_ns=1_000,
        )
        is Update.ACCEPTED
    )


def test_same_session_rejects_prior_session_quiet_book() -> None:
    day = date(2026, 12, 15)
    prior_same_day = instant(day, 10)
    prior_session = instant(date(2026, 12, 14), 15, 30)
    now = instant(day, 11)
    next_day = instant(date(2026, 12, 16), 10)
    assert same_session(now, prior_same_day, now)
    assert not same_session(now, prior_session)
    assert not same_session(now, next_day)
    assert not same_session(instant(date(2026, 12, 15), 8), prior_same_day)


def test_production_pair_rejects_prior_session_even_when_observation_fresh() -> None:
    """Quiet prior-session option quote_change must not count observationally current."""
    from test_discovery import synthetic_row
    from test_polling import Time

    from optionsbeta.core.schemas import OptionContract
    from optionsbeta.market_data.polling import Policy, Poller
    from optionsbeta.market_data.rate_limit import Budgets, SECOND
    from optionsbeta.market_data.webull_contracts import documented_row

    prior = instant(date(2026, 12, 14), 15, 30)
    now = instant(date(2026, 12, 15), 11)
    clock = Time(now)
    budgets = Budgets(clock, environment="production", sleep=clock.sleep)
    state = MarketState(max_instruments=4, candles_per_instrument=1, synthetic=False)
    contract = OptionContract.model_validate(documented_row(synthetic_row(), now))
    state.replace(("AAPL",), (contract,))
    # Live stock MQTT in the current session; quiet option still carries prior quote_change.
    stock = synthetic("AAPL", now - 100, data_quality="complete_fields")
    option = synthetic(
        contract.option_symbol,
        prior,
        contract.instrument_id,
        data_quality="complete_fields",
    )
    assert (
        state.put_quote(
            "AAPL",
            Observation(
                stock,
                now - 10,
                "webull.mqtt",
                contract.equity_terms.underlying_id,
                "RTH",
                available_ns=now - 5,
                received_mono_ns=clock.monotonic_ns(),
            ),
            max_provider_event_lag_ns=2 * SECOND,
        )
        is Update.ACCEPTED
    )
    assert (
        state.put_quote(
            contract.instrument_id,
            Observation(
                option,
                now - 8,
                "webull.http",
                available_ns=now - 4,
                requested_ns=now - 20,
                requested_mono_ns=0,
                received_mono_ns=clock.monotonic_ns(),
            ),
            max_provider_event_lag_ns=2 * SECOND,
        )
        is Update.ACCEPTED
    )
    poller = Poller(object(), budgets, state, Policy())
    poller.contracts = {contract.option_symbol: contract}
    assert (
        poller.pair(
            contract, now, require_event_time_baseline=False, now_mono_ns=clock.monotonic_ns()
        )
        is None
    )
    current_option = synthetic(
        contract.option_symbol,
        now - 40,
        contract.instrument_id,
        data_quality="complete_fields",
    )
    assert (
        state.put_quote(
            contract.instrument_id,
            Observation(
                current_option,
                now - 2,
                "webull.http",
                available_ns=now - 1,
                requested_ns=now - 15,
                requested_mono_ns=0,
                received_mono_ns=clock.monotonic_ns(),
            ),
            max_provider_event_lag_ns=2 * SECOND,
        )
        is Update.ACCEPTED
    )
    observed = poller.pair(
        contract, now, require_event_time_baseline=False, now_mono_ns=clock.monotonic_ns()
    )
    assert observed is not None
    assert (
        poller.pair(
            contract, now, require_event_time_baseline=True, now_mono_ns=clock.monotonic_ns()
        )
        is not None
    )


def test_mono_stamped_latest_requires_matching_now_mono() -> None:
    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), (contract(),))
    option = synthetic("SIM-OPT", 100, "id")
    assert (
        state.put_quote(
            "id",
            Observation(
                option,
                200,
                "synthetic",
                requested_ns=150,
                requested_mono_ns=10,
                received_mono_ns=20,
            ),
            max_provider_event_lag_ns=1_000,
        )
        is Update.ACCEPTED
    )
    assert state.latest("id", 220, 50) is None
    assert state.latest("id", 220, 50, now_mono_ns=40) is not None
    assert state.latest("id", 220, 50, now_mono_ns=80) is None


def test_temporal_policy_rejects_non_positive_budgets() -> None:
    with pytest.raises(ValueError):
        TemporalPolicy(max_observation_age_ns=0)


def test_replay_clock_continuity_holds_under_ordered_advances() -> None:
    clock = ReplayClock(1_000)
    guard = ContinuityGuard(TemporalPolicy().max_clock_discontinuity_ns)
    assert guard.observe(ClockSample(clock.utc_now_ns(), clock.monotonic_ns()))
    clock.advance_to(1_500)
    assert guard.observe(ClockSample(clock.utc_now_ns(), clock.monotonic_ns()))
    assert guard.breaks == 0
