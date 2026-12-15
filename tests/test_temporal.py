"""Temporal validity: observation retrieval vs quote-change time."""

from optionsbeta.market_data.state import MarketState, Observation, Update
from optionsbeta.market_data.temporal import (
    TemporalPolicy,
    observation_age_ns,
    observation_fresh,
    quote_change_age_ns,
)
from conftest import contract, synthetic


def test_http_request_start_not_processing_defines_observation_age() -> None:
    assert observation_age_ns(1_000, requested_ns=100, received_ns=400) == 900
    assert observation_fresh(
        1_000,
        requested_ns=100,
        received_ns=400,
        available_ns=950,
        max_observation_age_ns=900,
    )
    # Slow processing must not make an old request appear fresh.
    assert not observation_fresh(
        1_000,
        requested_ns=100,
        received_ns=400,
        available_ns=950,
        max_observation_age_ns=800,
    )
    assert quote_change_age_ns(1_000, 50) == 950


def test_quiet_option_book_is_observation_fresh_without_market_fresh() -> None:
    state = MarketState(max_instruments=2, candles_per_instrument=1, synthetic=True)
    state.replace(("SIM",), (contract(),))
    stock = synthetic(timestamp_ns=500)
    option = synthetic("SIM-OPT", 100, "id")  # quote_change far in the past relative to now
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
        require_market_fresh=False,
    )
    assert observed is not None
    assert (
        state.synchronized(
            "SIM",
            "id",
            now_ns=now,
            max_observation_age_ns=30,
            max_observation_skew_ns=20,
            require_market_fresh=True,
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
    # Delayed processing after a fresh request still uses request-start age.
    assert observation_age_ns(220, requested_ns=200, received_ns=210) == 20
    assert not observation_fresh(
        500,
        requested_ns=200,
        received_ns=210,
        available_ns=480,
        max_observation_age_ns=30,
    )
    # MQTT-style duplicate without a newer request does not refresh.
    assert (
        state.put_quote(
            "id",
            Observation(option, 211, "synthetic", available_ns=212),
            max_provider_event_lag_ns=1_000,
        )
        is Update.DUPLICATE
    )
    assert state.latest("id", 220, 30).requested_ns == 200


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
    future = synthetic("SIM-OPT", 200, "id")
    assert (
        state.put_quote(
            "id",
            Observation(future, 150, "synthetic", requested_ns=140),
            max_provider_event_lag_ns=1_000,
        )
        is Update.FUTURE
    )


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


def test_temporal_policy_rejects_non_positive_budgets() -> None:
    try:
        TemporalPolicy(max_observation_age_ns=0)
    except ValueError:
        return
    raise AssertionError("expected invalid temporal policy")
