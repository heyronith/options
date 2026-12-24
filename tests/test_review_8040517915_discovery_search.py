"""Discovery-search regressions for review comment 8040517915.

Contracts, quotes, and clocks here are labeled synthetic fixtures.
They are not Webull observations, and these tests do not authenticate.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

from optionsbeta.activation.discovery import discover_shortlist
from optionsbeta.activation.scope import MAX_MONITORED_CONTRACTS
from optionsbeta.activation.screening import ScreeningThresholds, ScreenQuote, screen_membership
from optionsbeta.activation.search import (
    DISCOVERY_SEARCH_BUDGET_S,
    SEARCH_CONFIG_VERSION,
    DiscoverySearch,
    conservative_intrinsic,
    independent_gate_failures,
    max_affordable_ask,
    rank_hint,
)
from optionsbeta.core.schemas import EquityTerms, OptionContract
import optionsbeta.config  # noqa: F401  Load configuration before runtime to avoid a circular import.
from optionsbeta.market_data.discovery import Universe
from optionsbeta.market_data.polling import DEFAULT_POLICY
from optionsbeta.market_data.runtime import MarketRuntime
from optionsbeta.market_data.sessions import instant, regular_session
from optionsbeta.market_data.webull_contracts import rule_revision_for_expiry
from optionsbeta.operator import __main__ as operator_module
from optionsbeta.strategy.costs import VerifiedFeeSchedule

SESSION = date(2026, 12, 24)
NOW = datetime(2026, 12, 24, 16, 40, tzinfo=timezone.utc)
NOW_NS = int(NOW.timestamp() * 1_000_000_000)


def _fees() -> VerifiedFeeSchedule:
    return VerifiedFeeSchedule(
        version="synthetic-search-fee-v1",
        per_contract_open="0.55",
        per_contract_close="0.55",
        synthetic=True,
    )


def _contract(instrument_id: str, strike: str, *, right: str = "CALL", expiry: date = date(2026, 12, 24)) -> OptionContract:
    expiry_ns = instant(expiry, 23, 59)
    close = instant(expiry, 13, 0)
    terms = EquityTerms(
        clearing_method="PHYSICAL",
        source_revision=rule_revision_for_expiry(expiry),
        underlying_id="AAPL",
        effective_ns=instant(SESSION, 0),
        last_regular_ns=close,
        last_curb_ns=close + 15 * 60 * 10**9,
        expiration_ns=expiry_ns,
        low_tick="0.01",
        high_tick="0.05",
        threshold="3",
    )
    flag = "C" if right == "CALL" else "P"
    return OptionContract(
        instrument_id=instrument_id,
        underlying="AAPL",
        option_symbol=f"AAPL{expiry:%y%m%d}{flag}{int(Decimal(strike) * 1000):08d}",
        strike=strike,
        expiration_timestamp_ns=expiry_ns,
        right=right,
        exercise_style="AMERICAN",
        settlement_type="PHYSICAL",
        contract_multiplier=100,
        equity_terms=terms,
        tradable=True,
        deliverable="100 shares AAPL",
    )


def _chain(count: int = 484) -> tuple[OptionContract, ...]:
    expiries = (date(2026, 12, 24), date(2026, 12, 26), date(2026, 12, 31), date(2027, 1, 2))
    rows = []
    for index in range(count):
        expiry = expiries[index % len(expiries)]
        right = "CALL" if index % 2 == 0 else "PUT"
        strike = str(50 + index)
        rows.append(_contract(f"SYN-{index:04d}", strike, right=right, expiry=expiry))
    return tuple(rows)


def test_search_version_and_discovery_budget_are_explicit() -> None:
    assert SEARCH_CONFIG_VERSION == "discovery_search_v1_20261224"
    assert DISCOVERY_SEARCH_BUDGET_S == 180.0
    assert operator_module.DISCOVERY_WINDOW_S == 180.0
    assert ScreeningThresholds().max_relative_spread == Decimal("0.35")
    assert ScreeningThresholds().max_all_in_premium == Decimal("50.00")
    assert MAX_MONITORED_CONTRACTS == 5


def test_initial_fifty_dollar_budget_implies_ask_cap_before_tick_rounding() -> None:
    ask = max_affordable_ask(cash=Decimal("50.00"), multiplier=100, fees=_fees())
    assert ask == Decimal("0.489")


def test_unique_first_pass_covers_484_names_in_25_batches_without_repeat() -> None:
    search = DiscoverySearch()
    contracts = _chain(484)
    search.bind_chain(contracts)
    search.rank(spot_bid=Decimal("250"), spot_ask=Decimal("250.05"), cash=Decimal("50"), fees=_fees())
    seen: list[str] = []
    batches = 0
    while len(seen) < 484:
        held = search.select_probes(reserved_ids=(), limit=20)
        replay = search.select_probes(reserved_ids=(), limit=20)
        assert tuple(item.instrument_id for item in replay) == tuple(item.instrument_id for item in held)
        ids = tuple(item.instrument_id for item in held)
        assert ids
        assert len(ids) <= 20
        assert len(set(ids)) == len(ids)
        fresh = [instrument_id for instrument_id in ids if instrument_id not in seen]
        remaining = 484 - len(seen)
        assert fresh
        assert len(fresh) == min(20, remaining)
        seen.extend(fresh)
        batches += 1
        search.note_poll(
            requested_symbols=tuple(item.option_symbol for item in held),
            received_symbols=tuple(item.option_symbol for item in held),
            usable_symbols=tuple(item.option_symbol for item in held),
            now_ns=NOW_NS,
        )
        assert batches <= 25
    assert batches == 25
    assert len(seen) == 484
    assert len(set(seen)) == 484
    leftover = search.select_probes(reserved_ids=(), limit=20)
    assert leftover
    assert {item.instrument_id for item in leftover}.issubset(set(seen))


def test_first_window_is_not_starved_onto_the_same_twenty_names() -> None:
    search = DiscoverySearch()
    contracts = _chain(80)
    search.bind_chain(contracts)
    first = search.select_probes(reserved_ids=(), limit=20)
    search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in first),
        received_symbols=(),
        now_ns=NOW_NS,
    )
    second = search.select_probes(reserved_ids=(), limit=20)
    assert {item.instrument_id for item in first}.isdisjoint(item.instrument_id for item in second)


def test_ranking_prefers_likely_affordable_otm_without_excluding_others() -> None:
    cheap = _contract("CHEAP", "260", right="CALL")
    expensive = _contract("RICH", "200", right="CALL")
    hint_cheap = rank_hint(
        cheap, spot_bid=Decimal("250"), spot_ask=Decimal("250.10"), cash=Decimal("50"), fees=_fees()
    )
    hint_rich = rank_hint(
        expensive, spot_bid=Decimal("250"), spot_ask=Decimal("250.10"), cash=Decimal("50"), fees=_fees()
    )
    assert hint_cheap.likely_affordable is True
    assert hint_rich.intrinsic_unaffordable is True
    search = DiscoverySearch()
    search.bind_chain((cheap, expensive))
    search.rank(spot_bid=Decimal("250"), spot_ask=Decimal("250.10"), cash=Decimal("50"), fees=_fees())
    chosen = search.select_probes(reserved_ids=(), limit=2)
    assert {item.instrument_id for item in chosen} == {"CHEAP", "RICH"}
    assert search._order[0] == "CHEAP"


def test_intrinsic_uses_causal_underlying_book_and_is_only_a_hint() -> None:
    call = _contract("C1", "240", right="CALL")
    put = _contract("P1", "260", right="PUT")
    assert conservative_intrinsic(call, spot_bid=Decimal("250"), spot_ask=Decimal("250.2")) == Decimal("10")
    assert conservative_intrinsic(put, spot_bid=Decimal("250"), spot_ask=Decimal("250.2")) == Decimal("9.8")
    assert conservative_intrinsic(call, spot_bid=None, spot_ask=Decimal("250.2")) is None


def test_independent_gate_counts_do_not_hide_spread_behind_affordability() -> None:
    failed = independent_gate_failures(
        bid=Decimal("0.10"),
        ask=Decimal("0.80"),
        bid_size=5,
        ask_size=5,
        iv=Decimal("0.30"),
        quote_age_ns=100,
        skew_ns=50,
        all_in=Decimal("81.10"),
        cash=Decimal("50"),
        max_all_in=Decimal("50"),
        max_spread=Decimal("0.35"),
        max_age_ns=2_000_000_000,
        max_skew_ns=1_000_000_000,
        headroom_ok=True,
        terms_ok=True,
    )
    assert "unaffordable_vs_cash_risk" in failed
    assert "relative_spread_above_threshold" in failed


def test_screen_membership_ranking_and_risk_limits_are_unchanged() -> None:
    cheap = _contract("OK", "255")
    wide = _contract("WIDE", "256")
    quotes = {
        "OK": ScreenQuote(
            bid=Decimal("0.40"),
            ask=Decimal("0.45"),
            bid_size=10,
            ask_size=10,
            iv=Decimal("0.25"),
            quote_age_ns=100,
            skew_ns=50,
            spot=Decimal("250"),
        ),
        "WIDE": ScreenQuote(
            bid=Decimal("0.10"),
            ask=Decimal("0.40"),
            bid_size=10,
            ask_size=10,
            iv=Decimal("0.25"),
            quote_age_ns=100,
            skew_ns=50,
            spot=Decimal("250"),
        ),
    }
    result = screen_membership(
        (cheap, wide),
        quotes,
        now_ns=NOW_NS,
        cash=Decimal("50"),
        fees=_fees(),
    )
    assert tuple(item.contract.instrument_id for item in result.admitted) == ("OK",)
    faults = {instrument_id: fault.value for instrument_id, fault, _ in result.rejected}
    assert faults["WIDE"] == "relative_spread_above_threshold"


def test_zero_eligible_still_abstains_without_nearest_strike_force() -> None:
    expensive = _contract("EXP", "250")
    runtime = SimpleNamespace(
        universe=Universe(contracts=(expensive,), rejected=0, duplicates=0, pages=1, synthetic=True),
        poller=SimpleNamespace(policy=DEFAULT_POLICY),
        clock=SimpleNamespace(monotonic_ns=lambda: NOW_NS),
        config=SimpleNamespace(tickers=("AAPL",)),
        position=None,
        screening_fees=_fees(),
        search=DiscoverySearch(),
        state=SimpleNamespace(
            synthetic=True,
            latest=lambda key, *args, **kwargs: SimpleNamespace(
                quote=SimpleNamespace(
                    bid=Decimal("250") if key == "AAPL" else Decimal("1.20"),
                    ask=Decimal("250.1") if key == "AAPL" else Decimal("1.25"),
                    bid_size=10,
                    ask_size=10,
                    implied_volatility=None if key == "AAPL" else Decimal("0.22"),
                    volume=None,
                    open_interest=None,
                ),
                available_ns=NOW_NS,
                received_ns=NOW_NS,
                auxiliary=None,
            ),
        ),
        _identities={"AAPL": "AAPL"},
    )
    runtime.search.bind_chain((expensive,))
    try:
        discover_shortlist(runtime, now_ns=NOW_NS, cash=Decimal("50"), fees=_fees())  # type: ignore[arg-type]
        raise AssertionError("zero eligible membership must abstain")
    except Exception as exc:
        assert "admitted zero" in str(exc)
    assert runtime.last_search_diagnostics["eligible"] == 0


def test_held_and_pending_keep_probe_seats_from_exceeding_one_batch() -> None:
    contracts = _chain(40)
    membership = contracts[:3]
    runtime = SimpleNamespace(
        universe=Universe(contracts=contracts, rejected=0, duplicates=0, pages=1, synthetic=True),
        poller=SimpleNamespace(policy=DEFAULT_POLICY),
        clock=SimpleNamespace(utc_now_ns=lambda: NOW_NS, monotonic_ns=lambda: NOW_NS),
        position=membership[0].instrument_id,
        pending_ids=(membership[1].instrument_id,),
        screening_cash=Decimal("50"),
        screening_fees=_fees(),
        search=DiscoverySearch(),
        probe_coverage={},
        state=SimpleNamespace(latest=lambda *args, **kwargs: None),
    )
    runtime._underlying_book = lambda now, mono: MarketRuntime._underlying_book(runtime, now, mono)
    probes = MarketRuntime._bounded_probe_contracts(runtime, membership)
    reserved = {item.instrument_id for item in membership} | {runtime.position, *runtime.pending_ids}
    assert reserved.isdisjoint(item.instrument_id for item in probes)
    assert len(membership) + len(probes) <= 20


def test_christmas_eve_early_close_remains_1300_eastern() -> None:
    session = regular_session(date(2026, 12, 24))
    assert session is not None
    assert session.close_ns == instant(date(2026, 12, 24), 13, 0)


def test_stale_historical_attempt_is_not_treated_as_a_current_screen_quote() -> None:
    search = DiscoverySearch()
    contract = _contract("STALE", "255")
    search.bind_chain((contract,))
    search.note_poll(
        requested_symbols=(contract.option_symbol,),
        received_symbols=(contract.option_symbol,),
        usable_symbols=(contract.option_symbol,),
        now_ns=NOW_NS - 5_000_000_000,
    )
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
            else SimpleNamespace(
                quote=SimpleNamespace(bid=Decimal("250"), ask=Decimal("250.1"), bid_size=10, ask_size=10),
                available_ns=NOW_NS,
                received_ns=NOW_NS,
                auxiliary=None,
            ),
        ),
        _identities={"AAPL": "AAPL"},
    )
    discovered = discover_shortlist(runtime, now_ns=NOW_NS, cash=Decimal("50"), fees=_fees())  # type: ignore[arg-type]
    assert discovered.screened is False
    assert discovered.option_quote_count == 0
    assert search.diagnostics()["exclusive_reasons"]["missing_current_observation"] == 1


def _option_observation(*, bid: str, ask: str, bid_size: int = 10, ask_size: int = 10, iv: str | None = "0.25"):
    return SimpleNamespace(
        quote=SimpleNamespace(
            bid=Decimal(bid),
            ask=Decimal(ask),
            bid_size=bid_size,
            ask_size=ask_size,
            implied_volatility=None if iv is None else Decimal(iv),
            volume=None,
            open_interest=None,
        ),
        available_ns=NOW_NS - 100_000_000,
        received_ns=NOW_NS - 100_000_000,
        auxiliary=None,
    )


def test_mixed_rows_keep_independent_liquidity_and_affordability_counts() -> None:
    cheap = _contract("CHEAP", "260")
    expensive = _contract("RICH", "200")
    illiquid = _contract("WIDE", "261")
    missing = _contract("MISS", "262")
    crossed = _contract("CROSS", "263")
    contracts = (cheap, expensive, illiquid, missing, crossed)
    books = {
        "AAPL": _option_observation(bid="250", ask="250.10", iv=None),
        "CHEAP": _option_observation(bid="0.40", ask="0.45"),
        "RICH": _option_observation(bid="1.20", ask="1.25"),
        "WIDE": _option_observation(bid="0.10", ask="0.40"),
        "CROSS": _option_observation(bid="0.50", ask="0.40"),
    }
    search = DiscoverySearch()
    search.bind_chain(contracts)
    search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in contracts),
        received_symbols=tuple(item.option_symbol for item in contracts if item.instrument_id != "MISS"),
        usable_symbols=(cheap.option_symbol,),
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
        universe_ready_mono_ns=NOW_NS - 2_000_000_000,
        state=SimpleNamespace(
            synthetic=True,
            latest=lambda key, *args, **kwargs: books.get(key),
        ),
        _identities={"AAPL": "AAPL"},
    )
    discovered = discover_shortlist(runtime, now_ns=NOW_NS, cash=Decimal("50"), fees=_fees())  # type: ignore[arg-type]
    assert discovered.screened is True
    assert discovered.shortlist == ("CHEAP",)
    diagnostics = runtime.last_search_diagnostics
    independent = diagnostics["independent_gate_failures"]
    assert independent["unaffordable_vs_cash_risk"] >= 1
    assert independent["relative_spread_above_threshold"] >= 1
    exclusive = diagnostics["exclusive_screen_reasons"]
    assert exclusive["eligible"] == 1
    assert exclusive["absent_unreturned"] == 1
    assert diagnostics["current_snapshot"]["normalized_screen_quotes"] == 4


def test_fairness_rechecks_lower_ranked_names_after_the_unique_pass() -> None:
    search = DiscoverySearch()
    contracts = _chain(10)
    search.bind_chain(contracts)
    search.rank(spot_bid=Decimal("250"), spot_ask=Decimal("250.05"), cash=Decimal("50"), fees=_fees())
    first = search.select_probes(reserved_ids=(), limit=5)
    search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in first),
        received_symbols=tuple(item.option_symbol for item in first),
        usable_symbols=tuple(item.option_symbol for item in first),
        now_ns=NOW_NS,
    )
    second = search.select_probes(reserved_ids=(), limit=5)
    search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in second),
        received_symbols=tuple(item.option_symbol for item in second),
        usable_symbols=tuple(item.option_symbol for item in second),
        now_ns=NOW_NS,
    )
    search.note_screen(
        exclusive_reasons={item.instrument_id: "eligible" for item in first},
        eligible_ids=tuple(item.instrument_id for item in first),
    )
    recheck = search.select_probes(reserved_ids=(), limit=5)
    assert {item.instrument_id for item in recheck} == {item.instrument_id for item in first}
    search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in recheck),
        received_symbols=tuple(item.option_symbol for item in recheck),
        usable_symbols=tuple(item.option_symbol for item in recheck),
        now_ns=NOW_NS,
    )
    aged = search.select_probes(reserved_ids=(), limit=5)
    assert {item.instrument_id for item in aged} == {item.instrument_id for item in second}


def test_chain_epoch_change_resets_search_attempts() -> None:
    search = DiscoverySearch()
    first = _chain(4)
    search.bind_chain(first)
    batch = search.select_probes(reserved_ids=(), limit=4)
    search.note_poll(
        requested_symbols=tuple(item.option_symbol for item in batch),
        received_symbols=tuple(item.option_symbol for item in batch),
        now_ns=NOW_NS,
    )
    assert search.unique_attempted == 4
    replacement = tuple(_contract(f"NEW-{index}", str(200 + index)) for index in range(4))
    search.bind_chain(replacement)
    assert search.unique_attempted == 0
    assert search.diagnostics()["not_yet_queried"] == 4


def test_probe_only_rotation_does_not_bump_membership_generation() -> None:
    from optionsbeta.market_data.polling import Poller
    from optionsbeta.market_data.rate_limit import Budgets
    from optionsbeta.market_data.state import MarketState
    from optionsbeta.core.clock import SystemClock

    first = _contract("P1", "250")
    second = _contract("P2", "251")
    state = MarketState(max_instruments=8, candles_per_instrument=4, synthetic=True)
    state.replace(("AAPL",), (first,))
    generation = state.generation
    state.replace(("AAPL",), (second,), bump_generation=False)
    assert state.generation == generation
    assert "P1" not in state._contracts
    clock = SystemClock()
    poller = Poller(SimpleNamespace(), Budgets(clock, environment="sandbox"), state)
    poller.replace((first,))
    revision = poller.revision
    epoch = poller.poll_epoch
    poller.replace((second,), bump_revision=False)
    assert poller.revision == revision
    assert poller.poll_epoch == epoch + 1


def test_early_stop_accepts_one_to_five_screened_names() -> None:
    contracts = tuple(_contract(f"OK-{index}", str(260 + index)) for index in range(3))
    books = {"AAPL": _option_observation(bid="250", ask="250.10", iv=None)}
    for contract in contracts:
        books[contract.instrument_id] = _option_observation(bid="0.40", ask="0.45")
    runtime = SimpleNamespace(
        universe=Universe(contracts=contracts, rejected=0, duplicates=0, pages=1, synthetic=True),
        poller=SimpleNamespace(policy=DEFAULT_POLICY),
        clock=SimpleNamespace(monotonic_ns=lambda: NOW_NS),
        config=SimpleNamespace(tickers=("AAPL",)),
        position=None,
        screening_fees=_fees(),
        search=DiscoverySearch(),
        state=SimpleNamespace(synthetic=True, latest=lambda key, *args, **kwargs: books.get(key)),
        _identities={"AAPL": "AAPL"},
    )
    runtime.search.bind_chain(contracts)
    discovered = discover_shortlist(runtime, now_ns=NOW_NS, cash=Decimal("50"), fees=_fees())  # type: ignore[arg-type]
    assert discovered.screened is True
    assert 1 <= len(discovered.shortlist) <= 5
    assert discovered.shortlist
