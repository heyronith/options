"""Discovery preflight can freeze a 1–MAX_MONITORED membership. Scope does not auto-roll."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from typing import TYPE_CHECKING

from optionsbeta.activation.scope import (
    MAX_MONITORED_CONTRACTS,
    MIN_READY_FOR_ENTRY,
    RULE_SCOPE_ID,
    ScopeRejected,
    require_rule_scope,
)
from optionsbeta.activation.screening import (
    ScreeningThresholds,
    all_in_premium,
    evaluate_candidate,
    observational_screen_quote,
    screen_membership,
)
from optionsbeta.activation.search import exclusive_screen_reason, independent_gate_failures
from optionsbeta.core.schemas import OptionContract
from optionsbeta.market_data.sdk import ProviderError
from optionsbeta.market_data.webull_contracts import MAX_DTE, MIN_DTE, RULE_REVISION

if TYPE_CHECKING:
    from optionsbeta.market_data.runtime import MarketRuntime
    from optionsbeta.strategy.costs import VerifiedFeeSchedule


@dataclass(frozen=True, slots=True)
class DiscoveryResult:
    shortlist: tuple[str, ...]
    contracts: tuple[OptionContract, ...]
    frozen: bool
    screened: bool = False
    rejected_count: int = 0
    chain_contracts: int = 0
    option_quote_count: int = 0
    rejection_categories: tuple[tuple[str, int], ...] = ()
    outcome: str = ""
    search: tuple[tuple[str, object], ...] = ()


def discover_shortlist(
    runtime: "MarketRuntime",
    *,
    now_ns: int,
    now_mono_ns: int | None = None,
    capacity: int = MAX_MONITORED_CONTRACTS,
    cash: Decimal = Decimal("100.00"),
    prior_monitored: tuple[str, ...] = (),
    fees: "VerifiedFeeSchedule | None" = None,
) -> DiscoveryResult:
    """Screened membership when option BBOs are present; else nearest-strike fallback."""
    require_rule_scope(now_ns=now_ns)
    if capacity < MIN_READY_FOR_ENTRY or capacity > MAX_MONITORED_CONTRACTS:
        raise ScopeRejected(
            f"discovery capacity must be {MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS}"
        )
    universe = runtime.universe
    if universe is None:
        raise ScopeRejected("discovery has not produced a contract universe")
    if len(universe.contracts) < MIN_READY_FOR_ENTRY:
        raise ScopeRejected("discovery universe does not contain any eligible contracts")
    policy = runtime.poller.policy
    mono = runtime.clock.monotonic_ns() if now_mono_ns is None else now_mono_ns
    spots: dict[str, Decimal] = {}
    underlying_obs: dict[str, int] = {}
    for symbol in runtime.config.tickers:
        item = runtime.state.latest(
            symbol,
            now_ns,
            policy.max_observation_age_ns,
            now_mono_ns=mono,
        )
        bid = None if item is None else item.quote.bid
        if bid is None or bid <= 0:
            raise ScopeRejected("current underlying observation unavailable; shortlist not selected")
        spots[symbol] = bid
        available = getattr(item, "available_ns", None)
        received = getattr(item, "received_ns", None)
        obs = available if available is not None else received
        if obs is not None:
            underlying_obs[symbol] = int(obs)

    held = runtime.position
    held_ids = () if held is None else (held,)
    quotes: dict[str, object] = {}
    for contract in universe.contracts:
        item = runtime.state.latest(
            contract.instrument_id,
            now_ns,
            policy.max_observation_age_ns,
            now_mono_ns=mono,
        )
        if item is None:
            continue
        built = observational_screen_quote(
            item,
            spot=spots.get(contract.underlying),
            now_ns=now_ns,
            underlying_obs_ns=underlying_obs.get(contract.underlying),
        )
        if built is not None:
            quotes[contract.instrument_id] = built

    screened = False
    rejected_count = 0
    rejection_categories: tuple[tuple[str, int], ...] = ()
    outcome = "missing_option_observations"
    chain_contracts = len(universe.contracts)
    if len(quotes) >= MIN_READY_FOR_ENTRY:
        result = screen_membership(
            universe.contracts,
            quotes,  # type: ignore[arg-type]
            now_ns=now_ns,
            cash=cash,
            thresholds=ScreeningThresholds(max_monitored=capacity),
            held_ids=held_ids,
            prior_monitored=prior_monitored,
            fees=fees if fees is not None else getattr(runtime, "screening_fees", None),
        )
        selected = tuple(item.contract for item in result.admitted)
        screened = True
        rejected_count = len(result.rejected)
        counts: dict[str, int] = {}
        for _instrument_id, fault, _detail in result.rejected:
            counts[fault.value] = counts.get(fault.value, 0) + 1
        rejection_categories = tuple(sorted(counts.items()))
        outcome = "screened" if selected else "no_eligible_contracts"
        if len(selected) < MIN_READY_FOR_ENTRY:
            _record_search_diagnostics(
                runtime,
                universe.contracts,
                quotes,
                now_ns=now_ns,
                now_mono_ns=mono,
                cash=cash,
                fees=fees,
                capacity=capacity,
                held_ids=held_ids,
                eligible_ids=(),
            )
            categories = ", ".join(f"{name}={count}" for name, count in rejection_categories) or "none"
            raise ScopeRejected(
                "deterministic screening admitted zero trade-ready contracts; abstain (no force); "
                f"option quotes={len(quotes)}; rejection categories: {categories}"
            )
    else:
        # Bounded discovery without option BBOs: nearest-strike only; not a fabricated screen pass.
        try:
            selected = universe.shortlist(spots, capacity, runtime.position)
        except (ProviderError, ValueError) as exc:
            raise ScopeRejected("shortlist selection failed against the discovered universe") from exc
        if len(selected) < MIN_READY_FOR_ENTRY:
            raise ScopeRejected("discovery universe does not contain any eligible contracts")

    if not runtime.state.synthetic:
        identities = runtime._identities
        for contract in selected:
            terms = contract.equity_terms
            if terms is None or terms.underlying_id != identities.get(contract.underlying):
                raise ScopeRejected("shortlisted contract underlying identity is unverified")
    shortlist = tuple(item.instrument_id for item in selected)
    require_rule_scope(now_ns=now_ns, shortlist=shortlist, contracts=selected)
    search_payload = _record_search_diagnostics(
        runtime,
        universe.contracts,
        quotes,
        now_ns=now_ns,
        now_mono_ns=mono,
        cash=cash,
        fees=fees,
        capacity=capacity,
        held_ids=held_ids,
        eligible_ids=shortlist if screened else (),
    )
    return DiscoveryResult(
        shortlist=shortlist,
        contracts=selected,
        frozen=False,
        screened=screened,
        rejected_count=rejected_count,
        chain_contracts=chain_contracts,
        option_quote_count=len(quotes),
        rejection_categories=rejection_categories,
        outcome=outcome if screened else "missing_option_observations",
        search=tuple(sorted(search_payload.items())),
    )


def _record_search_diagnostics(
    runtime: "MarketRuntime",
    contracts: tuple[OptionContract, ...],
    quotes: dict[str, object],
    *,
    now_ns: int,
    now_mono_ns: int,
    cash: Decimal,
    fees: "VerifiedFeeSchedule | None",
    capacity: int,
    held_ids: tuple[str, ...],
    eligible_ids: tuple[str, ...],
) -> dict[str, object]:
    search = getattr(runtime, "search", None)
    if search is None:
        return {}
    exclusive: dict[str, str] = {}
    independent: dict[str, int] = {}
    fee_schedule = fees if fees is not None else getattr(runtime, "screening_fees", None)
    thresholds = ScreeningThresholds(max_monitored=capacity)
    policy = runtime.poller.policy
    eligible = set(eligible_ids)
    passed: set[str] = set()
    for contract in contracts:
        state = search.contract_state(contract.instrument_id)
        queried = bool(state and state.attempts)
        returned = bool(state and state.returned)
        item = runtime.state.latest(
            contract.instrument_id,
            now_ns,
            policy.max_observation_age_ns,
            now_mono_ns=now_mono_ns,
        )
        quote = quotes.get(contract.instrument_id)
        missing_fields = item is not None and quote is None
        fault = None
        if quote is not None:
            rejected = evaluate_candidate(
                contract,
                quote,  # type: ignore[arg-type]
                now_ns=now_ns,
                cash=cash,
                thresholds=thresholds,
                require_affordability=contract.instrument_id not in held_ids,
                fees=fee_schedule,
            )
            fault = None if rejected is None else rejected.value
            if fault is None:
                passed.add(contract.instrument_id)
        exclusive[contract.instrument_id] = exclusive_screen_reason(
            queried=queried,
            returned=returned,
            has_observation=item is not None,
            missing_fields=missing_fields,
            screen_fault=fault,
            eligible=contract.instrument_id in eligible,
            eligible_not_selected=contract.instrument_id in passed
            and contract.instrument_id not in eligible,
        )
        if quote is not None:
            all_in = all_in_premium(
                ask=quote.ask,  # type: ignore[attr-defined]
                multiplier=int(contract.contract_multiplier or 100),
                fees=fee_schedule,
            )
            for name in independent_gate_failures(
                bid=quote.bid,  # type: ignore[attr-defined]
                ask=quote.ask,  # type: ignore[attr-defined]
                bid_size=quote.bid_size,  # type: ignore[attr-defined]
                ask_size=quote.ask_size,  # type: ignore[attr-defined]
                iv=quote.iv,  # type: ignore[attr-defined]
                quote_age_ns=quote.quote_age_ns,  # type: ignore[attr-defined]
                skew_ns=quote.skew_ns,  # type: ignore[attr-defined]
                all_in=all_in,
                cash=cash,
                max_all_in=thresholds.max_all_in_premium,
                max_spread=thresholds.max_relative_spread,
                max_age_ns=thresholds.max_observational_age_ns,
                max_skew_ns=thresholds.max_observational_skew_ns,
                headroom_ok=contract.decision_end_ns - now_ns >= thresholds.min_exit_headroom_ns,
                terms_ok=contract.equity_terms is not None,
            ):
                independent[name] = independent.get(name, 0) + 1
    elapsed_s = None
    started = getattr(runtime, "universe_ready_mono_ns", None)
    if started is not None:
        elapsed_s = max(0.0, (now_mono_ns - int(started)) / 1_000_000_000)
    search.note_screen(exclusive_reasons=exclusive, eligible_ids=tuple(eligible), elapsed_s=elapsed_s)
    payload = search.diagnostics()
    exclusive_counts: dict[str, int] = {}
    current_counts = {
        "fresh_observations": 0,
        "normalized_screen_quotes": 0,
        "valid_iv": 0,
        "positive_bid_ask_size": 0,
        "crossed_or_zero_bid": 0,
        "wide_spread": 0,
        "stale_or_skewed": 0,
        "stale_or_evicted": 0,
        "missing_quote_fields": 0,
    }
    for reason in exclusive.values():
        exclusive_counts[reason] = exclusive_counts.get(reason, 0) + 1
    for contract in contracts:
        item = runtime.state.latest(
            contract.instrument_id,
            now_ns,
            policy.max_observation_age_ns,
            now_mono_ns=now_mono_ns,
        )
        state = search.contract_state(contract.instrument_id)
        if item is None:
            if state is not None and state.returned:
                current_counts["stale_or_evicted"] += 1
            continue
        current_counts["fresh_observations"] += 1
        quote = quotes.get(contract.instrument_id)
        if quote is None:
            current_counts["missing_quote_fields"] += 1
            continue
        current_counts["normalized_screen_quotes"] += 1
        bid = quote.bid  # type: ignore[attr-defined]
        ask = quote.ask  # type: ignore[attr-defined]
        bid_size = quote.bid_size  # type: ignore[attr-defined]
        ask_size = quote.ask_size  # type: ignore[attr-defined]
        iv = quote.iv  # type: ignore[attr-defined]
        if iv is not None and iv > 0:
            current_counts["valid_iv"] += 1
        if bid > 0 and ask > 0 and bid_size > 0 and ask_size > 0:
            current_counts["positive_bid_ask_size"] += 1
        if bid <= 0 or ask <= 0 or bid >= ask:
            current_counts["crossed_or_zero_bid"] += 1
        if ask > 0 and ((ask - bid) / ask) > thresholds.max_relative_spread:
            current_counts["wide_spread"] += 1
        age = quote.quote_age_ns  # type: ignore[attr-defined]
        skew = quote.skew_ns  # type: ignore[attr-defined]
        if (
            age is None
            or skew is None
            or age > thresholds.max_observational_age_ns
            or skew > thresholds.max_observational_skew_ns
        ):
            current_counts["stale_or_skewed"] += 1
    payload["independent_gate_failures"] = dict(sorted(independent.items()))
    payload["current_snapshot"] = current_counts
    payload["current_screen_quotes"] = len(quotes)
    payload["exclusive_screen_reasons"] = dict(sorted(exclusive_counts.items()))
    payload["eligible"] = len(eligible)
    payload["passed"] = len(passed)
    payload["selected"] = len(eligible)
    payload["eligible_not_selected"] = len(passed - eligible)
    payload["frozen"] = 0
    payload["chain_epoch"] = int(getattr(search, "epoch_id", 0) or 0)
    payload["capture_ns"] = now_ns
    payload["capture_mono_ns"] = now_mono_ns
    payload["historical"] = True
    runtime.last_search_diagnostics = payload
    return payload


def _empty_current_snapshot() -> dict[str, int]:
    return {
        "fresh_observations": 0,
        "normalized_screen_quotes": 0,
        "valid_iv": 0,
        "positive_bid_ask_size": 0,
        "crossed_or_zero_bid": 0,
        "wide_spread": 0,
        "stale_or_skewed": 0,
        "stale_or_evicted": 0,
        "missing_quote_fields": 0,
    }


def recompute_current_screen_diagnostics(
    runtime: "MarketRuntime",
    *,
    now_ns: int,
    now_mono_ns: int,
) -> dict[str, object]:
    """Owner-loop current screening counts. Does not mutate search scheduling state."""
    empty = {
        "status": "unknown",
        "reason": "unavailable",
        "current_snapshot": _empty_current_snapshot(),
        "current_screen_quotes": 0,
        "passed": 0,
        "selected": 0,
        "eligible_not_selected": 0,
        "capture_ns": now_ns,
        "capture_mono_ns": now_mono_ns,
    }
    universe = getattr(runtime, "universe", None)
    if universe is None:
        empty["reason"] = "universe_unavailable"
        return empty
    cash = getattr(runtime, "screening_cash", None)
    fees = getattr(runtime, "screening_fees", None)
    if cash is None or fees is None:
        empty["reason"] = "screening_inputs_unavailable"
        return empty
    policy = runtime.poller.policy
    spots: dict[str, Decimal] = {}
    underlying_obs: dict[str, int] = {}
    for symbol in runtime.config.tickers:
        item = runtime.state.latest(
            symbol,
            now_ns,
            policy.max_observation_age_ns,
            now_mono_ns=now_mono_ns,
        )
        bid = None if item is None else item.quote.bid
        if bid is None or bid <= 0:
            empty["reason"] = "missing_underlying_observation"
            empty["status"] = "empty"
            return empty
        spots[symbol] = bid
        available = getattr(item, "available_ns", None)
        received = getattr(item, "received_ns", None)
        obs = available if available is not None else received
        if obs is not None:
            underlying_obs[symbol] = int(obs)
    quotes: dict[str, object] = {}
    current_counts = _empty_current_snapshot()
    search = getattr(runtime, "search", None)
    held = runtime.position
    held_ids = () if held is None else (held,)
    thresholds = ScreeningThresholds(max_monitored=MAX_MONITORED_CONTRACTS)
    passed: set[str] = set()
    for contract in universe.contracts:
        item = runtime.state.latest(
            contract.instrument_id,
            now_ns,
            policy.max_observation_age_ns,
            now_mono_ns=now_mono_ns,
        )
        state = None if search is None else search.contract_state(contract.instrument_id)
        if item is None:
            if state is not None and state.returned:
                current_counts["stale_or_evicted"] += 1
            continue
        current_counts["fresh_observations"] += 1
        built = observational_screen_quote(
            item,
            spot=spots.get(contract.underlying),
            now_ns=now_ns,
            underlying_obs_ns=underlying_obs.get(contract.underlying),
        )
        if built is None:
            current_counts["missing_quote_fields"] += 1
            continue
        quotes[contract.instrument_id] = built
        current_counts["normalized_screen_quotes"] += 1
        if built.iv is not None and built.iv > 0:
            current_counts["valid_iv"] += 1
        if built.bid > 0 and built.ask > 0 and built.bid_size > 0 and built.ask_size > 0:
            current_counts["positive_bid_ask_size"] += 1
        if built.bid <= 0 or built.ask <= 0 or built.bid >= built.ask:
            current_counts["crossed_or_zero_bid"] += 1
        if built.ask > 0 and ((built.ask - built.bid) / built.ask) > thresholds.max_relative_spread:
            current_counts["wide_spread"] += 1
        if (
            built.quote_age_ns is None
            or built.skew_ns is None
            or built.quote_age_ns > thresholds.max_observational_age_ns
            or built.skew_ns > thresholds.max_observational_skew_ns
        ):
            current_counts["stale_or_skewed"] += 1
        rejected = evaluate_candidate(
            contract,
            built,
            now_ns=now_ns,
            cash=Decimal(str(cash)),
            thresholds=thresholds,
            require_affordability=contract.instrument_id not in held_ids,
            fees=fees,
        )
        if rejected is None:
            passed.add(contract.instrument_id)
    selected = 0
    eligible_not_selected = 0
    if quotes:
        result = screen_membership(
            universe.contracts,
            quotes,  # type: ignore[arg-type]
            now_ns=now_ns,
            cash=Decimal(str(cash)),
            thresholds=thresholds,
            held_ids=held_ids,
            fees=fees,
        )
        selected_ids = {item.contract.instrument_id for item in result.admitted}
        selected = len(selected_ids)
        eligible_not_selected = len(passed - selected_ids)
    return {
        "status": "current",
        "reason": None,
        "current_snapshot": current_counts,
        "current_screen_quotes": len(quotes),
        "passed": len(passed),
        "selected": selected,
        "eligible_not_selected": eligible_not_selected,
        "capture_ns": now_ns,
        "capture_mono_ns": now_mono_ns,
    }


def freeze_shortlist(path: Path, discovery: DiscoveryResult) -> DiscoveryResult:
    if len(discovery.shortlist) < MIN_READY_FOR_ENTRY or len(discovery.shortlist) > MAX_MONITORED_CONTRACTS:
        raise ScopeRejected(
            f"frozen membership must contain {MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS} contracts"
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(discovery.shortlist) + "\n", encoding="utf-8")
    return DiscoveryResult(
        shortlist=discovery.shortlist,
        contracts=discovery.contracts,
        frozen=True,
        screened=discovery.screened,
        rejected_count=discovery.rejected_count,
    )


def next_rule_scope_procedure() -> dict[str, object]:
    return {
        "current_scope": RULE_SCOPE_ID,
        "rule_revision": RULE_REVISION,
        "min_dte": MIN_DTE,
        "max_dte": MAX_DTE,
        "max_monitored": MAX_MONITORED_CONTRACTS,
        "auto_roll": False,
        "parameterization": (
            "Use activation.scope.parameterized_next_rule_scope(scope_id, rule_revision, ...) "
            "only after independent G5 review accepts a replacement rule. The active "
            f"{RULE_SCOPE_ID} rule stays closed until then."
        ),
        "procedure": (
            "Eligible contracts are Webull-discovered AAPL CALL/PUT standard American "
            f"physical ×100 within {MIN_DTE}–{MAX_DTE} calendar DTE. Daily membership is "
            f"screened when BBOs exist and capped at {MAX_MONITORED_CONTRACTS}. Do not expand "
            "tickers or silently widen DTE. Prior dated monthly revisions must not be reused. "
            "Standard equity_terms must come from provider metadata (no fabricated tick/expiry)."
        ),
    }


def next_dated_monthly_procedure() -> dict[str, object]:
    """Compatibility alias; dated monthly procedure is superseded by the rule scope."""
    return next_rule_scope_procedure()
