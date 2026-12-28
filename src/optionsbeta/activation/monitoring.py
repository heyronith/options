"""Stable monitored membership, separate from current entry eligibility.

Temporary quote, spread, IV, freshness, size, or affordability faults do not
remove a retained member. Entry still requires the full current screen.
These timing constants are versioned trial defaults, not optimized scores.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Mapping

from optionsbeta.activation.scope import MAX_MONITORED_CONTRACTS, MIN_READY_FOR_ENTRY
from optionsbeta.activation.screening import (
    ScreenQuote,
    ScreeningThresholds,
    evaluate_candidate,
    relative_spread,
    screen_membership,
)
from optionsbeta.core.schemas import OptionContract
from optionsbeta.market_data.sessions import MINUTE, last_rth_minute_end, regular_session, market_date
from optionsbeta.market_data.state import standard
from optionsbeta.strategy.costs import VerifiedFeeSchedule

MONITORING_POLICY_VERSION = "monitoring_retention_v1_20261228"
INITIAL_RETENTION_MINUTES = 32
MISSING_PAIR_MINUTES = 5
PERSISTENT_SCREEN_FAIL_MINUTES = 5
SPREAD_IMPROVEMENT = Decimal("0.05")
SPREAD_IMPROVEMENT_MINUTES = 5
EXIT_HEADROOM_NS = 5 * 60 * 1_000_000_000
WARMUP_MINUTES = 32
MAX_OBSERVATIONAL_AGE_NS = 2_000_000_000
MAX_OBSERVATIONAL_SKEW_NS = 1_000_000_000
MAX_REPLACEMENTS_PER_CYCLE = 1


def monitoring_policy_payload() -> dict[str, object]:
    return {
        "policy_version": MONITORING_POLICY_VERSION,
        "initial_retention_minutes": INITIAL_RETENTION_MINUTES,
        "missing_pair_minutes": MISSING_PAIR_MINUTES,
        "persistent_screen_fail_minutes": PERSISTENT_SCREEN_FAIL_MINUTES,
        "spread_improvement": str(SPREAD_IMPROVEMENT),
        "spread_improvement_minutes": SPREAD_IMPROVEMENT_MINUTES,
        "max_monitored": MAX_MONITORED_CONTRACTS,
        "min_entry_ready": MIN_READY_FOR_ENTRY,
        "exit_headroom_ns": EXIT_HEADROOM_NS,
        "warmup_minutes": WARMUP_MINUTES,
        "max_observational_age_ns": MAX_OBSERVATIONAL_AGE_NS,
        "max_observational_skew_ns": MAX_OBSERVATIONAL_SKEW_NS,
        "max_replacements_per_cycle": MAX_REPLACEMENTS_PER_CYCLE,
    }


@dataclass(frozen=True, slots=True)
class EntryVerdict:
    instrument_id: str
    eligible: bool
    reasons: tuple[str, ...]
    relative_spread: Decimal | None = None

    def dump(self) -> dict[str, object]:
        return {
            "instrument_id": self.instrument_id,
            "eligible": self.eligible,
            "reasons": list(self.reasons),
            "relative_spread": None if self.relative_spread is None else str(self.relative_spread),
        }


@dataclass
class MemberMonitor:
    instrument_id: str
    admitted_ns: int
    last_valid_pair_ns: int | None = None
    missing_pair_minutes: int = 0
    screen_fail_since_ns: int | None = None
    spread_advantage_since_ns: int | None = None
    spread_challenger_id: str | None = None
    pair_seen_minute_end_ns: int | None = None
    last_valid_pair_available_ns: int | None = None
    last_spread: Decimal | None = None
    valid_pair_minutes: int = 0


@dataclass
class MonitoringState:
    members: dict[str, MemberMonitor] = field(default_factory=dict)
    last_complete_minute_end_ns: int | None = None
    replacements: int = 0
    removals: int = 0
    retained_ineligible: int = 0
    missing_pair_replacements: int = 0
    screen_fail_replacements: int = 0
    spread_replacements: int = 0

    def dump_aggregates(
        self,
        *,
        ineligible_now: int | None = None,
        now_ns: int | None = None,
        option_points: Mapping[str, int] | None = None,
    ) -> dict[str, object]:
        ages = []
        missing = []
        since_pair = []
        valid_pair_members = 0
        if now_ns is not None:
            for member in self.members.values():
                ages.append(max(0, now_ns - member.admitted_ns))
                missing.append(member.missing_pair_minutes)
                if member.last_valid_pair_ns is not None:
                    since_pair.append(max(0, now_ns - member.last_valid_pair_ns))
                    valid_pair_members += 1
        points = [int(value) for value in (option_points or {}).values()]
        return {
            "policy_version": MONITORING_POLICY_VERSION,
            "monitored": len(self.members),
            "replacements": self.replacements,
            "removals": self.removals,
            "retained_ineligible": self.retained_ineligible if ineligible_now is None else ineligible_now,
            "missing_pair_replacements": self.missing_pair_replacements,
            "screen_fail_replacements": self.screen_fail_replacements,
            "spread_replacements": self.spread_replacements,
            "retention_age_ns_max": None if not ages else max(ages),
            "missing_pair_minutes_max": None if not missing else max(missing),
            "time_since_valid_pair_ns_max": None if not since_pair else max(since_pair),
            "valid_pair_members": valid_pair_members,
            "contiguous_iv_mid_min": None if not points else min(points),
            "contiguous_iv_mid_max": None if not points else max(points),
        }

    def copy(self) -> "MonitoringState":
        copied = MonitoringState(
            last_complete_minute_end_ns=self.last_complete_minute_end_ns,
            replacements=self.replacements,
            removals=self.removals,
            retained_ineligible=self.retained_ineligible,
            missing_pair_replacements=self.missing_pair_replacements,
            screen_fail_replacements=self.screen_fail_replacements,
            spread_replacements=self.spread_replacements,
        )
        copied.members = {
            instrument_id: MemberMonitor(
                instrument_id=member.instrument_id,
                admitted_ns=member.admitted_ns,
                last_valid_pair_ns=member.last_valid_pair_ns,
                missing_pair_minutes=member.missing_pair_minutes,
                screen_fail_since_ns=member.screen_fail_since_ns,
                spread_advantage_since_ns=member.spread_advantage_since_ns,
                spread_challenger_id=member.spread_challenger_id,
                pair_seen_minute_end_ns=member.pair_seen_minute_end_ns,
                last_valid_pair_available_ns=member.last_valid_pair_available_ns,
                last_spread=member.last_spread,
                valid_pair_minutes=member.valid_pair_minutes,
            )
            for instrument_id, member in self.members.items()
        }
        return copied


def usable_warmup_pair(quote: ScreenQuote | None) -> bool:
    """Causal IV/mid collection gate. Spread and affordability are entry-only."""
    if quote is None:
        return False
    if quote.bid <= 0 or quote.ask <= 0 or quote.bid_size <= 0 or quote.ask_size <= 0:
        return False
    if quote.bid >= quote.ask:
        return False
    if quote.iv is None or quote.iv <= 0:
        return False
    if quote.quote_age_ns is None or quote.skew_ns is None:
        return False
    if quote.quote_age_ns > MAX_OBSERVATIONAL_AGE_NS or quote.skew_ns > MAX_OBSERVATIONAL_SKEW_NS:
        return False
    return True


def hard_invalid(
    contract: OptionContract | None,
    *,
    now_ns: int,
    expected_underlying_id: str | None = None,
) -> str | None:
    if contract is None:
        return "missing_identity"
    if not standard(contract):
        return "nonstandard_or_untradable"
    if contract.equity_terms is None:
        return "unknown_or_nonstandard_terms"
    if expected_underlying_id and contract.equity_terms.underlying_id != expected_underlying_id:
        return "identity_conflict"
    if now_ns >= contract.decision_end_ns:
        return "expired_or_past_decision_end"
    if contract.decision_end_ns - now_ns < EXIT_HEADROOM_NS:
        return "insufficient_horizon_or_exit_headroom"
    session = regular_session(market_date(now_ns))
    if session is None or now_ns >= session.close_ns or session.close_ns - now_ns < EXIT_HEADROOM_NS:
        return "insufficient_horizon_or_exit_headroom"
    return None


def entry_verdict(
    contract: OptionContract,
    quote: ScreenQuote | None,
    *,
    now_ns: int,
    cash: Decimal,
    fees: VerifiedFeeSchedule | None,
    thresholds: ScreeningThresholds | None = None,
) -> EntryVerdict:
    thr = thresholds or ScreeningThresholds()
    if quote is None:
        return EntryVerdict(contract.instrument_id, False, ("missing_current_observation",))
    fault = evaluate_candidate(
        contract,
        quote,
        now_ns=now_ns,
        cash=cash,
        thresholds=thr,
        require_affordability=True,
        fees=fees,
    )
    spread = relative_spread(bid=quote.bid, ask=quote.ask)
    if fault is None:
        return EntryVerdict(contract.instrument_id, True, (), spread)
    return EntryVerdict(contract.instrument_id, False, (fault.value,), spread)


def remaining_warmup_headroom_ok(
    now_ns: int,
    *,
    contract: OptionContract | None = None,
    authorized_deadline_ns: int | None = None,
    expected_underlying_id: str | None = None,
) -> bool:
    if contract is not None and hard_invalid(
        contract, now_ns=now_ns, expected_underlying_id=expected_underlying_id
    ):
        return False
    session = regular_session(market_date(now_ns))
    if session is None or now_ns >= session.close_ns:
        return False
    deadline = session.close_ns
    if contract is not None:
        deadline = min(deadline, contract.decision_end_ns)
    if authorized_deadline_ns is not None:
        deadline = min(deadline, int(authorized_deadline_ns))
    return deadline - now_ns >= (WARMUP_MINUTES * MINUTE + EXIT_HEADROOM_NS)


def _ensure_member(state: MonitoringState, instrument_id: str, now_ns: int) -> MemberMonitor:
    current = state.members.get(instrument_id)
    if current is None:
        current = MemberMonitor(instrument_id=instrument_id, admitted_ns=now_ns)
        state.members[instrument_id] = current
    return current


def _advance_minute_counters(state: MonitoringState, now_ns: int) -> None:
    complete = last_rth_minute_end(now_ns)
    if complete is None:
        return
    previous = state.last_complete_minute_end_ns
    if previous is None:
        state.last_complete_minute_end_ns = complete
        return
    if complete <= previous:
        return
    steps = int((complete - previous) // MINUTE)
    for member in state.members.values():
        seen = member.pair_seen_minute_end_ns
        if seen is not None and seen >= complete:
            member.missing_pair_minutes = 0
            member.valid_pair_minutes += 1
        elif seen is not None and seen >= previous:
            missed_after = int((complete - seen) // MINUTE)
            member.missing_pair_minutes = max(0, missed_after)
            if missed_after == 0:
                member.valid_pair_minutes += 1
        else:
            member.missing_pair_minutes += max(1, steps)
        member.pair_seen_minute_end_ns = None if member.pair_seen_minute_end_ns != complete else complete
    state.last_complete_minute_end_ns = complete


def observation_available_ns(quote: ScreenQuote | None, now_ns: int) -> int | None:
    if quote is None or quote.quote_age_ns is None:
        return None
    return now_ns - int(quote.quote_age_ns)


def note_valid_pair(
    state: MonitoringState,
    instrument_id: str,
    now_ns: int,
    *,
    available_ns: int | None = None,
) -> None:
    member = state.members.get(instrument_id)
    if member is None:
        return
    observed_ns = now_ns if available_ns is None else int(available_ns)
    if observed_ns > now_ns:
        return
    # Bind pair evidence to the causal observation minute, not the capture clock.
    # A still-fresh quote from the previous minute must not invent the new minute.
    minute_end = ((observed_ns // MINUTE) + 1) * MINUTE
    if member.last_valid_pair_available_ns == observed_ns and member.pair_seen_minute_end_ns == minute_end:
        member.last_valid_pair_ns = now_ns
        return
    member.last_valid_pair_ns = now_ns
    member.last_valid_pair_available_ns = observed_ns
    member.pair_seen_minute_end_ns = minute_end
    complete = last_rth_minute_end(now_ns)
    if complete is not None and member.pair_seen_minute_end_ns == complete:
        member.missing_pair_minutes = 0


def select_monitored_membership(
    contracts: tuple[OptionContract, ...],
    quotes: Mapping[str, ScreenQuote],
    *,
    now_ns: int,
    cash: Decimal,
    fees: VerifiedFeeSchedule | None,
    prior_ids: tuple[str, ...],
    held_ids: tuple[str, ...] = (),
    pending_ids: tuple[str, ...] = (),
    known: Mapping[str, OptionContract] | None = None,
    state: MonitoringState | None = None,
    option_points: Mapping[str, int] | None = None,
    expected_underlying_id: str | None = None,
    authorized_deadline_ns: int | None = None,
    thresholds: ScreeningThresholds | None = None,
    capacity: int = MAX_MONITORED_CONTRACTS,
) -> tuple[tuple[OptionContract, ...], MonitoringState, dict[str, EntryVerdict]]:
    """Retain monitored members across transient screen failures.

    Initial admission still requires a current full screen. Replacement after
    retention requires a currently fully screened affordable challenger.
    """
    thr = thresholds or ScreeningThresholds(max_monitored=capacity)
    policy = state or MonitoringState()
    by_id = {item.instrument_id: item for item in contracts}
    if known:
        for instrument_id, contract in known.items():
            by_id.setdefault(instrument_id, contract)
    verdicts = {
        instrument_id: entry_verdict(
            by_id[instrument_id],
            quotes.get(instrument_id),
            now_ns=now_ns,
            cash=cash,
            fees=fees,
            thresholds=thr,
        )
        for instrument_id in by_id
    }
    _advance_minute_counters(policy, now_ns)
    pinned = tuple(dict.fromkeys((*held_ids, *pending_ids)))
    retained: list[str] = []
    for instrument_id in (*pinned, *prior_ids):
        if instrument_id in retained:
            continue
        contract = by_id.get(instrument_id)
        hard = hard_invalid(contract, now_ns=now_ns, expected_underlying_id=expected_underlying_id)
        if hard and instrument_id not in pinned:
            policy.removals += 1
            policy.members.pop(instrument_id, None)
            continue
        if contract is None and instrument_id not in pinned:
            policy.removals += 1
            policy.members.pop(instrument_id, None)
            continue
        retained.append(instrument_id)
        member = _ensure_member(policy, instrument_id, now_ns)
        quote = quotes.get(instrument_id)
        if usable_warmup_pair(quote):
            note_valid_pair(
                policy,
                instrument_id,
                now_ns,
                available_ns=observation_available_ns(quote, now_ns),
            )
        verdict = verdicts.get(instrument_id)
        if verdict is not None and verdict.eligible:
            member.screen_fail_since_ns = None
            member.last_spread = verdict.relative_spread
        else:
            if member.screen_fail_since_ns is None:
                member.screen_fail_since_ns = now_ns
            if verdict is not None:
                member.last_spread = verdict.relative_spread

    screened = screen_membership(
        tuple(by_id[item] for item in by_id),
        dict(quotes),
        now_ns=now_ns,
        cash=cash,
        thresholds=ScreeningThresholds(max_monitored=capacity),
        held_ids=(),
        pending_ids=(),
        prior_monitored=tuple(retained),
        fees=fees,
    )
    def _replacement_ok(instrument_id: str) -> bool:
        return remaining_warmup_headroom_ok(
            now_ns,
            contract=by_id.get(instrument_id),
            authorized_deadline_ns=authorized_deadline_ns,
            expected_underlying_id=expected_underlying_id,
        )

    challengers = [
        item.contract.instrument_id
        for item in screened.admitted
        if item.contract.instrument_id not in retained
        and item.contract.instrument_id not in pinned
        and _replacement_ok(item.contract.instrument_id)
    ]

    def _challenger() -> str | None:
        return challengers[0] if challengers else None

    # Fill vacant seats from a current full screen. Never force nearest strikes.
    # New challengers still need a full warmup plus exit headroom before the cutoff.
    for instrument_id in challengers:
        if len(retained) >= capacity:
            break
        if instrument_id not in retained:
            retained.append(instrument_id)
            _ensure_member(policy, instrument_id, now_ns)
            quote = quotes.get(instrument_id)
            if usable_warmup_pair(quote):
                note_valid_pair(
                    policy,
                    instrument_id,
                    now_ns,
                    available_ns=observation_available_ns(quote, now_ns),
                )

    replacements_this_cycle = 0

    def _replace(old_id: str, new_id: str, reason: str) -> bool:
        nonlocal replacements_this_cycle
        if old_id in pinned or new_id in retained:
            return False
        if replacements_this_cycle >= MAX_REPLACEMENTS_PER_CYCLE:
            return False
        if not _replacement_ok(new_id):
            return False
        retained[retained.index(old_id)] = new_id
        policy.members.pop(old_id, None)
        _ensure_member(policy, new_id, now_ns)
        policy.replacements += 1
        replacements_this_cycle += 1
        if reason == "missing_pair":
            policy.missing_pair_replacements += 1
        elif reason == "screen_fail":
            policy.screen_fail_replacements += 1
        elif reason == "spread":
            policy.spread_replacements += 1
        quote = quotes.get(new_id)
        if usable_warmup_pair(quote):
            note_valid_pair(
                policy,
                new_id,
                now_ns,
                available_ns=observation_available_ns(quote, now_ns),
            )
        return True

    initial_ns = INITIAL_RETENTION_MINUTES * MINUTE
    fail_ns = PERSISTENT_SCREEN_FAIL_MINUTES * MINUTE
    spread_ns = SPREAD_IMPROVEMENT_MINUTES * MINUTE
    points = option_points or {}

    missing_victims = []
    for instrument_id in retained:
        if instrument_id in pinned:
            continue
        member = policy.members.get(instrument_id)
        if member is None:
            continue
        if member.missing_pair_minutes >= MISSING_PAIR_MINUTES:
            missing_victims.append((member.missing_pair_minutes, instrument_id))
    missing_victims.sort(reverse=True)
    for _, instrument_id in missing_victims:
        challenger = _challenger()
        if challenger and _replacement_ok(challenger):
            if _replace(instrument_id, challenger, "missing_pair"):
                challengers = [item for item in challengers if item != challenger]
                break
        # Otherwise keep the recoverable member monitored.

    if replacements_this_cycle == 0:
        fail_victims = []
        spread_victims = []
        for instrument_id in retained:
            if instrument_id in pinned:
                continue
            member = policy.members.get(instrument_id)
            if member is None:
                continue
            age = now_ns - member.admitted_ns
            if age < initial_ns:
                member.spread_advantage_since_ns = None
                member.spread_challenger_id = None
                continue
            challenger = _challenger()
            verdict = verdicts.get(instrument_id)
            currently_eligible = bool(verdict is not None and verdict.eligible)
            if (
                challenger
                and member.screen_fail_since_ns is not None
                and now_ns - member.screen_fail_since_ns >= fail_ns
            ):
                fail_victims.append(
                    (
                        0 if not currently_eligible else 1,
                        int(points.get(instrument_id, 0)),
                        member.screen_fail_since_ns,
                        instrument_id,
                    )
                )
                continue
            challenger_verdict = None if challenger is None else verdicts.get(challenger)
            spread_better = bool(
                challenger
                and challenger_verdict is not None
                and challenger_verdict.eligible
                and challenger_verdict.relative_spread is not None
                and member.last_spread is not None
                and challenger_verdict.relative_spread + SPREAD_IMPROVEMENT < member.last_spread
            )
            if spread_better:
                if member.spread_challenger_id != challenger:
                    member.spread_challenger_id = challenger
                    member.spread_advantage_since_ns = now_ns
                elif member.spread_advantage_since_ns is None:
                    member.spread_advantage_since_ns = now_ns
                elif now_ns - member.spread_advantage_since_ns >= spread_ns:
                    spread_victims.append(
                        (
                            0 if not currently_eligible else 1,
                            int(points.get(instrument_id, 0)),
                            -(member.last_spread or Decimal("0")),
                            instrument_id,
                        )
                    )
            else:
                member.spread_advantage_since_ns = None
                member.spread_challenger_id = None
        fail_victims.sort()
        spread_victims.sort()
        chosen = fail_victims[0][-1] if fail_victims else (spread_victims[0][-1] if spread_victims else None)
        reason = "screen_fail" if fail_victims else "spread"
        challenger = _challenger()
        if chosen and challenger:
            if _replace(chosen, challenger, reason):
                challengers = [item for item in challengers if item != challenger]

    keep = set(retained) | set(pinned)
    for instrument_id in list(policy.members):
        if instrument_id not in keep:
            policy.members.pop(instrument_id, None)

    ordered_ids = list(dict.fromkeys((*pinned, *retained)))[:capacity]
    selected = tuple(by_id[item] for item in ordered_ids if item in by_id)
    return selected, policy, {item: verdicts[item] for item in verdicts}
