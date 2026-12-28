"""Deterministic budget-aware discovery search. Estimates schedule work; they never admit contracts."""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING, Iterable, Mapping, Sequence

from optionsbeta.activation.scope import UNDERLYING
from optionsbeta.core.schemas import OptionContract, OptionRight

if TYPE_CHECKING:
    from optionsbeta.strategy.costs import VerifiedFeeSchedule

SEARCH_CONFIG_VERSION = "discovery_search_v1_20261224"
DISCOVERY_SEARCH_BUDGET_S = 180.0
HARD_ALL_IN_CAP = Decimal("50.00")
BATCH_LIMIT = 20
PROMISING_REASONS = frozenset(
    {
        "eligible",
        "eligible_not_selected",
        "unaffordable_vs_cash_risk",
        "relative_spread_above_threshold",
    }
)
TERMINAL_REASONS = frozenset(
    {
        "unknown_or_nonstandard_terms",
        "insufficient_horizon_or_exit_headroom",
    }
)
RETRYABLE_REASONS = frozenset(
    {
        "not_yet_queried",
        "absent_unreturned",
        "missing_quote_fields",
        "missing_two_sided_bbo",
        "stale_or_skewed",
        "missing_current_observation",
        "nonpositive_bbo_or_size",
        "crossed_book",
        "missing_valid_iv",
    }
)


@dataclass(slots=True)
class ContractSearchState:
    instrument_id: str
    queued: bool = False
    attempts: int = 0
    returned: bool = False
    usable: bool = False
    ever_normalized: bool = False
    ever_usable: bool = False
    last_returned_ns: int | None = None
    retryable: bool = False
    promising: bool = False
    terminal: bool = False
    last_reason: str = "not_yet_queried"


@dataclass(slots=True)
class RankHint:
    instrument_id: str
    likely_affordable: bool
    intrinsic_unaffordable: bool
    moneyness: Decimal
    expiry_ns: int
    right: str
    strike: Decimal


def effective_all_in_budget(cash: Decimal, *, hard_cap: Decimal = HARD_ALL_IN_CAP) -> Decimal:
    if cash < 0:
        return Decimal("0")
    return min(cash, hard_cap)


def max_affordable_ask(
    *,
    cash: Decimal,
    multiplier: int,
    fees: "VerifiedFeeSchedule | None",
) -> Decimal:
    """Maximum ask that can clear the unchanged all-in screen, before tick rounding."""
    budget = effective_all_in_budget(cash)
    fee = Decimal("0") if fees is None else fees.round_trip_total(1)
    remaining = budget - fee
    if remaining <= 0 or multiplier <= 0:
        return Decimal("0")
    return remaining / Decimal(multiplier)


def conservative_intrinsic(
    contract: OptionContract,
    *,
    spot_bid: Decimal | None,
    spot_ask: Decimal | None,
) -> Decimal | None:
    """American physical intrinsic lower bound from a causal underlying book."""
    if contract.right == OptionRight.CALL:
        if spot_bid is None or spot_bid <= 0:
            return None
        return max(spot_bid - contract.strike, Decimal("0"))
    if spot_ask is None or spot_ask <= 0:
        return None
    return max(contract.strike - spot_ask, Decimal("0"))


def rank_hint(
    contract: OptionContract,
    *,
    spot_bid: Decimal | None,
    spot_ask: Decimal | None,
    cash: Decimal,
    fees: "VerifiedFeeSchedule | None",
) -> RankHint:
    multiplier = int(contract.contract_multiplier or 100)
    intrinsic = conservative_intrinsic(contract, spot_bid=spot_bid, spot_ask=spot_ask)
    budget = effective_all_in_budget(cash)
    intrinsic_cost = None if intrinsic is None else intrinsic * Decimal(multiplier)
    if intrinsic_cost is not None and fees is not None:
        intrinsic_cost += fees.round_trip_total(1)
    intrinsic_unaffordable = bool(intrinsic_cost is not None and intrinsic_cost > budget)
    spot = spot_bid if contract.right == OptionRight.CALL else spot_ask
    if spot is None or spot <= 0:
        moneyness = Decimal("0")
    elif contract.right == OptionRight.CALL:
        moneyness = (contract.strike / spot) - Decimal("1")
    else:
        moneyness = Decimal("1") - (contract.strike / spot)
    # Near-budget OTM is preferred as a scheduling hint only. Deep ITM that
    # already fails the intrinsic lower bound is deprioritized, never excluded.
    likely_affordable = (not intrinsic_unaffordable) and moneyness >= Decimal("0")
    return RankHint(
        instrument_id=contract.instrument_id,
        likely_affordable=likely_affordable,
        intrinsic_unaffordable=intrinsic_unaffordable,
        moneyness=moneyness,
        expiry_ns=contract.expiration_timestamp_ns,
        right=str(contract.right),
        strike=contract.strike,
    )


def _hint_key(hint: RankHint) -> tuple:
    # Prefer likely-affordable near-ATM OTM, then other OTM, then ITM.
    otm_distance = hint.moneyness if hint.moneyness >= 0 else Decimal("1000") + abs(hint.moneyness)
    return (
        0 if hint.likely_affordable else 1,
        1 if hint.intrinsic_unaffordable else 0,
        otm_distance,
        hint.expiry_ns,
        hint.strike,
        hint.instrument_id,
    )


def stratified_order(hints: Sequence[RankHint]) -> tuple[RankHint, ...]:
    """Round-robin across direction and expiry so search does not collapse onto 0DTE."""
    buckets: dict[tuple[str, int], list[RankHint]] = defaultdict(list)
    for hint in hints:
        buckets[(hint.right, hint.expiry_ns)].append(hint)
    for group in buckets.values():
        group.sort(key=_hint_key)
    keys = sorted(buckets, key=lambda item: (item[1], item[0]))
    ordered: list[RankHint] = []
    depth = 0
    while len(ordered) < len(hints):
        added = False
        for key in keys:
            group = buckets[key]
            if depth < len(group):
                ordered.append(group[depth])
                added = True
        if not added:
            break
        depth += 1
    return tuple(ordered)


class DiscoverySearch:
    """Unique-first chain coverage with later targeted rechecks. Transient RAM only."""

    def __init__(self) -> None:
        self.version = SEARCH_CONFIG_VERSION
        self.epoch: tuple[str, ...] = ()
        self.epoch_id = 0
        self._states: dict[str, ContractSearchState] = {}
        self._by_id: dict[str, OptionContract] = {}
        self._by_symbol: dict[str, str] = {}
        self._hints: dict[str, RankHint] = {}
        self._order: tuple[str, ...] = ()
        self._rank_index: dict[str, int] = {}
        self._last_batch: tuple[str, ...] = ()
        self._awaiting: tuple[str, ...] = ()
        self.unique_attempted = 0
        self.unique_returned = 0
        self.unique_normalized = 0
        self.unique_ever_usable = 0
        self.unique_usable = 0
        self.latest_usable = 0
        self.poll_rows_received = 0
        self.normalized_adapter_rows = 0
        self.identity_validated_rows = 0
        self.absent_rows = 0
        self.rejected_or_suppressed_rows = 0
        self.batches = 0
        self.rejected_batches = 0
        self.retries = 0
        self.time_to_first_eligible_s: float | None = None
        self.service_ns: deque[int] = deque(maxlen=640)

    def bind_chain(self, contracts: Sequence[OptionContract]) -> None:
        epoch = tuple(sorted(contract.instrument_id for contract in contracts))
        if epoch == self.epoch:
            self._by_id = {contract.instrument_id: contract for contract in contracts}
            self._by_symbol = {contract.option_symbol: contract.instrument_id for contract in contracts}
            return
        self.epoch = epoch
        self.epoch_id += 1
        self._by_id = {contract.instrument_id: contract for contract in contracts}
        self._by_symbol = {contract.option_symbol: contract.instrument_id for contract in contracts}
        self._states = {instrument_id: ContractSearchState(instrument_id) for instrument_id in epoch}
        self._hints = {}
        self._order = epoch
        self._rank_index = {instrument_id: index for index, instrument_id in enumerate(epoch)}
        self._last_batch = ()
        self._awaiting = ()
        self.unique_attempted = 0
        self.unique_returned = 0
        self.unique_normalized = 0
        self.unique_ever_usable = 0
        self.unique_usable = 0
        self.latest_usable = 0
        self.poll_rows_received = 0
        self.normalized_adapter_rows = 0
        self.identity_validated_rows = 0
        self.absent_rows = 0
        self.rejected_or_suppressed_rows = 0
        self.batches = 0
        self.rejected_batches = 0
        self.retries = 0
        self.time_to_first_eligible_s = None
        self.service_ns = deque(maxlen=640)

    def contract_state(self, instrument_id: str) -> ContractSearchState | None:
        return self._states.get(instrument_id)

    def rank(
        self,
        *,
        spot_bid: Decimal | None,
        spot_ask: Decimal | None,
        cash: Decimal,
        fees: "VerifiedFeeSchedule | None",
    ) -> None:
        hints = [
            rank_hint(contract, spot_bid=spot_bid, spot_ask=spot_ask, cash=cash, fees=fees)
            for contract in self._by_id.values()
            if contract.underlying == UNDERLYING
        ]
        ordered = stratified_order(hints)
        self._hints = {hint.instrument_id: hint for hint in ordered}
        self._order = tuple(hint.instrument_id for hint in ordered)
        self._rank_index = {instrument_id: index for index, instrument_id in enumerate(self._order)}

    def first_pass_complete(self) -> bool:
        return bool(self.epoch) and all(state.attempts > 0 for state in self._states.values())

    def select_probes(
        self,
        *,
        reserved_ids: Iterable[str],
        limit: int,
    ) -> tuple[OptionContract, ...]:
        reserved = {item for item in reserved_ids if item}
        seats = max(0, min(limit, BATCH_LIMIT - len(reserved)))
        if seats <= 0:
            self._last_batch = ()
            self._awaiting = ()
            for state in self._states.values():
                state.queued = False
            return ()
        if self._awaiting:
            held = tuple(
                self._by_id[instrument_id]
                for instrument_id in self._awaiting
                if instrument_id in self._by_id and instrument_id not in reserved
            )
            if held:
                chosen = held[:seats]
                self._last_batch = tuple(item.instrument_id for item in chosen)
                return chosen
            self._awaiting = ()
        chosen: list[str] = []

        def take(predicate) -> None:
            for instrument_id in self._fair_ids():
                if len(chosen) >= seats:
                    return
                if instrument_id in reserved or instrument_id in chosen:
                    continue
                state = self._states[instrument_id]
                if state.terminal:
                    continue
                if predicate(state):
                    chosen.append(instrument_id)

        take(lambda state: state.attempts == 0)
        if self.first_pass_complete():
            for instrument_id in self._recheck_ids():
                if len(chosen) >= seats:
                    break
                if instrument_id in reserved or instrument_id in chosen:
                    continue
                if self._states[instrument_id].terminal:
                    continue
                chosen.append(instrument_id)
        else:
            take(lambda state: state.promising)
            take(lambda state: state.retryable and state.returned)
            take(lambda state: state.retryable)
            take(lambda _state: True)
        for state in self._states.values():
            state.queued = state.instrument_id in chosen
        self._last_batch = tuple(chosen)
        self._awaiting = tuple(chosen)
        return tuple(self._by_id[instrument_id] for instrument_id in chosen)

    def note_poll(
        self,
        *,
        requested_symbols: Sequence[str],
        received_symbols: Sequence[str],
        usable_symbols: Sequence[str] = (),
        now_ns: int,
        rows_received: int | None = None,
        service_ns: int | None = None,
        attempts: int = 1,
        outcomes: Sequence[str] = (),
        batch_rejected: bool = False,
    ) -> None:
        received = set(received_symbols)
        usable = set(usable_symbols)
        normalized = len(received_symbols) if rows_received is None else rows_received
        self.normalized_adapter_rows += normalized
        self.identity_validated_rows += len(received_symbols)
        self.poll_rows_received += normalized
        self.batches += 1
        if batch_rejected:
            self.rejected_batches += 1
        if attempts > 1:
            self.retries += attempts - 1
        if service_ns is not None and service_ns >= 0:
            self.service_ns.append(int(service_ns))
        _ = outcomes
        requested_ids = {
            self._by_symbol[symbol] for symbol in requested_symbols if symbol in self._by_symbol
        }
        for symbol in requested_symbols:
            instrument_id = self._by_symbol.get(symbol)
            if instrument_id is None:
                continue
            state = self._states[instrument_id]
            state.attempts += 1
            state.queued = False
            if symbol in received:
                state.returned = True
                state.ever_normalized = True
                state.last_returned_ns = now_ns
                state.usable = symbol in usable
                if symbol in usable:
                    state.ever_usable = True
                else:
                    self.rejected_or_suppressed_rows += 1
                state.retryable = symbol not in usable
                state.last_reason = "returned" if symbol in usable else "returned_unusable"
            else:
                state.usable = False
                state.retryable = True
                if batch_rejected:
                    state.last_reason = "returned_unusable"
                    self.rejected_or_suppressed_rows += 1
                else:
                    state.last_reason = "absent_unreturned"
                    self.absent_rows += 1
        if self._awaiting and set(self._awaiting) & requested_ids:
            self._awaiting = ()
        self.unique_attempted = sum(1 for state in self._states.values() if state.attempts)
        self.unique_returned = sum(1 for state in self._states.values() if state.returned)
        self.unique_normalized = sum(1 for state in self._states.values() if state.ever_normalized)
        self.unique_ever_usable = sum(1 for state in self._states.values() if state.ever_usable)
        self.latest_usable = sum(1 for state in self._states.values() if state.usable)
        self.unique_usable = self.unique_ever_usable

    def note_screen(
        self,
        *,
        exclusive_reasons: Mapping[str, str],
        eligible_ids: Sequence[str],
        elapsed_s: float | None = None,
    ) -> None:
        eligible = set(eligible_ids)
        if eligible and self.time_to_first_eligible_s is None and elapsed_s is not None:
            self.time_to_first_eligible_s = elapsed_s
        for instrument_id, reason in exclusive_reasons.items():
            state = self._states.get(instrument_id)
            if state is None:
                continue
            state.last_reason = reason
            if reason in PROMISING_REASONS:
                state.promising = True
            elif reason in TERMINAL_REASONS:
                state.promising = False
            state.terminal = reason in TERMINAL_REASONS
            if reason in RETRYABLE_REASONS or reason == "eligible_not_selected":
                state.retryable = True
            elif instrument_id in eligible:
                state.retryable = False
                state.promising = True

    def diagnostics(self) -> dict[str, object]:
        reasons: dict[str, int] = defaultdict(int)
        queued = 0
        retryable = 0
        terminal = 0
        promising = 0
        for state in self._states.values():
            reasons[state.last_reason] += 1
            queued += int(state.queued)
            retryable += int(state.retryable)
            terminal += int(state.terminal)
            promising += int(state.promising)
        not_yet = sum(1 for state in self._states.values() if state.attempts == 0)
        services = tuple(self.service_ns)
        return {
            "search_version": self.version,
            "chain_epoch": self.epoch_id,
            "chain_epoch_size": len(self.epoch),
            "in_scope": len(self.epoch),
            "unique_attempted": self.unique_attempted,
            "unique_returned": self.unique_returned,
            "unique_normalized": self.unique_normalized,
            "unique_ever_usable": self.unique_ever_usable,
            "unique_usable": self.unique_ever_usable,
            "latest_usable": getattr(self, "latest_usable", 0),
            "not_yet_queried": not_yet,
            "queued": queued,
            "retryable": retryable,
            "terminal": terminal,
            "promising": promising,
            "poll_rows_received": self.poll_rows_received,
            "normalized_adapter_rows": self.normalized_adapter_rows,
            "identity_validated_rows": self.identity_validated_rows,
            "absent_rows": self.absent_rows,
            "rejected_or_suppressed_rows": self.rejected_or_suppressed_rows,
            "search_batches": self.batches,
            "rejected_batches": self.rejected_batches,
            "poll_retries": self.retries,
            "row_coverage_note": (
                "normalized_adapter_rows counts adapter-normalized snapshot rows, "
                "not raw HTTP rows; rejected batches are not raw provider coverage"
            ),
            "time_to_first_eligible_s": self.time_to_first_eligible_s,
            "exclusive_reasons": dict(sorted(reasons.items())),
            "exclusive_reason_denominator": len(self.epoch),
            "last_probe_count": len(self._last_batch),
            "awaiting_batch": bool(self._awaiting),
            "first_pass_complete": not_yet == 0 and bool(self.epoch),
            "service_latency_ns": _latency_summary(services),
        }

    def _recheck_ids(self) -> tuple[str, ...]:
        ranked = self._order or self.epoch
        rank_index = self._rank_index
        return tuple(
            sorted(
                ranked,
                key=lambda instrument_id: (
                    self._states[instrument_id].attempts,
                    0
                    if self._states[instrument_id].promising
                    else 1
                    if self._states[instrument_id].retryable
                    else 2,
                    rank_index.get(instrument_id, len(ranked)),
                    instrument_id,
                ),
            )
        )

    def _fair_ids(self) -> tuple[str, ...]:
        # Unique-first uses ranked order. After attempts, fewer attempts win so
        # lower-ranked names are not starved; ranked order remains the tie-break.
        ranked = self._order or self.epoch
        rank_index = self._rank_index
        return tuple(
            sorted(
                ranked,
                key=lambda instrument_id: (
                    self._states[instrument_id].attempts,
                    rank_index.get(instrument_id, len(ranked)),
                    instrument_id,
                ),
            )
        )


def _latency_summary(values: Sequence[int]) -> dict[str, int | None]:
    if not values:
        return {"count": 0, "p50_ns": None, "p95_ns": None, "max_ns": None}
    ordered = sorted(values)
    return {
        "count": len(ordered),
        "p50_ns": ordered[_percentile_index(len(ordered), 50)],
        "p95_ns": ordered[_percentile_index(len(ordered), 95)],
        "max_ns": ordered[-1],
    }


def _percentile_index(count: int, percentile: int) -> int:
    if count <= 1:
        return 0
    return min(count - 1, max(0, int(round((percentile / 100) * (count - 1)))))


def exclusive_screen_reason(
    *,
    queried: bool,
    returned: bool,
    has_observation: bool,
    missing_fields: bool,
    screen_fault: str | None,
    eligible: bool,
    eligible_not_selected: bool = False,
) -> str:
    if eligible:
        return "eligible"
    if eligible_not_selected:
        return "eligible_not_selected"
    if not queried:
        return "not_yet_queried"
    if not returned:
        return "absent_unreturned"
    if not has_observation:
        return "missing_current_observation"
    if missing_fields:
        return "missing_quote_fields"
    if screen_fault:
        return screen_fault
    return "missing_two_sided_bbo"


def independent_gate_failures(
    *,
    bid: Decimal | None,
    ask: Decimal | None,
    bid_size: int | None,
    ask_size: int | None,
    iv: Decimal | None,
    quote_age_ns: int | None,
    skew_ns: int | None,
    all_in: Decimal | None,
    cash: Decimal,
    max_all_in: Decimal,
    max_spread: Decimal,
    max_age_ns: int,
    max_skew_ns: int,
    headroom_ok: bool,
    terms_ok: bool,
) -> tuple[str, ...]:
    """Count every failed gate. Affordability does not hide a liquidity fault."""
    failed: list[str] = []
    if not terms_ok:
        failed.append("unknown_or_nonstandard_terms")
    if bid is None or ask is None or bid_size is None or ask_size is None:
        failed.append("missing_quote_fields")
        return tuple(failed)
    if bid <= 0 or ask <= 0 or bid_size <= 0 or ask_size <= 0:
        failed.append("nonpositive_bbo_or_size")
    if bid >= ask:
        failed.append("crossed_book")
    if quote_age_ns is None or skew_ns is None or quote_age_ns > max_age_ns or skew_ns > max_skew_ns:
        failed.append("stale_or_skewed")
    if iv is None or iv <= 0:
        failed.append("missing_valid_iv")
    if not headroom_ok:
        failed.append("insufficient_horizon_or_exit_headroom")
    if all_in is not None and (all_in > max_all_in or all_in > cash):
        failed.append("unaffordable_vs_cash_risk")
    if ask > 0:
        spread = (ask - bid) / ask
        if spread > max_spread:
            failed.append("relative_spread_above_threshold")
    return tuple(failed)
