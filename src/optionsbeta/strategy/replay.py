"""Exact as-of replay of recorded frames, arrivals, and membership."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from optionsbeta.strategy.fills import FRESH_NS, SKEW_NS
from optionsbeta.strategy.types import ResearchBook


class ReplayInvalid(ValueError):
    """Missing sequence or lookahead invalidates exact replay."""


@dataclass(frozen=True, slots=True)
class ReplayArrival:
    sequence: int
    available_ns: int
    instrument_id: str
    bid: str | Decimal | None = None
    ask: str | Decimal | None = None
    bid_size: int = 0
    ask_size: int = 0
    source_ns: int | None = None
    quote_time_ns: int | None = None
    request_ns: int | None = None
    receipt_ns: int | None = None
    clock_domain_id: str = "synth-domain"
    observation_kind: str = "source_change"


@dataclass(frozen=True, slots=True)
class ReplayFrame:
    sequence: int
    cutoff_ns: int
    admitted: tuple[str, ...]
    missing: tuple[str, ...]
    arrival_refs: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class ReplayBoundFrame:
    sequence: int
    cutoff_ns: int
    admitted: tuple[str, ...]
    missing: tuple[str, ...]
    arrival_refs: tuple[int, ...]
    books: tuple[ResearchBook, ...]


def require_contiguous_sequences(sequences: tuple[int, ...]) -> None:
    if not sequences:
        raise ReplayInvalid("replay capture is empty")
    expected = sequences[0]
    for item in sequences:
        if item != expected:
            raise ReplayInvalid(f"missing sequence invalidates replay: expected {expected}, got {item}")
        expected += 1


def _observational_fresh(arrival: ReplayArrival, *, cutoff_ns: int) -> bool:
    if arrival.available_ns > cutoff_ns:
        return False
    if arrival.request_ns is not None:
        age = cutoff_ns - arrival.request_ns
    else:
        if arrival.receipt_ns is None:
            return False
        age = cutoff_ns - arrival.receipt_ns
    return 0 <= age <= FRESH_NS


def observational_pair_skew_ok(
    option: ReplayArrival, underlying: ReplayArrival | None
) -> bool:
    if underlying is None:
        return False
    option_stamp = option.request_ns if option.request_ns is not None else option.receipt_ns
    under_stamp = (
        underlying.request_ns if underlying.request_ns is not None else underlying.receipt_ns
    )
    if option_stamp is None or under_stamp is None:
        return False
    return abs(option_stamp - under_stamp) <= SKEW_NS


def _book_from_arrival(arrival: ReplayArrival, *, cutoff_ns: int, skew_ok: bool) -> ResearchBook:
    if arrival.bid is None or arrival.ask is None:
        raise ReplayInvalid("exact replay cannot invent bid or ask")
    if arrival.bid_size <= 0 or arrival.ask_size <= 0:
        raise ReplayInvalid("exact replay cannot invent sizes")
    if arrival.source_ns is None or arrival.receipt_ns is None or arrival.quote_time_ns is None:
        raise ReplayInvalid("exact replay cannot invent timestamps")
    return ResearchBook(
        instrument_id=arrival.instrument_id,
        bid=str(arrival.bid),
        ask=str(arrival.ask),
        bid_size=arrival.bid_size,
        ask_size=arrival.ask_size,
        source_ns=arrival.source_ns,
        quote_time_ns=arrival.quote_time_ns,
        request_ns=arrival.request_ns,
        receipt_ns=arrival.receipt_ns,
        available_ns=arrival.available_ns,
        clock_domain_id=arrival.clock_domain_id,
        observation_kind=arrival.observation_kind,
        observational_fresh=_observational_fresh(arrival, cutoff_ns=cutoff_ns),
        observational_skew_ok=skew_ok,
    )


def exact_replay(
    *,
    frames: tuple[ReplayFrame, ...],
    arrivals: tuple[ReplayArrival, ...],
) -> tuple[ReplayBoundFrame, ...]:
    require_contiguous_sequences(tuple(item.sequence for item in frames))
    require_contiguous_sequences(tuple(item.sequence for item in arrivals))
    by_seq = {item.sequence: item for item in arrivals}
    bound: list[ReplayBoundFrame] = []
    for frame in frames:
        if any(item in frame.admitted for item in frame.missing):
            raise ReplayInvalid("membership contradiction")
        if frame.admitted and not frame.arrival_refs:
            raise ReplayInvalid("admitted frame requires exact arrival references")
        books: list[ResearchBook] = []
        refs_by_instrument: dict[str, ReplayArrival] = {}
        for ref in frame.arrival_refs:
            arrival = by_seq.get(ref)
            if arrival is None:
                raise ReplayInvalid("arrival sequence missing")
            if arrival.available_ns > frame.cutoff_ns:
                raise ReplayInvalid("lookahead: arrival available after frame cutoff")
            refs_by_instrument[arrival.instrument_id] = arrival
        stamps: list[int] = []
        pending: list[ReplayArrival] = []
        for instrument in frame.admitted:
            arrival = refs_by_instrument.get(instrument)
            if arrival is None:
                raise ReplayInvalid("admitted instrument has no recorded arrival reference")
            pending.append(arrival)
            stamp = arrival.request_ns if arrival.request_ns is not None else arrival.receipt_ns
            if stamp is not None:
                stamps.append(stamp)
        skew_ok = False if len(stamps) <= 1 else (max(stamps) - min(stamps) <= SKEW_NS)
        for arrival in pending:
            books.append(_book_from_arrival(arrival, cutoff_ns=frame.cutoff_ns, skew_ok=skew_ok))
        bound.append(
            ReplayBoundFrame(
                sequence=frame.sequence,
                cutoff_ns=frame.cutoff_ns,
                admitted=frame.admitted,
                missing=frame.missing,
                arrival_refs=frame.arrival_refs,
                books=tuple(books),
            )
        )
    return tuple(bound)
