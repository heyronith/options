"""Exact as-of replay of recorded frames, arrivals, and membership."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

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


def _book_from_arrival(arrival: ReplayArrival) -> ResearchBook:
    if arrival.bid is None or arrival.ask is None:
        raise ReplayInvalid("exact replay cannot invent bid or ask")
    source = arrival.source_ns if arrival.source_ns is not None else arrival.available_ns
    receipt = arrival.receipt_ns if arrival.receipt_ns is not None else arrival.available_ns
    quote_time = arrival.quote_time_ns if arrival.quote_time_ns is not None else source
    request = arrival.request_ns
    return ResearchBook(
        instrument_id=arrival.instrument_id,
        bid=str(arrival.bid),
        ask=str(arrival.ask),
        bid_size=max(1, arrival.bid_size),
        ask_size=max(1, arrival.ask_size),
        source_ns=source,
        quote_time_ns=quote_time,
        request_ns=request,
        receipt_ns=receipt,
        available_ns=arrival.available_ns,
        clock_domain_id=arrival.clock_domain_id,
        observation_kind=arrival.observation_kind,
        observational_fresh=True,
        observational_skew_ok=True,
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
        for instrument in frame.admitted:
            arrival = refs_by_instrument.get(instrument)
            if arrival is None:
                raise ReplayInvalid("admitted instrument has no recorded arrival reference")
            books.append(_book_from_arrival(arrival))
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
