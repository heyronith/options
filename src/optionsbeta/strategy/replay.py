"""Exact as-of replay of recorded frames, arrivals, and membership."""

from __future__ import annotations

from dataclasses import dataclass


class ReplayInvalid(ValueError):
    """Missing sequence or lookahead invalidates exact replay."""


@dataclass(frozen=True, slots=True)
class ReplayArrival:
    sequence: int
    available_ns: int
    instrument_id: str


@dataclass(frozen=True, slots=True)
class ReplayFrame:
    sequence: int
    cutoff_ns: int
    admitted: tuple[str, ...]
    missing: tuple[str, ...]


def require_contiguous_sequences(sequences: tuple[int, ...]) -> None:
    if not sequences:
        raise ReplayInvalid("replay capture is empty")
    expected = sequences[0]
    for item in sequences:
        if item != expected:
            raise ReplayInvalid(f"missing sequence invalidates replay: expected {expected}, got {item}")
        expected += 1


def exact_replay(
    *,
    frames: tuple[ReplayFrame, ...],
    arrivals: tuple[ReplayArrival, ...],
) -> tuple[ReplayFrame, ...]:
    require_contiguous_sequences(tuple(item.sequence for item in frames))
    require_contiguous_sequences(tuple(item.sequence for item in arrivals))
    by_seq = {item.sequence: item for item in arrivals}
    for frame in frames:
        for instrument in frame.admitted:
            arrival = next((item for item in arrivals if item.instrument_id == instrument), None)
            if arrival is None:
                raise ReplayInvalid("admitted instrument has no recorded arrival")
            if arrival.available_ns > frame.cutoff_ns:
                raise ReplayInvalid("lookahead: arrival available after frame cutoff")
            if arrival.sequence not in by_seq:
                raise ReplayInvalid("arrival sequence missing")
        if any(item in frame.admitted for item in frame.missing):
            raise ReplayInvalid("membership contradiction")
    return frames
