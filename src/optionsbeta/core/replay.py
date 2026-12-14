"""Deterministic, non-sleeping replay of already-normalized events."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import EventBus, PublishOutcome
from optionsbeta.core.schemas import EventEnvelope


@dataclass(frozen=True, slots=True)
class ReplaySummary:
    events_seen: int
    events_published: int
    duplicate_events_suppressed: int


async def replay_events(
    events: Iterable[EventEnvelope], *, bus: EventBus, clock: ReplayClock
) -> ReplaySummary:
    """Replay in caller-provided order; out-of-order input fails closed."""
    seen = published = duplicates = 0
    for event in events:
        clock.advance_to(event.received_timestamp_ns)
        outcome = await bus.publish(event)
        seen += 1
        if outcome is PublishOutcome.PUBLISHED:
            published += 1
        else:
            duplicates += 1
    return ReplaySummary(seen, published, duplicates)
