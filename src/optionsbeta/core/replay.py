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
    """Replay one event at a time and hold its as-of clock through all handlers.

    Every active subscriber must acknowledge an event after processing it before
    the clock advances to the next event. A delivery error is propagated and
    leaves the clock at the attempted event time. Queue-full/no-subscriber
    errors happen before delivery and do not mark the event seen, so callers may
    retry that event after resolving the cause. If a subscriber closes after
    enqueue, the event is failed and cannot be retried on the same bus; restart
    from a reconciled checkpoint with a fresh bus. Cancellation after enqueue
    leaves the barrier pending, so retrying the same event waits on that
    original delivery.
    """
    seen = published = duplicates = 0
    async with clock.replay_session():
        for event in events:
            clock.advance_to(event.received_timestamp_ns)
            outcome = await bus.publish_and_wait(event)
            seen += 1
            if outcome is PublishOutcome.PUBLISHED:
                published += 1
            else:
                duplicates += 1
    return ReplaySummary(seen, published, duplicates)
