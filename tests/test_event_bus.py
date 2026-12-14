from __future__ import annotations

import asyncio
from uuid import UUID

import pytest

from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import (
    BackpressureError,
    EventBus,
    EventBusClosedError,
    NoSubscribersError,
    PublishOutcome,
)
from optionsbeta.core.replay import replay_events
from optionsbeta.core.schemas import EventEnvelope, EventType, OptionQuote


def make_event(event_id: str, received_ns: int) -> EventEnvelope[OptionQuote]:
    quote = OptionQuote(
        instrument_id="SIM-1",
        symbol="SIM-20261214-C-100",
        timestamp_ns=received_ns,
        bid="1.00",
        ask="1.10",
        data_quality="synthetic",
    )
    return EventEnvelope[OptionQuote](
        event_id=UUID(event_id),
        event_type=EventType.OPTION_QUOTE,
        schema_version=1,
        source="synthetic-test",
        source_timestamp_ns=received_ns,
        received_timestamp_ns=received_ns,
        payload=quote,
    )


def test_publish_fans_out_and_suppresses_duplicate_ids() -> None:
    async def scenario() -> None:
        bus = EventBus(queue_capacity=2)
        first = bus.subscribe()
        second = bus.subscribe()
        event = make_event("00000000-0000-0000-0000-000000000001", 1_000)

        assert await bus.publish(event) is PublishOutcome.PUBLISHED
        assert await bus.publish(event) is PublishOutcome.DUPLICATE_SUPPRESSED
        assert await first.get() == event
        assert await second.get() == event
        assert first.qsize == second.qsize == 0
        bus.close()

    asyncio.run(scenario())


def test_backpressure_rejects_before_partial_fanout_and_allows_retry() -> None:
    async def scenario() -> None:
        bus = EventBus(queue_capacity=1)
        fast = bus.subscribe()
        slow = bus.subscribe()
        first = make_event("00000000-0000-0000-0000-000000000002", 1_000)
        second = make_event("00000000-0000-0000-0000-000000000003", 2_000)
        await bus.publish(first)

        with pytest.raises(BackpressureError):
            await bus.publish(second)

        assert fast.qsize == slow.qsize == 1
        assert await fast.get() == first
        assert await slow.get() == first
        assert await bus.publish(second) is PublishOutcome.PUBLISHED
        assert await fast.get() == second
        assert await slow.get() == second
        bus.close()

    asyncio.run(scenario())


def test_replay_advances_injected_utc_and_monotonic_clocks_deterministically() -> None:
    async def scenario() -> None:
        start = 1_797_260_400_000_000_000
        bus = EventBus()
        subscriber = bus.subscribe()
        clock = ReplayClock(start_utc_ns=start)
        events = [
            make_event("00000000-0000-0000-0000-000000000004", start),
            make_event("00000000-0000-0000-0000-000000000005", start + 3_000_000_000),
        ]

        summary = await replay_events(events, bus=bus, clock=clock)
        assert summary.events_seen == 2
        assert summary.events_published == 2
        assert summary.duplicate_events_suppressed == 0
        assert clock.utc_now_ns() == start + 3_000_000_000
        assert clock.monotonic_ns() == 3_000_000_000
        assert await subscriber.get() == events[0]
        assert await subscriber.get() == events[1]
        bus.close()

    asyncio.run(scenario())


def test_replay_rejects_out_of_order_timestamps() -> None:
    async def scenario() -> None:
        start = 1_000
        bus = EventBus()
        bus.subscribe()
        clock = ReplayClock(start_utc_ns=start)
        events = [
            make_event("00000000-0000-0000-0000-000000000006", start + 10),
            make_event("00000000-0000-0000-0000-000000000007", start + 9),
        ]

        with pytest.raises(ValueError, match="non-decreasing"):
            await replay_events(events, bus=bus, clock=clock)
        bus.close()

    asyncio.run(scenario())


def test_close_unblocks_waiting_subscriber_and_drains_queued_events() -> None:
    async def scenario() -> None:
        bus = EventBus(queue_capacity=1)
        subscriber = bus.subscribe()
        event = make_event("00000000-0000-0000-0000-000000000008", 1_000)
        await bus.publish(event)
        bus.close()

        assert await subscriber.get() == event
        with pytest.raises(EventBusClosedError):
            await subscriber.get()

    asyncio.run(scenario())


def test_publish_without_subscribers_fails_instead_of_discarding_event() -> None:
    async def scenario() -> None:
        bus = EventBus()
        with pytest.raises(NoSubscribersError):
            await bus.publish(make_event("00000000-0000-0000-0000-000000000009", 1_000))
        bus.close()

    asyncio.run(scenario())
