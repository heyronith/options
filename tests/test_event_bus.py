from __future__ import annotations

import asyncio
from uuid import UUID

import pytest

from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import (
    BackpressureError,
    EventBus,
    EventBusClosedError,
    EventBusError,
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

        observed_times: list[int] = []

        async def consume() -> None:
            for expected in events:
                actual = await subscriber.get()
                observed_times.append(clock.utc_now_ns())
                assert actual == expected
                subscriber.acknowledge(actual.event_id)

        consumer = asyncio.create_task(consume())
        summary = await replay_events(events, bus=bus, clock=clock)
        await consumer
        assert summary.events_seen == 2
        assert summary.events_published == 2
        assert summary.duplicate_events_suppressed == 0
        assert clock.utc_now_ns() == start + 3_000_000_000
        assert clock.monotonic_ns() == 3_000_000_000
        assert observed_times == [event.received_timestamp_ns for event in events]
        bus.close()

    asyncio.run(scenario())


def test_subscription_cancellation_before_and_racing_publish_preserves_event() -> None:
    async def scenario(race_publish: bool) -> None:
        bus = EventBus(queue_capacity=1)
        subscriber = bus.subscribe()
        event = make_event("00000000-0000-0000-0000-000000000010", 1_000)
        waiting_get = asyncio.create_task(subscriber.get())
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(waiting_get), timeout=0.01)
        assert not waiting_get.done()

        if race_publish:
            await bus.publish(event)
        waiting_get.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting_get

        if not race_publish:
            await bus.publish(event)
        assert await subscriber.get() == event
        assert [task for task in asyncio.all_tasks() if task is not asyncio.current_task()] == []
        bus.close()

    asyncio.run(scenario(race_publish=False))
    asyncio.run(scenario(race_publish=True))


def test_close_unblocks_a_subscription_waiting_for_its_first_event() -> None:
    async def scenario() -> None:
        bus = EventBus()
        subscriber = bus.subscribe()
        waiting_get = asyncio.create_task(subscriber.get())
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(waiting_get), timeout=0.01)

        bus.close()
        with pytest.raises(EventBusClosedError):
            await waiting_get

    asyncio.run(scenario())


def test_replay_ack_requires_receiving_the_event() -> None:
    async def scenario() -> None:
        bus = EventBus()
        subscriber = bus.subscribe()
        event = make_event("00000000-0000-0000-0000-000000000033", 1_000)
        publish = asyncio.create_task(bus.publish_and_wait(event))
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(publish), timeout=0.01)
        assert subscriber.qsize == 1

        with pytest.raises(EventBusError, match="must receive"):
            subscriber.acknowledge(event.event_id)
        assert not publish.done()

        received = await subscriber.get()
        subscriber.acknowledge(received.event_id)
        assert await publish is PublishOutcome.PUBLISHED
        bus.close()

    asyncio.run(scenario())


def test_replay_clock_waits_for_every_subscriber_and_tracks_event_as_of_time() -> None:
    async def scenario() -> None:
        start = 1_797_260_400_000_000_000
        events = [
            make_event("00000000-0000-0000-0000-000000000011", start + 1_000),
            make_event("00000000-0000-0000-0000-000000000012", start + 2_000),
        ]
        bus = EventBus(queue_capacity=1)
        subscribers = [bus.subscribe(), bus.subscribe()]
        clock = ReplayClock(start_utc_ns=start)
        first_seen = [asyncio.Event(), asyncio.Event()]
        first_acknowledged = [asyncio.Event(), asyncio.Event()]
        release_first = [asyncio.Event(), asyncio.Event()]
        observations: list[list[tuple[UUID, int]]] = [[], []]

        async def consume(index: int) -> None:
            subscription = subscribers[index]
            for expected in events:
                actual = await subscription.get()
                assert actual == expected
                observations[index].append((actual.event_id, clock.utc_now_ns()))
                if actual is events[0]:
                    first_seen[index].set()
                    await release_first[index].wait()
                subscription.acknowledge(actual.event_id)
                if actual is events[0]:
                    first_acknowledged[index].set()

        consumers = [asyncio.create_task(consume(index)) for index in range(2)]
        replay = asyncio.create_task(replay_events(events, bus=bus, clock=clock))
        await asyncio.gather(*(event.wait() for event in first_seen))
        assert clock.utc_now_ns() == events[0].received_timestamp_ns

        release_first[0].set()
        await first_acknowledged[0].wait()
        assert clock.utc_now_ns() == events[0].received_timestamp_ns
        assert not replay.done()

        release_first[1].set()
        summary = await replay
        await asyncio.gather(*consumers)
        assert summary.events_published == 2
        for subscriber_observations in observations:
            assert subscriber_observations == [
                (event.event_id, event.received_timestamp_ns) for event in events
            ]
        bus.close()

    asyncio.run(scenario())


def test_concurrent_replay_producers_sharing_clock_are_serialized() -> None:
    async def scenario() -> None:
        start = 1_000
        first = make_event("00000000-0000-0000-0000-000000000034", start + 1)
        second = make_event("00000000-0000-0000-0000-000000000035", start + 2)
        bus = EventBus(queue_capacity=1)
        subscriber = bus.subscribe()
        clock = ReplayClock(start_utc_ns=start)
        first_received = asyncio.Event()
        release_first = asyncio.Event()
        second_attempted = asyncio.Event()
        observed: list[tuple[UUID, int]] = []

        async def consume() -> None:
            for expected in (first, second):
                actual = await subscriber.get()
                observed.append((actual.event_id, clock.utc_now_ns()))
                assert actual == expected
                if actual is first:
                    first_received.set()
                    await release_first.wait()
                subscriber.acknowledge(actual.event_id)

        async def second_replay() -> None:
            second_attempted.set()
            await replay_events([second], bus=bus, clock=clock)

        consumer = asyncio.create_task(consume())
        first_replay_task = asyncio.create_task(replay_events([first], bus=bus, clock=clock))
        await first_received.wait()
        second_replay_task = asyncio.create_task(second_replay())
        await second_attempted.wait()
        assert clock.utc_now_ns() == first.received_timestamp_ns
        assert not second_replay_task.done()

        release_first.set()
        await asyncio.gather(first_replay_task, second_replay_task, consumer)
        assert observed == [
            (first.event_id, first.received_timestamp_ns),
            (second.event_id, second.received_timestamp_ns),
        ]
        bus.close()

    asyncio.run(scenario())


def test_replay_exceeds_queue_capacity_with_acknowledging_consumer() -> None:
    async def scenario() -> None:
        start = 1_000
        events = [
            make_event(f"00000000-0000-0000-0000-{index:012d}", start + index)
            for index in range(20, 27)
        ]
        bus = EventBus(queue_capacity=2)
        subscriber = bus.subscribe()
        clock = ReplayClock(start_utc_ns=start)
        processed: list[UUID] = []

        async def consume() -> None:
            for _ in events:
                event = await subscriber.get()
                processed.append(event.event_id)
                subscriber.acknowledge(event.event_id)

        consumer = asyncio.create_task(consume())
        summary = await replay_events(events, bus=bus, clock=clock)
        await consumer
        assert summary.events_published == len(events)
        assert processed == [event.event_id for event in events]
        assert subscriber.qsize == 0
        bus.close()

    asyncio.run(scenario())


def test_stalled_replay_subscriber_holds_clock_and_resumes_after_ack() -> None:
    async def scenario() -> None:
        start = 1_000
        events = [
            make_event("00000000-0000-0000-0000-000000000027", start + 1),
            make_event("00000000-0000-0000-0000-000000000028", start + 2),
            make_event("00000000-0000-0000-0000-000000000029", start + 3),
        ]
        bus = EventBus(queue_capacity=1)
        fast = bus.subscribe()
        stalled = bus.subscribe()
        clock = ReplayClock(start_utc_ns=start)
        slow_started = asyncio.Event()
        release_slow = asyncio.Event()
        fast_first_ack = asyncio.Event()

        async def consume_fast() -> None:
            for event in events:
                actual = await fast.get()
                fast.acknowledge(actual.event_id)
                if actual is events[0]:
                    fast_first_ack.set()

        async def consume_stalled() -> None:
            for event in events:
                actual = await stalled.get()
                if actual is events[0]:
                    slow_started.set()
                    await release_slow.wait()
                stalled.acknowledge(actual.event_id)

        consumers = [asyncio.create_task(consume_fast()), asyncio.create_task(consume_stalled())]
        replay = asyncio.create_task(replay_events(events, bus=bus, clock=clock))
        await asyncio.gather(slow_started.wait(), fast_first_ack.wait())
        assert clock.utc_now_ns() == events[0].received_timestamp_ns
        assert not replay.done()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.shield(replay), timeout=0.02)
        assert clock.utc_now_ns() == events[0].received_timestamp_ns

        release_slow.set()
        summary = await replay
        await asyncio.gather(*consumers)
        assert summary.events_published == 3
        assert clock.utc_now_ns() == events[-1].received_timestamp_ns
        bus.close()

    asyncio.run(scenario())


def test_replay_backpressure_failure_keeps_clock_at_retryable_event_time() -> None:
    async def scenario() -> None:
        start = 1_000
        queued = make_event("00000000-0000-0000-0000-000000000030", start)
        retry_event = make_event("00000000-0000-0000-0000-000000000031", start + 1)
        bus = EventBus(queue_capacity=1)
        subscriber = bus.subscribe()
        await bus.publish(queued)
        clock = ReplayClock(start_utc_ns=start)

        with pytest.raises(BackpressureError):
            await replay_events([retry_event], bus=bus, clock=clock)
        assert clock.utc_now_ns() == retry_event.received_timestamp_ns
        assert await subscriber.get() == queued

        async def acknowledge_retry() -> None:
            event = await subscriber.get()
            assert event == retry_event
            subscriber.acknowledge(event.event_id)

        consumer = asyncio.create_task(acknowledge_retry())
        summary = await replay_events([retry_event], bus=bus, clock=clock)
        await consumer
        assert summary.events_published == 1
        assert clock.utc_now_ns() == retry_event.received_timestamp_ns
        bus.close()

    asyncio.run(scenario())


def test_replay_subscriber_close_fails_delivery_and_same_bus_retry_stays_closed() -> None:
    async def scenario() -> None:
        start = 1_000
        event = make_event("00000000-0000-0000-0000-000000000032", start + 1)
        bus = EventBus()
        subscriber = bus.subscribe()
        clock = ReplayClock(start_utc_ns=start)
        received = asyncio.Event()
        hold_handler = asyncio.Event()

        async def consume_without_ack() -> None:
            await subscriber.get()
            received.set()
            await hold_handler.wait()

        consumer = asyncio.create_task(consume_without_ack())
        replay = asyncio.create_task(replay_events([event], bus=bus, clock=clock))
        await received.wait()
        bus.unsubscribe(subscriber)

        with pytest.raises(EventBusClosedError, match="before acknowledging"):
            await replay
        assert clock.utc_now_ns() == event.received_timestamp_ns
        with pytest.raises(RuntimeError, match="clock failed"):
            await replay_events([event], bus=bus, clock=clock)

        consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer
        bus.close()

    asyncio.run(scenario())


def test_cancelled_producer_invalidates_clock_and_bus() -> None:
    async def scenario() -> None:
        bus = EventBus(dedupe_capacity=1)
        subscriber = bus.subscribe()
        clock = ReplayClock(1000)
        first = make_event("00000000-0000-0000-0000-000000000040", 1001)
        later = make_event("00000000-0000-0000-0000-000000000041", 1002)
        producer = asyncio.create_task(replay_events([first], bus=bus, clock=clock))
        received = await asyncio.wait_for(subscriber.get(), 1)
        producer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(producer, 1)
        with pytest.raises(RuntimeError, match="clock failed"):
            await asyncio.wait_for(replay_events([later], bus=bus, clock=clock), 1)
        assert clock.utc_now_ns() == first.received_timestamp_ns
        with pytest.raises(EventBusError):
            await bus.publish(later)
        subscriber.acknowledge(received.event_id)
        with pytest.raises(EventBusClosedError, match="session failed"):
            await bus.publish(later)
        bus.close()

    asyncio.run(asyncio.wait_for(scenario(), 2))


def test_subscriber_failure_isolates_later_events_and_dedupe() -> None:
    async def scenario() -> None:
        bus = EventBus(dedupe_capacity=1)
        subscriber = bus.subscribe()
        clock = ReplayClock(1000)
        first = make_event("00000000-0000-0000-0000-000000000042", 1001)
        later = make_event("00000000-0000-0000-0000-000000000043", 1002)
        producer = asyncio.create_task(replay_events([first], bus=bus, clock=clock))
        await asyncio.wait_for(subscriber.get(), 1)
        bus.unsubscribe(subscriber)
        with pytest.raises(EventBusClosedError):
            await asyncio.wait_for(producer, 1)
        bus.subscribe()
        with pytest.raises(EventBusClosedError, match="session failed"):
            await bus.publish(later)
        with pytest.raises(EventBusClosedError, match="session failed"):
            await bus.publish_and_wait(later)
        with pytest.raises(RuntimeError, match="clock failed"):
            await replay_events([later], bus=bus, clock=clock)
        assert clock.utc_now_ns() == first.received_timestamp_ns
        bus.close()

    asyncio.run(asyncio.wait_for(scenario(), 2))


def test_replay_rejects_out_of_order_timestamps() -> None:
    async def scenario() -> None:
        start = 1_000
        bus = EventBus()
        subscriber = bus.subscribe()
        clock = ReplayClock(start_utc_ns=start)
        events = [
            make_event("00000000-0000-0000-0000-000000000006", start + 10),
            make_event("00000000-0000-0000-0000-000000000007", start + 9),
        ]

        async def consume_first() -> None:
            event = await subscriber.get()
            subscriber.acknowledge(event.event_id)

        consumer = asyncio.create_task(consume_first())
        with pytest.raises(ValueError, match="non-decreasing"):
            await replay_events(events, bus=bus, clock=clock)
        await consumer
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
