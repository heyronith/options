"""Bounded in-process event fan-out with explicit backpressure."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Generic, TypeVar
from uuid import UUID

from optionsbeta.core.schemas import EventEnvelope, ImmutableModel


class EventBusError(RuntimeError):
    """Base class for event bus lifecycle and delivery failures."""


class BackpressureError(EventBusError):
    """At least one subscriber is full; the event was delivered nowhere."""


class NoSubscribersError(EventBusError):
    """There is no active consumer to receive the event."""


class EventBusClosedError(EventBusError):
    """An operation was attempted after the bus or subscription closed."""


class PublishOutcome(StrEnum):
    PUBLISHED = "published"
    DUPLICATE_SUPPRESSED = "duplicate_suppressed"


EventT = TypeVar("EventT", bound=EventEnvelope)


@dataclass(slots=True)
class _AcknowledgementBarrier:
    waiting_for: set[Subscription]
    completed: asyncio.Event = field(default_factory=asyncio.Event)
    failure: EventBusError | None = None


class Subscription(Generic[EventT]):
    def __init__(self, capacity: int, *, event_bus: EventBus) -> None:
        self._queue: asyncio.Queue[EventT] = asyncio.Queue(maxsize=capacity)
        self._event_bus = event_bus
        self._closed = False
        self._available_event = asyncio.Event()
        self._replay_events_received: set[UUID] = set()

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def qsize(self) -> int:
        return self._queue.qsize()

    def _mark_closed(self) -> None:
        self._closed = True
        self._replay_events_received.clear()
        self._available_event.set()

    async def get(self) -> EventT:
        """Receive the next queued event, draining queued data after close.

        Cancellation before this method returns leaves the event in the queue.
        Once it returns, ownership has transferred to the caller; cancellation
        of later handler work does not implicitly requeue an acquired event.
        """
        while True:
            # Clear before checking the queue. A publisher that runs after the
            # check sets the event; a publisher that ran before it leaves data
            # in the queue for this pass. This avoids child waiter tasks, so
            # cancellation cannot orphan a queue.get() that steals a later item.
            self._available_event.clear()
            if not self._queue.empty():
                event = self._queue.get_nowait()
                self._event_bus._mark_delivered(self, event.event_id)
                return event
            if self._closed:
                raise EventBusClosedError("subscription is closed")
            await self._available_event.wait()

    def acknowledge(self, event_id: UUID) -> None:
        """Acknowledge fully processed replay work; live publishes need no ack."""
        self._event_bus._acknowledge(self, event_id)

    async def __aiter__(self) -> AsyncIterator[EventT]:
        """Iterate until close; replay handlers must explicitly acknowledge."""
        while True:
            try:
                yield await self.get()
            except EventBusClosedError:
                return


class EventBus:
    """Fan out immutable events without blocking on a slow subscriber.

    Before enqueuing, every subscriber is checked. Queue overflow therefore
    raises before any subscriber receives that event; callers can degrade or
    halt explicitly rather than silently losing one branch of the event.
    Duplicate suppression is bounded to the newest ``dedupe_capacity`` IDs.
    Replay publishers can use :meth:`publish_and_wait` to hold the shared replay
    clock at one event until every subscriber acknowledges completed handling.
    """

    def __init__(self, *, queue_capacity: int = 1024, dedupe_capacity: int = 10_000) -> None:
        if queue_capacity <= 0 or dedupe_capacity <= 0:
            raise ValueError("queue_capacity and dedupe_capacity must be positive")
        self._queue_capacity = queue_capacity
        self._dedupe_capacity = dedupe_capacity
        self._subscribers: set[Subscription] = set()
        self._seen: OrderedDict[UUID, None] = OrderedDict()
        self._pending_acknowledgements: dict[UUID, _AcknowledgementBarrier] = {}
        self._failed_acknowledgements: dict[UUID, EventBusError] = {}
        self._closed = False
        self._replay_failed = False

    def subscribe(self) -> Subscription:
        if self._closed:
            raise EventBusClosedError("event bus is closed")
        subscription: Subscription = Subscription(self._queue_capacity, event_bus=self)
        self._subscribers.add(subscription)
        return subscription

    async def publish(self, event: EventT) -> PublishOutcome:
        if self._pending_acknowledgements:
            raise EventBusError("ordinary publishing is disabled during replay delivery")
        outcome, _ = self._enqueue(event, wait_for_acknowledgement=False)
        return outcome

    async def publish_and_wait(self, event: EventT) -> PublishOutcome:
        """Fan out one event and wait for every subscriber to finish it.

        Queue-full/no-subscriber failures happen before enqueue and do not mark
        the event as seen. A caller may retry the same event after resolving
        backpressure. Cancellation after enqueue invalidates this bus.
        """
        outcome, barrier = self._enqueue(event, wait_for_acknowledgement=True)
        if barrier is not None:
            try:
                await barrier.completed.wait()
            except asyncio.CancelledError:
                self._replay_failed = True
                raise
            if barrier.failure is not None:
                raise barrier.failure
        return outcome

    def _enqueue(
        self, event: EventT, *, wait_for_acknowledgement: bool
    ) -> tuple[PublishOutcome, _AcknowledgementBarrier | None]:
        if self._closed:
            raise EventBusClosedError("event bus is closed")
        if self._replay_failed:
            raise EventBusClosedError("replay session failed; restart from a reconciled checkpoint")
        if self._pending_acknowledgements:
            raise EventBusError("replay delivery is already pending")
        if event.event_id in self._seen:
            failure = self._failed_acknowledgements.get(event.event_id)
            if failure is not None:
                raise EventBusClosedError(str(failure))
            barrier = (
                self._pending_acknowledgements.get(event.event_id)
                if wait_for_acknowledgement
                else None
            )
            return PublishOutcome.DUPLICATE_SUPPRESSED, barrier

        open_subscribers = [item for item in self._subscribers if not item.closed]
        if not open_subscribers:
            raise NoSubscribersError("event has no active subscribers; it was not delivered")
        if any(item._queue.full() for item in open_subscribers):
            raise BackpressureError("subscriber queue full; event was not delivered")

        barrier = None
        if wait_for_acknowledgement:
            barrier = _AcknowledgementBarrier(set(open_subscribers))
            self._pending_acknowledgements[event.event_id] = barrier
        for subscriber in open_subscribers:
            subscriber._queue.put_nowait(event)
            subscriber._available_event.set()
        self._seen[event.event_id] = None
        if len(self._seen) > self._dedupe_capacity:
            expired_event_id, _ = self._seen.popitem(last=False)
            self._failed_acknowledgements.pop(expired_event_id, None)
        return PublishOutcome.PUBLISHED, barrier

    def _acknowledge(self, subscription: Subscription, event_id: UUID) -> None:
        barrier = self._pending_acknowledgements.get(event_id)
        if barrier is None:
            return
        if subscription not in barrier.waiting_for:
            raise EventBusError("subscription is not awaiting this replay event")
        if event_id not in subscription._replay_events_received:
            raise EventBusError("subscription must receive a replay event before acknowledging it")
        subscription._replay_events_received.remove(event_id)
        barrier.waiting_for.remove(subscription)
        if not barrier.waiting_for:
            self._pending_acknowledgements.pop(event_id, None)
            barrier.completed.set()

    def _mark_delivered(self, subscription: Subscription, event_id: UUID) -> None:
        barrier = self._pending_acknowledgements.get(event_id)
        if barrier is not None and subscription in barrier.waiting_for:
            subscription._replay_events_received.add(event_id)

    def _fail_pending_for(self, subscription: Subscription, message: str) -> None:
        for event_id, barrier in tuple(self._pending_acknowledgements.items()):
            if subscription in barrier.waiting_for:
                self._replay_failed = True
                barrier.failure = EventBusClosedError(message)
                self._failed_acknowledgements[event_id] = barrier.failure
                self._pending_acknowledgements.pop(event_id, None)
                barrier.completed.set()

    def unsubscribe(self, subscription: Subscription) -> None:
        if subscription in self._subscribers:
            self._subscribers.remove(subscription)
        self._fail_pending_for(
            subscription, "subscriber closed before acknowledging replay event"
        )
        subscription._mark_closed()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for subscription in tuple(self._subscribers):
            self._fail_pending_for(subscription, "event bus closed before replay acknowledgement")
            subscription._mark_closed()
        self._subscribers.clear()
