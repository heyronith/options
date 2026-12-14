"""Bounded in-process event fan-out with explicit backpressure."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator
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


class Subscription(Generic[EventT]):
    def __init__(self, capacity: int) -> None:
        self._queue: asyncio.Queue[EventT] = asyncio.Queue(maxsize=capacity)
        self._closed = False
        self._closed_event = asyncio.Event()

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def qsize(self) -> int:
        return self._queue.qsize()

    def _mark_closed(self) -> None:
        self._closed = True
        self._closed_event.set()

    async def get(self) -> EventT:
        while True:
            if not self._queue.empty():
                return self._queue.get_nowait()
            if self._closed:
                raise EventBusClosedError("subscription is closed")

            queue_task = asyncio.create_task(self._queue.get())
            close_task = asyncio.create_task(self._closed_event.wait())
            done, pending = await asyncio.wait(
                (queue_task, close_task), return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if queue_task in done:
                return queue_task.result()

    async def __aiter__(self) -> AsyncIterator[EventT]:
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
    """

    def __init__(self, *, queue_capacity: int = 1024, dedupe_capacity: int = 10_000) -> None:
        if queue_capacity <= 0 or dedupe_capacity <= 0:
            raise ValueError("queue_capacity and dedupe_capacity must be positive")
        self._queue_capacity = queue_capacity
        self._dedupe_capacity = dedupe_capacity
        self._subscribers: set[Subscription] = set()
        self._seen: OrderedDict[UUID, None] = OrderedDict()
        self._closed = False

    def subscribe(self) -> Subscription:
        if self._closed:
            raise EventBusClosedError("event bus is closed")
        subscription: Subscription = Subscription(self._queue_capacity)
        self._subscribers.add(subscription)
        return subscription

    async def publish(self, event: EventT) -> PublishOutcome:
        if self._closed:
            raise EventBusClosedError("event bus is closed")
        if event.event_id in self._seen:
            return PublishOutcome.DUPLICATE_SUPPRESSED

        open_subscribers = [item for item in self._subscribers if not item.closed]
        if not open_subscribers:
            raise NoSubscribersError("event has no active subscribers; it was not delivered")
        if any(item._queue.full() for item in open_subscribers):
            raise BackpressureError("subscriber queue full; event was not delivered")

        for subscriber in open_subscribers:
            subscriber._queue.put_nowait(event)
        self._seen[event.event_id] = None
        if len(self._seen) > self._dedupe_capacity:
            self._seen.popitem(last=False)
        return PublishOutcome.PUBLISHED

    def unsubscribe(self, subscription: Subscription) -> None:
        if subscription in self._subscribers:
            self._subscribers.remove(subscription)
        subscription._mark_closed()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for subscription in tuple(self._subscribers):
            subscription._mark_closed()
        self._subscribers.clear()
