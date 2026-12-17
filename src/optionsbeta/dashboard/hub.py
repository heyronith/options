"""Bounded WebSocket fan-out. Slow clients cannot stall the engine."""

from __future__ import annotations

import asyncio
from collections import deque

STALE_NS = 2_000_000_000


class SnapshotHub:
    def __init__(self, *, max_queue: int = 32) -> None:
        self._max_queue = max_queue
        self._subscribers: dict[int, asyncio.Queue[dict[str, object]]] = {}
        self._next_id = 1
        self.dropped = 0
        self._gap = False
        self._latest: dict[str, object] | None = None
        self._history: deque[int] = deque(maxlen=16)
        self._loop: asyncio.AbstractEventLoop | None = None

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def subscribe(self) -> tuple[int, asyncio.Queue[dict[str, object]]]:
        queue: asyncio.Queue[dict[str, object]] = asyncio.Queue(maxsize=self._max_queue)
        subscriber_id = self._next_id
        self._next_id += 1
        self._subscribers[subscriber_id] = queue
        return subscriber_id, queue

    def unsubscribe(self, subscriber_id: int) -> None:
        self._subscribers.pop(subscriber_id, None)

    def publish(self, snapshot: dict[str, object]) -> None:
        payload = dict(snapshot)
        previous = None if self._latest is None else self._latest.get("snapshot_version")
        current = payload.get("snapshot_version")
        if isinstance(previous, int) and isinstance(current, int) and current > previous + 1:
            self._gap = True
        self._latest = payload
        stamp = payload.get("snapshot_utc_ns")
        if isinstance(stamp, int):
            self._history.append(stamp)
        if self._gap:
            payload["gap"] = True
        dead: list[int] = []
        for subscriber_id, queue in self._subscribers.items():
            try:
                queue.put_nowait(dict(payload))
            except asyncio.QueueFull:
                self.dropped += 1
                self._gap = True
                try:
                    queue.get_nowait()
                    queue.put_nowait({**payload, "gap": True, "coalesced": True})
                except (asyncio.QueueEmpty, asyncio.QueueFull):
                    dead.append(subscriber_id)
        for subscriber_id in dead:
            self.unsubscribe(subscriber_id)

    def publish_threadsafe(self, snapshot: dict[str, object]) -> None:
        loop = self._loop
        if loop is None or not loop.is_running():
            self.publish(snapshot)
            return
        loop.call_soon_threadsafe(self.publish, snapshot)

    @property
    def connected(self) -> bool:
        return bool(self._subscribers)

    def status(self) -> dict[str, object]:
        latest_version = None if self._latest is None else self._latest.get("snapshot_version")
        return {
            "subscribers": len(self._subscribers),
            "dropped": self.dropped,
            "gap": self._gap,
            "latest_utc_ns": None if self._latest is None else self._latest.get("snapshot_utc_ns"),
            "latest_version": latest_version,
            "stale_limit_ns": STALE_NS,
        }

    def clear_gap(self) -> None:
        self._gap = False
