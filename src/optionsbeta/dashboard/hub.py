"""Bounded WebSocket fan-out. Slow clients cannot stall the engine."""

from __future__ import annotations

import asyncio
from collections import deque


class SnapshotHub:
    def __init__(self, *, max_queue: int = 32) -> None:
        self._max_queue = max_queue
        self._subscribers: dict[int, asyncio.Queue[dict[str, object]]] = {}
        self._next_id = 1
        self.dropped = 0
        self._gap = False
        self._latest: dict[str, object] | None = None
        self._history: deque[int] = deque(maxlen=16)

    def subscribe(self) -> tuple[int, asyncio.Queue[dict[str, object]]]:
        queue: asyncio.Queue[dict[str, object]] = asyncio.Queue(maxsize=self._max_queue)
        subscriber_id = self._next_id
        self._next_id += 1
        self._subscribers[subscriber_id] = queue
        return subscriber_id, queue

    def unsubscribe(self, subscriber_id: int) -> None:
        self._subscribers.pop(subscriber_id, None)

    def publish(self, snapshot: dict[str, object]) -> None:
        self._latest = snapshot
        stamp = snapshot.get("snapshot_utc_ns")
        if isinstance(stamp, int):
            self._history.append(stamp)
        dead: list[int] = []
        for subscriber_id, queue in self._subscribers.items():
            payload = dict(snapshot)
            if self._gap:
                payload["gap"] = True
            try:
                queue.put_nowait(payload)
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

    @property
    def connected(self) -> bool:
        return bool(self._subscribers)

    def status(self) -> dict[str, object]:
        return {
            "subscribers": len(self._subscribers),
            "dropped": self.dropped,
            "gap": self._gap,
            "latest_utc_ns": None if self._latest is None else self._latest.get("snapshot_utc_ns"),
        }
