"""Bounded WebSocket fan-out. Slow clients cannot stall the engine."""

from __future__ import annotations

import asyncio
import threading
from collections import deque

STALE_NS = 2_000_000_000
SUBSCRIBER_MAX = 8


class SnapshotHub:
    def __init__(self, *, max_queue: int = 32, max_subscribers: int = SUBSCRIBER_MAX) -> None:
        self._max_queue = max_queue
        self._max_subscribers = max_subscribers
        self._subscribers: dict[int, asyncio.Queue[dict[str, object]]] = {}
        self._next_id = 1
        self.dropped = 0
        self._gap = False
        self._latest: dict[str, object] | None = None
        self._history: deque[int] = deque(maxlen=16)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lock = threading.Lock()
        self._pending_latest: dict[str, object] | None = None
        self._flush_scheduled = False
        self.publish_errors = 0

    def bind_loop(self, loop: asyncio.AbstractEventLoop | None) -> None:
        self._loop = loop
        if loop is None:
            with self._lock:
                self._flush_scheduled = False
                self._pending_latest = None

    def subscribe(self) -> tuple[int, asyncio.Queue[dict[str, object]]]:
        if len(self._subscribers) >= self._max_subscribers:
            raise RuntimeError("dashboard subscriber limit reached")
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
        if isinstance(previous, int) and isinstance(current, int) and current < previous:
            payload["gap"] = True
            payload["regressed"] = True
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
        with self._lock:
            self._pending_latest = dict(snapshot)
            if loop is None or not loop.is_running():
                pending = self._pending_latest
                self._pending_latest = None
                self._flush_scheduled = False
            elif self._flush_scheduled:
                return
            else:
                self._flush_scheduled = True
                pending = None
        if pending is not None:
            self.publish(pending)
            return
        assert loop is not None
        try:
            loop.call_soon_threadsafe(self._flush_pending)
        except RuntimeError:
            with self._lock:
                self._flush_scheduled = False
            self.publish_errors += 1

    def _flush_pending(self) -> None:
        with self._lock:
            payload = self._pending_latest
            self._pending_latest = None
            self._flush_scheduled = False
        if payload is None:
            return
        try:
            self.publish(payload)
        except Exception:
            self.publish_errors += 1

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
            "publish_errors": self.publish_errors,
            "subscriber_limit": self._max_subscribers,
        }

    def clear_gap(self) -> None:
        self._gap = False
