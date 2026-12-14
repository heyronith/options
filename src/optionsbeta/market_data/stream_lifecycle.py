"""Conservative stream lifecycle state for an injected MQTT transport."""

from dataclasses import dataclass
from enum import StrEnum


class StreamStatus(StrEnum):
    DISCONNECTED = "disconnected"
    SUBSCRIBING = "subscribing"
    RECOVERING = "recovering"
    WARMING = "warming"
    READY = "ready"


@dataclass(frozen=True, slots=True)
class Gap:
    start_ns: int
    end_ns: int | None


class StreamLifecycle:
    """Track discontinuity until explicit subscription and snapshot recovery."""

    def __init__(self) -> None:
        self.status = StreamStatus.DISCONNECTED
        self.gap: Gap | None = None

    def disconnected(self, now_ns: int) -> None:
        if now_ns <= 0:
            raise ValueError("timestamp must be positive")
        if self.gap is None or self.gap.end_ns is not None:
            self.gap = Gap(now_ns, None)
        self.status = StreamStatus.DISCONNECTED

    def connected(self) -> None:
        if self.status is not StreamStatus.DISCONNECTED:
            raise RuntimeError("unexpected connection")
        self.status = StreamStatus.SUBSCRIBING

    def acknowledged(self) -> None:
        if self.status is not StreamStatus.SUBSCRIBING:
            raise RuntimeError("unexpected acknowledgement")
        self.status = StreamStatus.RECOVERING

    def snapshot_received(self) -> None:
        if self.status is not StreamStatus.RECOVERING:
            raise RuntimeError("unexpected recovery")
        self.status = StreamStatus.WARMING

    def recovered(self, now_ns: int) -> None:
        if self.status is not StreamStatus.WARMING or now_ns <= 0:
            raise RuntimeError("subscription recovery required")
        if self.gap is not None:
            if now_ns < self.gap.start_ns:
                raise ValueError("recovery before disconnect")
            self.gap = Gap(self.gap.start_ns, now_ns)
        self.status = StreamStatus.READY
