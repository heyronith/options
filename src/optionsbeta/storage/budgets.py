"""Conservative, configurable resource budgets for local storage paths."""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass
from pathlib import Path


class BudgetExceeded(RuntimeError):
    """A configured storage resource budget was exceeded before durable commit."""


class DurableCommitPressure(RuntimeError):
    """Durable commit succeeded but resource pressure was detected afterward.

    Callers must treat the commit as durable; this is not an uncommitted failure.
    """

    def __init__(self, message: str, *, durable: bool = True) -> None:
        super().__init__(message)
        self.durable = durable


@dataclass(frozen=True, slots=True)
class StorageBudgets:
    analytics_queue_max_items: int = 1024
    analytics_queue_max_bytes: int = 32 * 1024 * 1024
    # Slots/bytes held exclusively for decision_frames so quote floods cannot starve frames.
    analytics_frame_reserve_items: int = 64
    analytics_frame_reserve_bytes: int = 1 * 1024 * 1024
    staging_max_bytes: int = 256 * 1024 * 1024
    sqlite_max_bytes: int = 64 * 1024 * 1024
    duckdb_spill_max_bytes: int = 256 * 1024 * 1024
    free_space_reserve_bytes: int = 1 * 1024 * 1024 * 1024
    shutdown_drain_timeout_ms: int = 5000
    batch_max_rows: int = 2048
    batch_max_bytes: int = 8 * 1024 * 1024

    def __post_init__(self) -> None:
        for name in (
            "analytics_queue_max_items",
            "analytics_queue_max_bytes",
            "analytics_frame_reserve_items",
            "analytics_frame_reserve_bytes",
            "staging_max_bytes",
            "sqlite_max_bytes",
            "duckdb_spill_max_bytes",
            "free_space_reserve_bytes",
            "shutdown_drain_timeout_ms",
            "batch_max_rows",
            "batch_max_bytes",
        ):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
        # Clamp item reserve to at most 1/4 of queue (and always leave ≥1 non-frame slot).
        capped = min(
            self.analytics_frame_reserve_items,
            max(1, self.analytics_queue_max_items // 4),
            self.analytics_queue_max_items - 1,
        )
        object.__setattr__(self, "analytics_frame_reserve_items", capped)
        byte_cap = min(
            self.analytics_frame_reserve_bytes,
            max(1, self.analytics_queue_max_bytes // 4),
            self.analytics_queue_max_bytes - 1,
        )
        object.__setattr__(self, "analytics_frame_reserve_bytes", byte_cap)


def directory_byte_size(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    if path.is_file():
        return path.stat().st_size
    for root, _dirs, files in os.walk(path):
        for name in files:
            total += (Path(root) / name).stat().st_size
    return total


def ensure_free_space(
    path: Path,
    budgets: StorageBudgets,
    *,
    projected_write_bytes: int = 0,
) -> None:
    path.mkdir(parents=True, exist_ok=True)
    usage = shutil.disk_usage(path)
    required = budgets.free_space_reserve_bytes + max(0, projected_write_bytes)
    if usage.free < required:
        raise BudgetExceeded(
            f"free space {usage.free} below reserve+projected {required}"
        )


def ensure_path_within_cap(path: Path, cap_bytes: int, *, label: str) -> None:
    size = directory_byte_size(path)
    if size > cap_bytes:
        raise BudgetExceeded(f"{label} size {size} exceeds cap {cap_bytes}")
