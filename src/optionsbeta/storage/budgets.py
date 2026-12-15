"""Conservative, configurable resource budgets for local storage paths."""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass
from pathlib import Path


class BudgetExceeded(RuntimeError):
    """A configured storage resource budget was exceeded."""


@dataclass(frozen=True, slots=True)
class StorageBudgets:
    analytics_queue_max_items: int = 1024
    analytics_queue_max_bytes: int = 32 * 1024 * 1024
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


def ensure_free_space(path: Path, budgets: StorageBudgets) -> None:
    path.mkdir(parents=True, exist_ok=True)
    usage = shutil.disk_usage(path)
    if usage.free < budgets.free_space_reserve_bytes:
        raise BudgetExceeded(
            f"free space {usage.free} below reserve {budgets.free_space_reserve_bytes}"
        )


def ensure_path_within_cap(path: Path, cap_bytes: int, *, label: str) -> None:
    size = directory_byte_size(path)
    if size > cap_bytes:
        raise BudgetExceeded(f"{label} size {size} exceeds cap {cap_bytes}")
