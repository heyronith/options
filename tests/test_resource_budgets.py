from __future__ import annotations

from pathlib import Path

import pytest

from optionsbeta.storage.budgets import (
    BudgetExceeded,
    StorageBudgets,
    directory_byte_size,
    ensure_free_space,
    ensure_path_within_cap,
)


def test_directory_byte_size(tmp_path: Path) -> None:
    f = tmp_path / "a.bin"
    f.write_bytes(b"abcde")
    assert directory_byte_size(tmp_path) == 5


def test_path_cap(tmp_path: Path) -> None:
    f = tmp_path / "a.bin"
    f.write_bytes(b"0123456789")
    ensure_path_within_cap(tmp_path, 100, label="staging")
    with pytest.raises(BudgetExceeded):
        ensure_path_within_cap(tmp_path, 5, label="staging")


def test_free_space_reserve_smoke(tmp_path: Path) -> None:
    budgets = StorageBudgets(free_space_reserve_bytes=1)
    ensure_free_space(tmp_path, budgets)
