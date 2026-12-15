"""Helpers to construct a rights fence with durable synthetic catalog."""

from __future__ import annotations

from pathlib import Path

from optionsbeta.storage.rights import RightsFence, SyntheticCatalog


def make_fence(catalog_path: Path) -> RightsFence:
    return RightsFence(catalog=SyntheticCatalog(catalog_path))
