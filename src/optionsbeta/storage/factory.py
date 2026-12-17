"""Helpers to construct a rights fence with durable synthetic catalog."""

from __future__ import annotations

import threading
from pathlib import Path

from optionsbeta.storage.rights import RightsFence, SyntheticCatalog

_CATALOG_LOCK = threading.Lock()
_CATALOGS: dict[str, SyntheticCatalog] = {}


def catalog_for(catalog_path: Path) -> SyntheticCatalog:
    """In-process singleton catalog per resolved catalog path."""
    key = str(Path(catalog_path).resolve())
    with _CATALOG_LOCK:
        existing = _CATALOGS.get(key)
        if existing is not None:
            return existing
        catalog = SyntheticCatalog(catalog_path)
        _CATALOGS[key] = catalog
        return catalog


def make_fence(catalog_path: Path) -> RightsFence:
    return RightsFence(catalog=catalog_for(catalog_path))
