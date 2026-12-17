"""Helpers to construct a rights fence with durable synthetic catalog."""

from __future__ import annotations

import threading
from pathlib import Path

from optionsbeta.storage.rights import RightsFence, SyntheticCatalog

_CATALOG_LOCK = threading.Lock()
_CATALOGS: dict[tuple[str, str], SyntheticCatalog] = {}


def catalog_for(catalog_path: Path, *, root: Path | None = None) -> SyntheticCatalog:
    """Catalog identity is bound to catalog path and optional storage-root lifetime."""
    catalog_key = str(Path(catalog_path).resolve())
    root_key = "" if root is None else str(Path(root).resolve())
    key = (root_key, catalog_key)
    with _CATALOG_LOCK:
        existing = _CATALOGS.get(key)
        if existing is not None:
            if root is not None:
                existing.reload()
            return existing
        catalog = SyntheticCatalog(catalog_path)
        _CATALOGS[key] = catalog
        return catalog


def release_catalog(catalog_path: Path, *, root: Path | None = None) -> None:
    catalog_key = str(Path(catalog_path).resolve())
    root_key = "" if root is None else str(Path(root).resolve())
    with _CATALOG_LOCK:
        catalog = _CATALOGS.pop((root_key, catalog_key), None)
        if catalog is not None:
            catalog.unbind_owner()


def make_fence(catalog_path: Path, *, root: Path | None = None) -> RightsFence:
    return RightsFence(catalog=catalog_for(catalog_path, root=root))
