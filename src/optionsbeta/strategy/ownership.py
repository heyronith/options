"""Phase 6 consumes Workstream A exclusive ownership. Readers never write."""

from __future__ import annotations

from pathlib import Path

from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.root_lock import OwnershipError, storage_root_key


def require_writer_ownership(publisher: LocalParquetPublisher) -> None:
    if publisher.root is None:
        raise OwnershipError("storage root missing")
    storage_root_key(Path(publisher.root))
    if getattr(publisher, "_closed", False) or not publisher._ownership.held:
        raise OwnershipError("strategy scoring requires exclusive writer ownership")
