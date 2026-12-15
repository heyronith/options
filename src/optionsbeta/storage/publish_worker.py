"""Worker-side seal + partitioned Parquet publish (never on owner loop)."""

from __future__ import annotations

from collections import defaultdict
from typing import Sequence

from optionsbeta.storage.analytics_tap import TapItem
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.pending import PendingCapture
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.records import StoredRecord
from optionsbeta.storage.rights import RightsFence


def seal_and_publish_partitioned(
    items: Sequence[TapItem],
    *,
    fence: RightsFence,
    publisher: LocalParquetPublisher,
) -> list[StoredRecord]:
    """Seal pending captures, flush catalog, publish one batch per partition key."""
    producer = TrustedSyntheticProducer(fence)
    sealed: list[StoredRecord] = []
    for item in items:
        if isinstance(item, PendingCapture):
            sealed.append(producer.materialize(item, persist_catalog=False))
        else:
            sealed.append(item)
    fence.catalog.flush()

    partitions: dict[tuple[str, str, str, int, str], list[StoredRecord]] = defaultdict(list)
    for record in sealed:
        key = (
            record.dataset,
            record.session_date,
            record.run_id,
            record.schema_version,
            record.producer_version,
        )
        partitions[key].append(record)

    for group in partitions.values():
        publisher.publish(group)
    return sealed
