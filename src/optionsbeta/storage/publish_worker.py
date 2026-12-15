"""Worker-side seal + partitioned Parquet publish (never on owner loop)."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Sequence

from optionsbeta.storage.analytics_tap import TapItem
from optionsbeta.storage.budgets import BudgetExceeded, DurableCommitPressure, directory_byte_size
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.pending import PendingCapture
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.records import StoredRecord
from optionsbeta.storage.rights import RightsFence


@dataclass(slots=True)
class PartitionPublishResult:
    sealed: list[StoredRecord] = field(default_factory=list)
    committed_partitions: int = 0
    failed_partitions: int = 0
    committed_rows: int = 0
    failed_rows: int = 0
    durable_pressure: int = 0


def seal_and_publish_partitioned(
    items: Sequence[TapItem],
    *,
    fence: RightsFence,
    publisher: LocalParquetPublisher,
) -> list[StoredRecord]:
    """Seal pending captures, flush catalog under budget, publish per partition.

    Returns sealed records. Inspect ``last_partition_result`` on the publisher
    is unnecessary — use the returned list length; failures raise after partial
    progress is recorded on the result attached to the exception when needed.
    Prefer ``seal_and_publish_partitioned_detailed`` for counts.
    """
    return seal_and_publish_partitioned_detailed(
        items, fence=fence, publisher=publisher
    ).sealed


def seal_and_publish_partitioned_detailed(
    items: Sequence[TapItem],
    *,
    fence: RightsFence,
    publisher: LocalParquetPublisher,
) -> PartitionPublishResult:
    producer = TrustedSyntheticProducer(fence)
    result = PartitionPublishResult()
    for item in items:
        if isinstance(item, PendingCapture):
            result.sealed.append(producer.materialize(item, persist_catalog=False))
        else:
            result.sealed.append(item)

    # Budget catalog flush before any Parquet write.
    projected = fence.catalog.projected_persist_bytes()
    current = directory_byte_size(publisher.root)
    if current + projected > publisher.budgets.staging_max_bytes:
        raise BudgetExceeded("catalog flush would exceed staging cap before publish")
    fence.catalog.flush()

    partitions: dict[tuple[str, str, str, int, str], list[StoredRecord]] = defaultdict(list)
    for record in result.sealed:
        key = (
            record.dataset,
            record.session_date,
            record.run_id,
            record.schema_version,
            record.producer_version,
        )
        partitions[key].append(record)

    for group in partitions.values():
        try:
            publisher.publish(group)
            result.committed_partitions += 1
            result.committed_rows += len(group)
        except DurableCommitPressure:
            result.committed_partitions += 1
            result.committed_rows += len(group)
            result.durable_pressure += 1
            # Durable success with pressure — do not count as failed.
            continue
        except Exception:
            result.failed_partitions += 1
            result.failed_rows += len(group)
            raise
    return result
