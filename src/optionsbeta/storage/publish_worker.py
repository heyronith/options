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
from optionsbeta.storage.writer_authority import hold_writer


@dataclass(slots=True)
class PartitionPublishResult:
    sealed: list[StoredRecord] = field(default_factory=list)
    committed_partitions: int = 0
    failed_partitions: int = 0
    committed_rows: int = 0
    failed_rows: int = 0
    durable_pressure: int = 0
    failed_identities: list[tuple[str, int]] = field(default_factory=list)


class PartitionPublishError(RuntimeError):
    """Raised after a partition failure; earlier partitions may already be durable."""

    def __init__(self, message: str, *, result: PartitionPublishResult) -> None:
        super().__init__(message)
        self.result = result


def seal_and_publish_partitioned(
    items: Sequence[TapItem],
    *,
    fence: RightsFence,
    publisher: LocalParquetPublisher,
) -> list[StoredRecord]:
    """Seal pending captures, flush catalog under budget, publish per partition."""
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
    with hold_writer(publisher.root):
        for item in items:
            if isinstance(item, PendingCapture):
                result.sealed.append(producer.materialize(item, persist_catalog=False))
            else:
                result.sealed.append(item)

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
                continue
            except Exception as exc:
                result.failed_partitions += 1
                result.failed_rows += len(group)
                for record in group:
                    result.failed_identities.append((record.symbol, int(record.sequence)))
                raise PartitionPublishError(str(exc), result=result) from exc
    return result
