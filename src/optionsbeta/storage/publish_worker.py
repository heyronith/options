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
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, Sink, feed_for_record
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


def _materialize_real_pending(capture: PendingCapture, *, fence: RightsFence) -> StoredRecord:
    from optionsbeta.storage.pending import (
        ORIGIN_AUTHORIZED_REAL_FIXTURE,
        ORIGIN_RUNTIME_BRIDGE,
        _AUTHORIZED_ORIGINS,
    )
    from optionsbeta.storage.producer import _record_from_material

    if capture.origin not in _AUTHORIZED_ORIGINS:
        raise RightsDenied("unauthorized capture origin for REAL materialize")
    if capture.origin not in {ORIGIN_AUTHORIZED_REAL_FIXTURE, ORIGIN_RUNTIME_BRIDGE}:
        raise RightsDenied("REAL pending capture requires runtime or authorized fixture origin")
    if capture.material.get("provenance") != Provenance.REAL.value:
        raise RightsDenied("REAL pending capture provenance mismatch")
    material = {key: value for key, value in dict(capture.material).items() if key != "source_authority"}
    feed = "underlying M1 candles" if capture.dataset == "candles" else (
        "OpenAPI REST" if material.get("request_ns") is not None else "OpenAPI stream"
    )
    fence.allow_persist(
        Provenance.REAL,
        Sink.STAGING,
        session_date=capture.session_date,
        dataset=capture.dataset,
        feed=feed,
    )
    return _record_from_material(material, seal="")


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
                if item.material.get("provenance") == Provenance.REAL.value:
                    result.sealed.append(_materialize_real_pending(item, fence=fence))
                else:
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
