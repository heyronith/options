from __future__ import annotations

import asyncio
from pathlib import Path

from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import EventBus
from optionsbeta.core.schemas import EventType
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.records import ObservationKind
from optionsbeta.storage.replay_loader import replay_committed_underlying
from optionsbeta.storage.rights import RightsFence


def test_replay_through_existing_engine_orders_by_availability(tmp_path: Path) -> None:
    fence = RightsFence()
    root = tmp_path / "parquet"
    publisher = LocalParquetPublisher(
        root, fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    # Publish out of availability order; loader must sort by available_ns + tie-break.
    publisher.publish(
        [
            make_trusted_underlying(
                fence,
                sequence=2,
                available_ns=3000,
                observation_kind=ObservationKind.REOBSERVATION,
            ),
            make_trusted_underlying(
                fence,
                sequence=1,
                available_ns=1000,
                observation_kind=ObservationKind.SOURCE_CHANGE,
            ),
        ]
    )

    async def scenario() -> None:
        bus = EventBus(queue_capacity=8)
        sub = bus.subscribe()
        clock = ReplayClock(start_utc_ns=1)
        replay_task = asyncio.create_task(
            replay_committed_underlying(root, fence=fence, bus=bus, clock=clock)
        )
        first = await sub.get()
        assert first.event_type is EventType.UNDERLYING_QUOTE
        assert first.received_timestamp_ns == 1000
        assert first.sequence_number == 1
        sub.acknowledge(first.event_id)
        second = await sub.get()
        assert second.received_timestamp_ns == 3000
        assert second.sequence_number == 2
        # Replay uses availability, not quote-change alone (source_ns differs).
        assert second.payload.timestamp_ns != second.received_timestamp_ns
        sub.acknowledge(second.event_id)
        summary = await replay_task
        assert summary.events_published == 2

    asyncio.run(scenario())
