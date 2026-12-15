from __future__ import annotations

import asyncio
from pathlib import Path

from optionsbeta.core.clock import ReplayClock
from optionsbeta.core.event_bus import EventBus
from optionsbeta.core.schemas import EventType
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.records import ObservationKind
from optionsbeta.storage.replay_loader import load_committed, replay_committed


def test_full_provenance_roundtrip_and_bus_replay(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    root = tmp_path / "parquet"
    publisher = LocalParquetPublisher(
        root, fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    producer = TrustedSyntheticProducer(fence)
    underlying = [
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
    options = [
        producer.option(sequence=1, available_ns=1500),
        producer.option(sequence=2, available_ns=2500, observation_kind=ObservationKind.REOBSERVATION),
    ]
    candles = [
        producer.candle(
            sequence=1,
            available_ns=4000,
            start_ns=1000,
            end_ns=2000,
            revision=0,
        ),
        producer.candle(
            sequence=2,
            available_ns=5000,
            start_ns=1000,
            end_ns=2000,
            revision=1,
        ),
    ]
    publisher.publish(underlying)
    publisher.publish(options)
    publisher.publish(candles)

    loaded = load_committed(root, fence=fence)
    assert len(loaded) == 6
    # Availability order across datasets.
    assert [item.replay_available_ns for item in loaded] == [1000, 1500, 2500, 3000, 4000, 5000]
    # Full provenance preserved (not collapsed away).
    first_u = next(item for item in loaded if item.record.dataset == "underlying_quotes" and item.record.sequence == 1)
    assert first_u.record.request_ns is not None
    assert first_u.record.receipt_ns < first_u.replay_available_ns or first_u.record.receipt_ns <= first_u.record.available_ns
    assert first_u.record.cutoff_ns >= first_u.record.available_ns
    assert first_u.record.mono_delta_ns is not None

    async def scenario() -> None:
        bus = EventBus(queue_capacity=16)
        sub = bus.subscribe()
        clock = ReplayClock(start_utc_ns=1)
        replay_task = asyncio.create_task(
            replay_committed(root, fence=fence, bus=bus, clock=clock)
        )
        seen = []
        for _ in range(6):
            event = await sub.get()
            seen.append((event.event_type, event.received_timestamp_ns, event.sequence_number))
            sub.acknowledge(event.event_id)
        summary, observations = await replay_task
        assert summary.events_published == 6
        assert len(observations) == 6
        assert seen[0][0] is EventType.UNDERLYING_QUOTE
        assert seen[0][1] == 1000

    asyncio.run(scenario())
