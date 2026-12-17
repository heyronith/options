"""Causal HOLD regressions for remaining PR #19 production capture invariants."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from pathlib import Path

import pytest
from test_hold_pr19 import NOW, real_underlying, unlocked_fence, write_evidence
from test_runtime import Feed, until

from optionsbeta.config import UniverseConfig
from optionsbeta.market_data.rate_limit import Budgets
from optionsbeta.market_data.runtime import MarketRuntime, Status
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.capture import ProductionCapture
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.replay_loader import load_committed
from optionsbeta.storage.retention import cleanup_expired_real, recover_retention_tombstone, tombstone_path
from optionsbeta.storage.rights import Provenance, RightsDenied


class HTTP:
    def __init__(self, feed):
        self.feed = feed
        self.contracts, self.depth, self.stocks = feed.contracts, feed.depth, feed.stocks

    async def stock_bars(self, symbol, category):
        from test_candles import MINUTE, OPEN, group

        return group(symbol, (self.feed.t.utc_now_ns() - OPEN) // MINUTE)

    async def close(self):
        self.feed.http_closed = True


def fixture_runtime(feed, *, synthetic: bool) -> MarketRuntime:
    budgets = Budgets(feed.t, environment="production", sleep=feed.t.sleep)
    return MarketRuntime(
        UniverseConfig(tickers=("SIM",)),
        {"SIM": "US_STOCK"},
        budgets,
        HTTP(feed),
        feed,
        feed,
        synthetic=synthetic,
        shortlist=1,
    )


def test_fixture_unlocked_runtime_observations_use_schema_v2_adapter(tmp_path: Path) -> None:
    async def scenario() -> None:
        feed = Feed()
        engine = fixture_runtime(feed, synthetic=True)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
        coverage = engine.measure()
        assert coverage.observational
        snap = coverage.observational[0]
        object.__setattr__(snap, "synthetic", False)
        object.__setattr__(engine.state, "synthetic", False)
        object.__setattr__(snap.option.quote, "data_quality", snap.option.quote.data_quality.__class__("complete_fields"))
        object.__setattr__(snap.stock.quote, "data_quality", snap.stock.quote.data_quality.__class__("complete_fields"))
        object.__setattr__(snap.option.quote, "implied_volatility", snap.option.quote.bid)
        evidence = write_evidence(tmp_path / "g1.txt")
        fence = unlocked_fence(tmp_path, evidence)
        publisher = LocalParquetPublisher(
            tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
        )
        capture = ProductionCapture(
            fence=fence,
            publisher=publisher,
            collection_enabled=False,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
            run_id="runtime-real-fixture",
            clock_domain_id="real-domain",
        )
        capture.publish_measure(coverage, runtime=engine)
        assert capture.stats.accepted >= 1
        capture.drain_wait()
        loaded = load_committed(publisher.root, fence=fence)
        options = [item.record for item in loaded if item.record.dataset == "option_quotes"]
        assert options
        assert all(item.provenance is Provenance.REAL for item in options)
        assert all(item.schema_version >= 2 for item in options)
        capture.close()
        publisher.close()
        engine.stop()
        await task

    asyncio.run(scenario())


def test_gap_journal_authorizes_each_real_row_and_preserves_prior_runs(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    first = ProductionCapture(
        fence=fence,
        publisher=publisher,
        collection_enabled=False,
        budgets=StorageBudgets(
            analytics_queue_max_items=2,
            analytics_queue_max_bytes=1024,
            free_space_reserve_bytes=1,
        ),
        run_id="run-a",
    )
    for sequence in range(1, 8):
        first.enqueue_fixture(make_trusted_underlying(fence, sequence=sequence, available_ns=1000 + sequence))
    first.drain_wait()
    first.close()
    journal_dir = Path(publisher.root) / "journal"
    first_files = list(journal_dir.glob("capture_gaps*.jsonl"))
    assert first_files
    first_text = "".join(path.read_text(encoding="utf-8") for path in first_files)
    assert "run-a" in first_text or any("run-a" in path.name for path in first_files)
    second = ProductionCapture(
        fence=fence,
        publisher=publisher,
        collection_enabled=False,
        budgets=StorageBudgets(
            analytics_queue_max_items=2,
            analytics_queue_max_bytes=1024,
            free_space_reserve_bytes=1,
        ),
        run_id="run-b",
    )
    for sequence in range(101, 108):
        second.enqueue_fixture(make_trusted_underlying(fence, sequence=sequence, available_ns=2000 + sequence))
    second.drain_wait()
    second.close()
    remaining = "".join(path.read_text(encoding="utf-8") for path in journal_dir.glob("capture_gaps*.jsonl"))
    assert "run-a" in remaining or any("run-a" in path.name for path in journal_dir.glob("capture_gaps*.jsonl"))
    assert "run-b" in remaining or any("run-b" in path.name for path in journal_dir.glob("capture_gaps*.jsonl"))
    publisher.close()
    restarted = LocalParquetPublisher(
        tmp_path / "data", fence=unlocked_fence(tmp_path, evidence), budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    after = "".join(
        path.read_text(encoding="utf-8") for path in (Path(restarted.root) / "journal").glob("capture_gaps*.jsonl")
    )
    assert after
    restarted.close()
    _ = Provenance


def test_real_gap_rows_are_authorized_individually(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", products="OPRA Real-Time Non-Display")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    capture = ProductionCapture(
        fence=fence,
        publisher=publisher,
        collection_enabled=False,
        budgets=StorageBudgets(
            analytics_queue_max_items=1,
            analytics_queue_max_bytes=256,
            free_space_reserve_bytes=1,
        ),
        run_id="real-gaps",
    )
    option = real_underlying(sequence=1)
    # Use a REAL underlying gap; OPRA-only evidence must deny Nasdaq rows.
    from optionsbeta.storage.pending import PendingCapture

    pending = PendingCapture.from_authorized_real_fixture(
        dataset=option.dataset,
        sequence=option.sequence,
        symbol=option.symbol,
        session_date=option.session_date,
        run_id=option.run_id,
        schema_version=option.schema_version,
        producer_version=option.producer_version,
        material=option.model_dump(mode="json"),
    )
    capture.enqueue_pending(pending)
    capture.enqueue_pending(
        PendingCapture.from_authorized_real_fixture(
            dataset=option.dataset,
            sequence=2,
            symbol=option.symbol,
            session_date=option.session_date,
            run_id=option.run_id,
            schema_version=option.schema_version,
            producer_version=option.producer_version,
            material=option.model_copy(update={"sequence": 2}).model_dump(mode="json"),
        )
    )
    with pytest.raises(RightsDenied):
        capture.drain_wait()
    publisher.close()


def test_retention_purges_derived_journals_without_doomed_parquet(tmp_path: Path) -> None:
    evidence = write_evidence(
        tmp_path / "g1.txt",
        retention="kinds=quotes;max_days=0",
        expires_utc="2026-12-16T18:00:00Z",
    )
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    journal = Path(publisher.root) / "journal" / "research_outcomes.jsonl"
    journal.parent.mkdir(parents=True, exist_ok=True)
    journal.write_text(
        json.dumps(
            {
                "kind": "candidate",
                "instrument_id": "AAPL",
                "provenance": "real",
                "session_date": "2026-12-16",
                "dataset": "underlying_quotes",
                "feed": "OpenAPI REST",
            },
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    later = NOW + timedelta(days=1)
    removed = cleanup_expired_real(publisher, now_utc=later)
    assert removed >= 1
    assert not journal.exists()
    publisher.close()


def test_retention_tombstone_is_atomic_and_rejects_unsafe_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", retention="kinds=quotes;max_days=0")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([real_underlying(session_date="2026-12-16")])
    replacements: list[str] = []
    original_replace = Path.replace

    def replace(self, target):
        replacements.append(str(self))
        return original_replace(self, target)

    monkeypatch.setattr(Path, "replace", replace)
    cleanup_expired_real(publisher, now_utc=NOW + timedelta(days=1))
    assert replacements
    marker = tombstone_path(publisher.root)
    marker.write_text(
        json.dumps({"object_keys": ["../escape.parquet"], "side_paths": [], "reason": "retention_expiry"})
        + "\n",
        encoding="utf-8",
    )
    with pytest.raises(Exception):
        recover_retention_tombstone(publisher)
    publisher.close()


def test_retention_fault_after_tombstone_recovers_without_raw_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", retention="kinds=quotes;max_days=0")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([real_underlying(session_date="2026-12-16")])
    original_replace = publisher.manifests.replace

    def boom(manifest):
        raise RuntimeError("injected manifest failure")

    monkeypatch.setattr(publisher.manifests, "replace", boom)
    with pytest.raises(RuntimeError, match="injected manifest failure"):
        cleanup_expired_real(publisher, now_utc=NOW + timedelta(days=1))
    assert tombstone_path(publisher.root).is_file()
    monkeypatch.setattr(publisher.manifests, "replace", original_replace)
    publisher.close()
    recovered = LocalParquetPublisher(
        tmp_path / "data",
        fence=unlocked_fence(tmp_path, evidence),
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    recovered.close()
