"""Remaining PR #19 HOLD regressions. Fail closed on current head e773b3a."""

from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.capture import ProductionCapture
from optionsbeta.storage.duckdb_analytics import DuckDBAnalytics
from optionsbeta.storage.evidence import parse_rights_evidence
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher, PRODUCER_VERSION
from optionsbeta.storage.pending import PendingCapture
from optionsbeta.storage.records import FrameKind, ObservationKind, StoredDecisionFrame, StoredUnderlyingQuote
from optionsbeta.storage.retention import cleanup_expired_real, parse_retention_window
from optionsbeta.storage.rights import Provenance, RightsDenied, Sink

from test_hold_pr19 import NOW, SCOPE, real_underlying, unlocked_fence, write_evidence


def test_capture_overflow_does_not_fsync_on_owner_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    capture = ProductionCapture(
        fence=fence,
        publisher=publisher,
        collection_enabled=False,
        budgets=StorageBudgets(
            analytics_queue_max_items=2,
            analytics_queue_max_bytes=1024,
            free_space_reserve_bytes=1,
        ),
    )
    owner = threading.get_ident()
    held_on_owner = []

    import optionsbeta.storage.capture as capture_mod
    import optionsbeta.storage.writer_authority as authority

    original = authority.hold_writer

    def spy(root):
        if threading.get_ident() == owner:
            held_on_owner.append(root)
        return original(root)

    monkeypatch.setattr(capture_mod, "hold_writer", spy)
    dropped = 0
    for sequence in range(1, 8):
        result = capture.enqueue_fixture(
            make_trusted_underlying(fence, sequence=sequence, available_ns=1000 + sequence)
        )
        if result == "dropped_gap":
            dropped += 1
    assert dropped >= 1
    assert held_on_owner == []
    capture.close()
    publisher.close()


def test_gap_journal_is_bounded_owned_and_persisted_off_caller(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    capture = ProductionCapture(
        fence=fence,
        publisher=publisher,
        collection_enabled=False,
        budgets=StorageBudgets(
            analytics_queue_max_items=2,
            analytics_queue_max_bytes=1024,
            free_space_reserve_bytes=1,
        ),
    )
    for sequence in range(1, 320):
        capture.enqueue_fixture(
            make_trusted_underlying(fence, sequence=sequence, available_ns=1000 + sequence)
        )
    journal = Path(publisher.root) / "journal" / "capture_gaps.runtime-synth.jsonl"
    assert not journal.exists()
    capture.drain_wait()
    assert journal.is_file()
    lines = [line for line in journal.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert lines
    assert len(lines) <= 256
    payload = json.loads(lines[0])
    assert payload["reason"] == "dropped_gap"
    assert payload["provenance"] == "trusted_synthetic"
    assert "bid" not in payload
    assert capture.stats.gap_loss_watermark >= 1
    capture.close()
    publisher.close()
    with pytest.raises(Exception):
        capture._persist_pending_gaps()


def test_publish_measure_updates_capture_stats_from_runtime_frames(tmp_path: Path) -> None:
    import asyncio

    from test_runtime import Feed, runtime, until

    from optionsbeta.market_data.runtime import Status

    async def scenario() -> None:
        feed = Feed()
        engine = runtime(feed)
        task = asyncio.create_task(engine.run())
        assert await feed.acks.get() == 1
        feed.push()
        await asyncio.wait_for(until(engine, lambda: engine.status == Status.READY), timeout=5)
        fence = make_fence(tmp_path / "catalog.json")
        publisher = LocalParquetPublisher(
            tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
        )
        capture = ProductionCapture(
            fence=fence,
            publisher=publisher,
            collection_enabled=False,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
            run_id="runtime-synth",
            clock_domain_id="synth-domain",
        )
        coverage = engine.measure()
        capture.publish_measure(coverage, runtime=engine)
        assert capture.stats.accepted >= 1
        assert capture.stats.frame_refs
        capture.drain_wait()
        capture.close()
        publisher.close()
        engine.stop()
        await task

    asyncio.run(scenario())


def test_authorized_real_pending_is_not_relabeled_synthetic(tmp_path: Path) -> None:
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
    )
    row = real_underlying(sequence=1)
    pending = PendingCapture.from_authorized_real_fixture(
        dataset=row.dataset,
        sequence=row.sequence,
        symbol=row.symbol,
        session_date=row.session_date,
        run_id=row.run_id,
        schema_version=row.schema_version,
        producer_version=row.producer_version,
        material=row.model_dump(mode="json"),
    )
    assert pending.material["provenance"] == Provenance.REAL.value
    result = capture.enqueue_pending(pending)
    assert result == "accepted"
    capture.drain_wait()
    from optionsbeta.storage.replay_loader import load_committed

    loaded = load_committed(publisher.root, fence=fence)
    assert loaded
    assert loaded[0].record.provenance is Provenance.REAL
    capture.close()
    publisher.close()


def test_cleanup_removes_expired_real_derived_journals(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", retention="kinds=quotes;max_days=0")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([real_underlying(session_date="2026-12-16")])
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
    removed = cleanup_expired_real(publisher, now_utc=NOW + timedelta(days=1))
    assert removed >= 1
    assert not journal.exists()
    publisher.close()


def test_cleanup_commits_tombstone_before_physical_delete(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", retention="kinds=quotes;max_days=0")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([real_underlying(session_date="2026-12-16")])
    order: list[str] = []
    original_replace = publisher.manifests.replace
    original_unlink = Path.unlink

    def replace(manifest):
        order.append("manifest")
        return original_replace(manifest)

    def unlink(self, *args, **kwargs):
        if self.suffix == ".parquet" or str(self).endswith(".parquet"):
            order.append("unlink")
        return original_unlink(self, *args, **kwargs)

    monkeypatch.setattr(publisher.manifests, "replace", replace)
    monkeypatch.setattr(Path, "unlink", unlink)
    removed = cleanup_expired_real(publisher, now_utc=NOW + timedelta(days=1))
    assert removed >= 1
    assert "manifest" in order
    assert "unlink" in order
    assert order.index("manifest") < order.index("unlink")
    publisher.close()


def test_constructor_recovers_expired_real_rows_before_identity_rebuild(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", retention="kinds=quotes;max_days=0")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([real_underlying(session_date="2026-12-16")])
    publisher.close()
    later = unlocked_fence(tmp_path, evidence)
    later._now_utc = NOW + timedelta(days=1)
    recovered = LocalParquetPublisher(
        tmp_path / "data", fence=later, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    removed = cleanup_expired_real(recovered, now_utc=NOW + timedelta(days=1))
    assert removed >= 1
    recovered.close()


def test_cleanup_allowed_when_evidence_expires_without_raw_read(tmp_path: Path) -> None:
    evidence = write_evidence(
        tmp_path / "g1.txt",
        retention="kinds=quotes;max_days=0",
        expires_utc="2026-12-16T18:00:00Z",
    )
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([real_underlying(session_date="2026-12-16")])
    later = NOW + timedelta(days=1)
    with pytest.raises(RightsDenied):
        parse_rights_evidence(evidence, now_utc=later, expected_scope=SCOPE)
    removed = cleanup_expired_real(publisher, now_utc=later)
    assert removed >= 1
    publisher.close()


def test_duckdb_bounds_use_one_authorized_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([make_trusted_underlying(fence, sequence=1, available_ns=1000)])
    calls = {"n": 0}
    original = DuckDBAnalytics._validate_all_rows

    with DuckDBAnalytics(
        tmp_path / "data",
        spill_dir=tmp_path / "spill",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    ) as db:
        verified = db._reader.verified_paths

        def counted(dataset: str | None = None):
            calls["n"] += 1
            return verified(dataset=dataset)

        monkeypatch.setattr(db._reader, "verified_paths", counted)
        bounds = db.available_ns_bounds("underlying_quotes")
        assert bounds == (1000, 1000)
        assert calls["n"] == 1
    publisher.close()
    _ = original


def test_unknown_typed_clause_keys_and_flags_are_rejected(tmp_path: Path) -> None:
    with pytest.raises(RightsDenied):
        parse_retention_window("kinds=quotes;max_days=30;deny", expires_until_revoked=False)
    with pytest.raises(RightsDenied):
        parse_rights_evidence(
            write_evidence(tmp_path / "derived.txt", derived_use="yes;bounds=private_research;deny=true"),
            now_utc=NOW,
            expected_scope=SCOPE,
        )
    with pytest.raises(RightsDenied):
        parse_rights_evidence(
            write_evidence(tmp_path / "rev.txt", revocation="status=active;detect=owner_notice;extra=1"),
            now_utc=NOW,
            expected_scope=SCOPE,
        )


def test_identity_rebuild_uses_feed_for_record(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", feeds="OpenAPI stream")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    stream = real_underlying(sequence=1)
    stream = stream.model_copy(update={"request_ns": None})
    publisher.publish([stream])
    publisher.close()
    restarted_fence = unlocked_fence(tmp_path, evidence)
    restarted = LocalParquetPublisher(
        tmp_path / "data", fence=restarted_fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    restarted.close()


def test_decision_frame_binds_all_referenced_products(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", products="OPRA Real-Time Non-Display")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    frame = StoredDecisionFrame(
        producer_version=PRODUCER_VERSION,
        run_id="real-run",
        clock_domain_id="real-domain",
        sequence=1,
        session_date="2026-12-15",
        instrument_id="frame-1",
        frame_kind=FrameKind.PAIRED,
        cutoff_ns=1000,
        mono_ns=1000,
        clock_ok=True,
        receipt_ns=1000,
        available_ns=1000,
        expected_json='["AAPL","AAPL-OPT"]',
        admitted_json='[{"underlying_symbol":"AAPL","option_symbol":"AAPL-OPT"}]',
        missing_json="[]",
        candle_refs_json='[{"instrument_id":"AAPL","dataset":"candles"}]',
        provenance=Provenance.REAL,
    )
    with pytest.raises(RightsDenied):
        publisher.publish([frame])
    publisher.close()
    _ = (Sink, StoredUnderlyingQuote, ObservationKind, datetime, timezone)
