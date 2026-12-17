"""Workstream A engineering: evidence, ownership, schema v2, collector, retention."""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from datetime import datetime, timezone
from pathlib import Path

import pytest

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.collect import CLOCK_LEAD_NS, CollectorError, FixtureCollector, report_unsupported_replay
from optionsbeta.storage.duckdb_analytics import DuckDBAnalytics
from optionsbeta.storage.evidence import parse_rights_evidence
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher, PRODUCER_VERSION
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.reader import LocalCommittedReader
from optionsbeta.storage.records import ObservationKind, StoredOptionQuote
from optionsbeta.storage.replay_loader import load_committed
from optionsbeta.storage.retention import parse_retention_window
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, Sink, SyntheticCatalog, content_seal
from optionsbeta.storage.root_lock import OwnershipError
from optionsbeta.storage.seal_material import seal_material

NOW = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)


def _write_evidence(path: Path, **overrides: str) -> Path:
    fields = {
        "scope": "local_research_opra_nondisplay_no_redistrib",
        "products": "OPRA Real-Time Non-Display,Nasdaq Basic Non-Display",
        "feeds": "OpenAPI REST,OpenAPI stream,underlying M1 candles",
        "source": "Webull OpenAPI non-display",
        "retention": "kinds=quotes_and_bars;max_days=30",
        "derived_use": "yes;bounds=private_research",
        "sinks": "local_parquet",
        "effective_utc": "2026-12-01T00:00:00Z",
        "expires_utc": "until_revoked",
        "review_by_utc": "2027-01-01T00:00:00Z",
        "revocation": "status=active;detect=owner_notice",
        "source_docs": "redacted exhibit titles only",
        "fail_closed": "missing_expired_revoked_mismatched_scope_denies_real_persistence",
    }
    fields.update(overrides)
    lines = ["G1_RIGHTS_EVIDENCE_RECORDED"]
    lines.extend(f"{key}: {value}" for key, value in fields.items())
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _unlocked_fence(tmp_path: Path, evidence: Path) -> RightsFence:
    return RightsFence(
        catalog=SyntheticCatalog(tmp_path / "catalog.json"),
        allow_real_market_persistence=True,
        rights_evidence_path=evidence,
        now_utc=NOW,
        expected_scope="local_research_opra_nondisplay_no_redistrib",
    )


def _real_underlying(*, sequence: int, available_ns: int) -> StoredOptionQuote | object:
    from optionsbeta.storage.records import StoredUnderlyingQuote

    return StoredUnderlyingQuote(
        producer_version=PRODUCER_VERSION,
        run_id="real-run",
        clock_domain_id="real-domain",
        sequence=sequence,
        session_date="2026-12-15",
        symbol="AAPL",
        instrument_id="AAPL",
        source_ns=available_ns - 50,
        request_ns=available_ns - 20,
        receipt_ns=available_ns - 10,
        available_ns=available_ns,
        cutoff_ns=available_ns,
        bid="1.00",
        ask="1.05",
        bid_size=1,
        ask_size=1,
        observation_kind=ObservationKind.SOURCE_CHANGE,
        provenance=Provenance.REAL,
    )


def test_incomplete_evidence_cannot_unlock_real(tmp_path: Path) -> None:
    evidence = tmp_path / "g1.txt"
    evidence.write_text("G1_RIGHTS_EVIDENCE_RECORDED\nscope: local-research-only\n", encoding="utf-8")
    fence = RightsFence(
        catalog=SyntheticCatalog(tmp_path / "catalog.json"),
        allow_real_market_persistence=True,
        rights_evidence_path=evidence,
        now_utc=NOW,
    )
    with pytest.raises(RightsDenied):
        fence.allow_persist(Provenance.REAL, Sink.PARQUET, session_date="2026-12-15")


def test_complete_fixture_evidence_unlocks_real_in_process(tmp_path: Path) -> None:
    evidence = _write_evidence(tmp_path / "g1.txt")
    fence = _unlocked_fence(tmp_path, evidence)
    parsed = parse_rights_evidence(
        evidence, now_utc=NOW, expected_scope="local_research_opra_nondisplay_no_redistrib"
    )
    assert parsed.scope.startswith("local_research")
    fence.allow_persist(
        Provenance.REAL,
        Sink.PARQUET,
        session_date="2026-12-15",
        dataset="underlying_quotes",
        product="Nasdaq Basic Non-Display",
        feed="OpenAPI REST",
    )
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([_real_underlying(sequence=1, available_ns=1000)])
    loaded = load_committed(tmp_path / "data", fence=fence)
    assert len(loaded) == 1
    assert loaded[0].record.provenance is Provenance.REAL
    publisher.close()


def test_expired_revoked_overdue_and_unknown_retention_deny(tmp_path: Path) -> None:
    expired = _write_evidence(tmp_path / "expired.txt", expires_utc="2026-12-10T00:00:00Z")
    with pytest.raises(RightsDenied, match="expired"):
        parse_rights_evidence(
            expired, now_utc=NOW, expected_scope="local_research_opra_nondisplay_no_redistrib"
        )
    overdue = _write_evidence(tmp_path / "overdue.txt", review_by_utc="2026-12-01T00:00:00Z")
    with pytest.raises(RightsDenied, match="overdue"):
        parse_rights_evidence(
            overdue, now_utc=NOW, expected_scope="local_research_opra_nondisplay_no_redistrib"
        )
    revoked = _write_evidence(tmp_path / "revoked.txt", revocation="status=revoked")
    with pytest.raises(RightsDenied, match="revoked"):
        parse_rights_evidence(
            revoked, now_utc=NOW, expected_scope="local_research_opra_nondisplay_no_redistrib"
        )
    unknown = _write_evidence(tmp_path / "unknown.txt", retention="quotes only", expires_utc="2027-01-01T00:00:00Z")
    evidence = parse_rights_evidence(
        unknown, now_utc=NOW, expected_scope="local_research_opra_nondisplay_no_redistrib"
    )
    with pytest.raises(RightsDenied, match="unknown retention"):
        parse_retention_window(evidence.retention, expires_until_revoked=False)
    fence = _unlocked_fence(tmp_path, unknown)
    with pytest.raises(RightsDenied):
        fence.allow_read(
            Provenance.REAL,
            session_date="2026-12-15",
            dataset="underlying_quotes",
            product="Nasdaq Basic Non-Display",
            feed="OpenAPI REST",
        )


def test_expired_session_retention_denies_real_read(tmp_path: Path) -> None:
    evidence = _write_evidence(tmp_path / "g1.txt", retention="kinds=quotes;max_days=0")
    fence = _unlocked_fence(tmp_path, evidence)
    with pytest.raises(RightsDenied, match="retention"):
        fence.allow_read(
            Provenance.REAL,
            session_date="2026-12-14",
            dataset="underlying_quotes",
            product="Nasdaq Basic Non-Display",
            feed="OpenAPI REST",
        )


def test_synthetic_paths_independent_of_g1(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    row = make_trusted_underlying(fence, sequence=1, available_ns=1000)
    fence.allow_persist(
        Provenance.TRUSTED_SYNTHETIC,
        Sink.PARQUET,
        trust_token=row.trust_token,
        payload=seal_material(row),
    )


def test_second_writer_constructor_fails_while_holder_live(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    first = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    with pytest.raises(OwnershipError):
        LocalParquetPublisher(
            tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
        )
    first.close()
    assert (tmp_path / "data" / ".writer.lock").exists()
    second = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    second.close()
    assert (tmp_path / "data" / ".writer.lock").exists()


def test_readers_do_not_construct_a_second_writer(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([make_trusted_underlying(fence, sequence=1, available_ns=1000)])
    reader = LocalCommittedReader(tmp_path / "data", fence=fence)
    assert len(reader.verified_paths()) == 1
    loaded = load_committed(tmp_path / "data", fence=fence)
    assert len(loaded) == 1
    with DuckDBAnalytics(
        tmp_path / "data",
        spill_dir=tmp_path / "spill",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    ) as db:
        assert db.count_committed_rows("underlying_quotes") == 1
    publisher.close()


def test_cross_process_lock_fails_closed(tmp_path: Path) -> None:
    root = tmp_path / "data"
    script = textwrap.dedent(
        f"""
        import time
        from pathlib import Path
        from optionsbeta.storage.root_lock import acquire_root_ownership
        lock = acquire_root_ownership(Path({str(root)!r}))
        print("held", flush=True)
        time.sleep(8)
        """
    )
    env = os.environ.copy()
    src = str(Path(__file__).resolve().parents[1] / "src")
    env["PYTHONPATH"] = src + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    child = subprocess.Popen(
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    try:
        assert child.stdout is not None
        line = child.stdout.readline()
        assert "held" in line
        fence = make_fence(tmp_path / "catalog.json")
        with pytest.raises(OwnershipError):
            LocalParquetPublisher(
                root, fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
            )
    finally:
        child.kill()
        child.wait(timeout=5)
    fence = make_fence(tmp_path / "catalog.json")
    recovered = LocalParquetPublisher(
        root, fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    recovered.close()


def test_schema_v1_remains_replayable_and_v2_round_trips(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    producer = TrustedSyntheticProducer(fence)
    v1 = producer.option(sequence=1, available_ns=1000)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([v1])
    loaded = load_committed(tmp_path / "data", fence=fence)
    assert loaded[0].record.schema_version == 1
    assert loaded[0].record.implied_volatility is None
    unsigned = StoredOptionQuote(
        schema_version=2,
        producer_version=v1.producer_version,
        run_id=v1.run_id,
        clock_domain_id=v1.clock_domain_id,
        sequence=2,
        session_date=v1.session_date,
        symbol=v1.symbol,
        instrument_id=v1.instrument_id,
        underlying=v1.underlying,
        right=v1.right,
        strike=v1.strike,
        expiration_ns=v1.expiration_ns,
        contract_multiplier=v1.contract_multiplier,
        exercise_style=v1.exercise_style,
        settlement_type=v1.settlement_type,
        terms_effective_ns=v1.terms_effective_ns,
        source_ns=v1.source_ns + 1,
        request_ns=v1.request_ns,
        receipt_ns=v1.receipt_ns,
        available_ns=2000,
        cutoff_ns=2000,
        bid=v1.bid,
        ask=v1.ask,
        bid_size=v1.bid_size,
        ask_size=v1.ask_size,
        provenance=Provenance.TRUSTED_SYNTHETIC,
        trust_token="pending",
        implied_volatility="0.25",
        delta="0.50",
    )
    seal = content_seal(seal_material(unsigned))
    fence.catalog.register(seal, persist=False)
    v2 = unsigned.model_copy(update={"trust_token": seal})
    publisher.publish([v2])
    loaded = load_committed(tmp_path / "data", fence=fence)
    versions = {item.record.schema_version for item in loaded}
    assert versions == {1, 2}
    v2_loaded = next(item.record for item in loaded if item.record.schema_version == 2)
    assert str(v2_loaded.implied_volatility) == "0.25"
    assert v2_loaded.gamma is None
    publisher.close()


def test_fixture_collector_captures_arrivals_membership_and_gaps(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    producer = TrustedSyntheticProducer(fence)
    quote = producer.underlying(sequence=1, available_ns=1000)
    frame = producer.decision_frame(
        sequence=1,
        cutoff_ns=1000,
        mono_ns=1000,
        expected_json='["SIM"]',
        admitted_json="[]",
        missing_json='["SIM"]',
        candle_refs_json="[]",
        gap_id="gap-1",
    )
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    collector = FixtureCollector(publisher)
    capture = collector.ingest([quote, frame], now_ns=1000)
    assert capture.arrivals
    assert capture.membership[0].missing == ("SIM",)
    assert "gap-1" in capture.gaps
    assert report_unsupported_replay(capture) == ()
    publisher.close()


def test_collector_rejects_future_leading_source_stamp(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    quote = make_trusted_underlying(fence, sequence=1, available_ns=1_000_000_000)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    collector = FixtureCollector(publisher)
    with pytest.raises(CollectorError, match="clock-uncertainty"):
        collector.ingest([quote], now_ns=quote.source_ns - CLOCK_LEAD_NS - 1)
    publisher.close()


def test_collection_cannot_be_enabled_in_committed_config() -> None:
    from optionsbeta.config import CollectionConfig
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        CollectionConfig(enabled=True)
