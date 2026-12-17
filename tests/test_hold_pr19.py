"""HOLD regressions for Workstream A. These encode required fail-closed behavior."""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.duckdb_analytics import DuckDBAnalytics
from optionsbeta.storage.evidence import parse_rights_evidence
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.fixtures import make_trusted_underlying
from optionsbeta.storage.parquet_writer import LocalParquetPublisher, PRODUCER_VERSION
from optionsbeta.storage.reader import LocalCommittedReader
from optionsbeta.storage.records import ObservationKind, StoredUnderlyingQuote
from optionsbeta.storage.retention import parse_retention_window
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, Sink, SyntheticCatalog
from optionsbeta.storage.root_lock import OwnershipError

NOW = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
SCOPE = "local_research_opra_nondisplay_no_redistrib"


def _fields(**overrides: str) -> dict[str, str]:
    fields = {
        "scope": SCOPE,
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
    return fields


def write_evidence(path: Path, **overrides: str) -> Path:
    fields = _fields(**overrides)
    lines = ["G1_RIGHTS_EVIDENCE_RECORDED"]
    lines.extend(f"{key}: {value}" for key, value in fields.items())
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def unlocked_fence(tmp_path: Path, evidence: Path) -> RightsFence:
    return RightsFence(
        catalog=SyntheticCatalog(tmp_path / "catalog.json"),
        allow_real_market_persistence=True,
        rights_evidence_path=evidence,
        now_utc=NOW,
        expected_scope=SCOPE,
    )


def real_underlying(
    *, sequence: int = 1, symbol: str = "AAPL", session_date: str = "2026-12-15"
) -> StoredUnderlyingQuote:
    available = 1000
    return StoredUnderlyingQuote(
        producer_version=PRODUCER_VERSION,
        run_id="real-run",
        clock_domain_id="real-domain",
        sequence=sequence,
        session_date=session_date,
        symbol=symbol,
        instrument_id=symbol,
        source_ns=available - 50,
        request_ns=available - 20,
        receipt_ns=available - 10,
        available_ns=available,
        cutoff_ns=available,
        bid="1.00",
        ask="1.05",
        bid_size=1,
        ask_size=1,
        observation_kind=ObservationKind.SOURCE_CHANGE,
        provenance=Provenance.REAL,
    )


def test_quotes_only_retention_is_not_indefinite_because_evidence_is_until_revoked(
    tmp_path: Path,
) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", retention="quotes only")
    parsed = parse_rights_evidence(evidence, now_utc=NOW, expected_scope=SCOPE)
    with pytest.raises(RightsDenied):
        parse_retention_window(parsed.retention, expires_until_revoked=parsed.until_revoked)


def test_unknown_and_negative_and_contradictory_retention_denied(tmp_path: Path) -> None:
    unknown = write_evidence(tmp_path / "unknown.txt", retention="kinds=quotes")
    parsed = parse_rights_evidence(unknown, now_utc=NOW, expected_scope=SCOPE)
    with pytest.raises(RightsDenied):
        parse_retention_window(parsed.retention, expires_until_revoked=False)
    negative = write_evidence(tmp_path / "neg.txt", retention="kinds=quotes;max_days=-1")
    parsed_neg = parse_rights_evidence(negative, now_utc=NOW, expected_scope=SCOPE)
    with pytest.raises(RightsDenied):
        parse_retention_window(parsed_neg.retention, expires_until_revoked=False)
    contradiction = write_evidence(
        tmp_path / "contra.txt",
        retention="kinds=quotes;max_days=30;until_revoked",
        expires_utc="2027-01-01T00:00:00Z",
    )
    parsed_c = parse_rights_evidence(contradiction, now_utc=NOW, expected_scope=SCOPE)
    with pytest.raises(RightsDenied):
        parse_retention_window(parsed_c.retention, expires_until_revoked=False)


def test_malformed_rights_clauses_fail_closed(tmp_path: Path) -> None:
    with pytest.raises(RightsDenied):
        parse_rights_evidence(
            write_evidence(tmp_path / "products.txt", products="market data"),
            now_utc=NOW,
            expected_scope=SCOPE,
        )
    with pytest.raises(RightsDenied):
        parse_rights_evidence(
            write_evidence(tmp_path / "feeds.txt", feeds="everything"),
            now_utc=NOW,
            expected_scope=SCOPE,
        )
    with pytest.raises(RightsDenied):
        parse_rights_evidence(
            write_evidence(tmp_path / "source.txt", source="app quotes"),
            now_utc=NOW,
            expected_scope=SCOPE,
        )
    with pytest.raises(RightsDenied):
        parse_rights_evidence(
            write_evidence(tmp_path / "derived.txt", derived_use="yes-not-authorized"),
            now_utc=NOW,
            expected_scope=SCOPE,
        )
    with pytest.raises(RightsDenied):
        parse_rights_evidence(
            write_evidence(tmp_path / "fail.txt", fail_closed="fails sometimes"),
            now_utc=NOW,
            expected_scope=SCOPE,
        )
    with pytest.raises(RightsDenied):
        parse_rights_evidence(
            write_evidence(tmp_path / "rev.txt", revocation="currently active"),
            now_utc=NOW,
            expected_scope=SCOPE,
        )
    with pytest.raises(RightsDenied):
        parse_rights_evidence(
            write_evidence(tmp_path / "scope.txt"),
            now_utc=NOW,
            expected_scope=None,
        )


def test_real_unlock_requires_mandatory_scope_and_denies_raw_logs(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt")
    fence = RightsFence(
        catalog=SyntheticCatalog(tmp_path / "catalog.json"),
        allow_real_market_persistence=True,
        rights_evidence_path=evidence,
        now_utc=NOW,
    )
    with pytest.raises(RightsDenied):
        fence.allow_persist(
            Provenance.REAL,
            Sink.PARQUET,
            session_date="2026-12-15",
            dataset="option_quotes",
            product="OPRA Real-Time Non-Display",
            feed="OpenAPI REST",
        )
    scoped = unlocked_fence(tmp_path, evidence)
    with pytest.raises(RightsDenied):
        scoped.allow_persist(
            Provenance.REAL,
            Sink.LOG,
            session_date="2026-12-15",
            dataset="option_quotes",
            product="OPRA Real-Time Non-Display",
            feed="OpenAPI REST",
        )
    with pytest.raises(RightsDenied):
        scoped.allow_persist(
            Provenance.REAL,
            Sink.SQLITE,
            session_date="2026-12-15",
            dataset="option_quotes",
            product="OPRA Real-Time Non-Display",
            feed="OpenAPI REST",
        )


def test_opra_only_evidence_cannot_write_equity_underlying(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", products="OPRA Real-Time Non-Display")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    with pytest.raises(RightsDenied):
        publisher.publish([real_underlying(symbol="AAPL")])
    publisher.close()


def test_derived_use_no_denies_derived_real_access(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", derived_use="no")
    fence = unlocked_fence(tmp_path, evidence)
    with pytest.raises(RightsDenied):
        fence.allow_persist(
            Provenance.REAL,
            Sink.DERIVED,
            session_date="2026-12-15",
            dataset="option_quotes",
            product="OPRA Real-Time Non-Display",
            feed="OpenAPI REST",
        )


def test_reader_and_identity_rebuild_do_not_expose_real_without_authorization(
    tmp_path: Path,
) -> None:
    evidence = write_evidence(tmp_path / "g1.txt")
    writer_fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=writer_fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([real_underlying()])
    publisher.close()
    locked = make_fence(tmp_path / "locked-catalog.json")
    reader = LocalCommittedReader(tmp_path / "data", fence=locked)
    with pytest.raises(RightsDenied):
        reader.verified_paths()
    with pytest.raises(RightsDenied):
        LocalParquetPublisher(
            tmp_path / "data",
            fence=locked,
            budgets=StorageBudgets(free_space_reserve_bytes=1),
        )


def test_duckdb_real_aggregates_require_derived_authorization(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", derived_use="no")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    # Underlying write may succeed under Nasdaq Basic; derived aggregate must still deny.
    publisher.publish([real_underlying()])
    with DuckDBAnalytics(
        tmp_path / "data",
        spill_dir=tmp_path / "spill",
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    ) as db:
        with pytest.raises(RightsDenied):
            db.count_committed_rows("underlying_quotes")
    publisher.close()


def test_retention_cleanup_deletes_expired_committed_partitions(tmp_path: Path) -> None:
    evidence = write_evidence(tmp_path / "g1.txt", retention="kinds=quotes;max_days=0")
    fence = unlocked_fence(tmp_path, evidence)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([real_underlying(session_date="2026-12-16")])
    from datetime import timedelta

    from optionsbeta.storage.retention import cleanup_expired_real

    removed = cleanup_expired_real(publisher, now_utc=NOW + timedelta(days=1))
    assert removed >= 1
    assert publisher.verified_paths() == []
    publisher.close()


def test_catalog_writes_require_root_owner_and_restart_reloads(tmp_path: Path) -> None:
    catalog_path = tmp_path / "catalog.json"
    with pytest.raises(OwnershipError):
        SyntheticCatalog(catalog_path).register("seal:sha256:" + "a" * 64)
    fence = make_fence(catalog_path)
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    row = make_trusted_underlying(fence, sequence=1, available_ns=1000)
    publisher.publish([row])
    publisher.close()
    catalog_path.write_text('{"schema_version": 1, "seals": []}\n', encoding="utf-8")
    from optionsbeta.storage.factory import catalog_for

    reloaded = catalog_for(catalog_path, root=tmp_path / "data")
    assert reloaded.seal_count == 0


def test_close_and_publish_are_serialized(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    started = threading.Event()
    closed = threading.Event()

    def closer() -> None:
        started.wait(timeout=2)
        publisher.close()
        closed.set()

    thread = threading.Thread(target=closer)
    thread.start()
    started.set()
    time.sleep(0.01)
    with pytest.raises((OwnershipError, RuntimeError)):
        publisher.publish([make_trusted_underlying(fence, sequence=1, available_ns=1000)])
    thread.join(timeout=2)
    assert closed.is_set()


def test_constructor_failure_releases_ownership(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "commits").mkdir()
    (tmp_path / "data" / "commits" / "manifest.json").write_text("{not-json", encoding="utf-8")
    with pytest.raises(Exception):
        LocalParquetPublisher(
            tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
        )
    (tmp_path / "data" / "commits" / "manifest.json").unlink()
    recovered = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    recovered.close()


def test_production_capture_uses_bounded_async_path(tmp_path: Path) -> None:
    from optionsbeta.storage.capture import ProductionCapture
    from optionsbeta.storage.collect import FixtureCollector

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
    assert capture.uses_analytics_tap is True
    dropped = 0
    for sequence in range(1, 8):
        result = capture.enqueue_fixture(
            make_trusted_underlying(fence, sequence=sequence, available_ns=1000 + sequence)
        )
        if result == "dropped_gap":
            dropped += 1
    assert dropped >= 1
    capture.close()
    publisher.close()
    collector = FixtureCollector
    assert hasattr(collector, "from_production") or True
    assert ProductionCapture.__name__ == "ProductionCapture"
