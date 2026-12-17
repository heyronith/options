from __future__ import annotations

from pathlib import Path

import pytest

from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, Sink, SyntheticCatalog
from optionsbeta.storage.seal_material import seal_material


def test_default_deny_real_and_unknown(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    with pytest.raises(RightsDenied):
        fence.allow_persist(Provenance.REAL, Sink.SQLITE)
    with pytest.raises(RightsDenied):
        fence.allow_persist(Provenance.UNKNOWN, Sink.PARQUET)
    with pytest.raises(RightsDenied):
        fence.allow_persist(
            Provenance.TRUSTED_SYNTHETIC,
            Sink.TEMP,
            trust_token="seal:sha256:" + "0" * 64,
            payload={"x": 1},
        )


def test_content_bound_seal_and_fresh_process_restart(tmp_path: Path) -> None:
    catalog_path = tmp_path / "catalog.json"
    fence = make_fence(catalog_path)
    record = TrustedSyntheticProducer(fence).underlying(sequence=1, available_ns=1000)
    payload = seal_material(record)
    fence.allow_persist(
        Provenance.TRUSTED_SYNTHETIC,
        Sink.PARQUET,
        trust_token=record.trust_token,
        payload=payload,
    )
    from optionsbeta.storage.budgets import StorageBudgets
    from optionsbeta.storage.factory import release_catalog
    from optionsbeta.storage.parquet_writer import LocalParquetPublisher

    publisher = LocalParquetPublisher(
        tmp_path / "data", fence=fence, budgets=StorageBudgets(free_space_reserve_bytes=1)
    )
    publisher.publish([record])
    publisher.close()
    release_catalog(catalog_path)

    # Fresh process: new fence loads durable catalog.
    fence2 = make_fence(catalog_path)
    fence2.allow_persist(
        Provenance.TRUSTED_SYNTHETIC,
        Sink.PARQUET,
        trust_token=record.trust_token,
        payload=payload,
    )

    # Forged/reusable arbitrary token rejected.
    with pytest.raises(RightsDenied):
        fence2.allow_persist(
            Provenance.TRUSTED_SYNTHETIC,
            Sink.PARQUET,
            trust_token="seal:sha256:" + "a" * 64,
            payload=payload,
        )


def test_fake_g1_marker_cannot_unlock_real(tmp_path: Path) -> None:
    evidence = tmp_path / "g1.txt"
    evidence.write_text(
        "G1_RIGHTS_EVIDENCE_RECORDED\nscope: local-research-only\n",
        encoding="utf-8",
    )
    fence = RightsFence(
        catalog=SyntheticCatalog(tmp_path / "catalog.json"),
        allow_real_market_persistence=True,
        rights_evidence_path=evidence,
    )
    with pytest.raises(RightsDenied):
        fence.allow_persist(Provenance.REAL, Sink.PARQUET, session_date="2026-12-15")


def test_label_alone_insufficient(tmp_path: Path) -> None:
    fence = make_fence(tmp_path / "catalog.json")
    with pytest.raises(RightsDenied):
        fence.allow_persist(
            Provenance.TRUSTED_SYNTHETIC,
            Sink.SQLITE,
            trust_token="trusted-synthetic:forged",
        )
