from __future__ import annotations

from pathlib import Path

import pytest

from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, Sink


def test_default_deny_real_and_unknown(tmp_path: Path) -> None:
    fence = RightsFence()
    with pytest.raises(RightsDenied):
        fence.allow_persist(Provenance.REAL, Sink.SQLITE)
    with pytest.raises(RightsDenied):
        fence.allow_persist(Provenance.UNKNOWN, Sink.PARQUET)
    with pytest.raises(RightsDenied):
        fence.allow_persist(Provenance.TRUSTED_SYNTHETIC, Sink.TEMP)


def test_trusted_synthetic_requires_fence_token() -> None:
    fence = RightsFence()
    token = fence.mark_trusted_synthetic("trusted-synthetic:fixture-a")
    fence.allow_persist(Provenance.TRUSTED_SYNTHETIC, Sink.SQLITE, trust_token=token)
    with pytest.raises(RightsDenied):
        fence.allow_persist(
            Provenance.TRUSTED_SYNTHETIC,
            Sink.SQLITE,
            trust_token="trusted-synthetic:forged",
        )


def test_real_requires_g1_evidence_file(tmp_path: Path) -> None:
    evidence = tmp_path / "g1.txt"
    evidence.write_text("incomplete", encoding="utf-8")
    fence = RightsFence(allow_real_market_persistence=True, rights_evidence_path=evidence)
    with pytest.raises(RightsDenied):
        fence.allow_persist(Provenance.REAL, Sink.PARQUET)

    evidence.write_text(
        "G1_RIGHTS_EVIDENCE_RECORDED\nscope: local-research-only\n",
        encoding="utf-8",
    )
    fence.allow_persist(Provenance.REAL, Sink.PARQUET)


def test_label_alone_is_insufficient() -> None:
    fence = RightsFence()
    with pytest.raises(ValueError):
        fence.mark_trusted_synthetic("synthetic")
