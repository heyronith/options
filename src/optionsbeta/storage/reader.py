"""Manifest-backed committed-path reader. Never constructs a writer."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pyarrow.parquet as pq

from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.manifest import ManifestStore
from optionsbeta.storage.parquet_writer import _safe_join
from optionsbeta.storage.rights import Provenance, RightsFence, feed_for_record
from optionsbeta.storage.schemas_arrow import expected_schema_for, schemas_types_equal
from optionsbeta.storage.seal_material import seal_material


class LocalCommittedReader:
    """Open verified committed paths for replay and analytics."""

    def __init__(
        self,
        root: Path,
        *,
        fence: RightsFence,
        budgets: StorageBudgets | None = None,
    ) -> None:
        self._root = Path(root)
        self._fence = fence
        self._budgets = budgets or StorageBudgets()
        self._manifests = ManifestStore(self._root)

    @property
    def root(self) -> Path:
        return self._root

    @property
    def fence(self) -> RightsFence:
        return self._fence

    def verified_paths(self, dataset: str | None = None) -> list[Path]:
        """Return committed paths after checksum/schema/rights validation."""
        if not self._root.exists():
            return []
        manifest = self._manifests.load()
        if manifest is None:
            return []
        out: list[Path] = []
        for entry in manifest.entries:
            if dataset is not None and entry.dataset != dataset:
                continue
            path = _safe_join(self._root, entry.object_key)
            if not path.is_file():
                raise ValueError(f"committed object missing: {entry.object_key}")
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            if digest != entry.checksum_sha256:
                raise ValueError(f"checksum mismatch for {entry.object_key}")
            opened = pq.ParquetFile(path)
            expected = expected_schema_for(entry.dataset, int(entry.schema_version))
            if expected is not None and not schemas_types_equal(opened.schema_arrow, expected):
                raise ValueError(f"footer schema type mismatch for {entry.object_key}")
            self._authorize_file(entry.dataset, path)
            out.append(path)
        return out

    def _authorize_file(self, dataset: str, path: Path) -> None:
        from optionsbeta.storage.replay_loader import (
            _row_to_candle,
            _row_to_decision_frame,
            _row_to_option,
            _row_to_underlying,
        )

        builders = {
            "underlying_quotes": _row_to_underlying,
            "option_quotes": _row_to_option,
            "candles": _row_to_candle,
            "decision_frames": _row_to_decision_frame,
        }
        builder = builders.get(dataset)
        if builder is None:
            return
        for row in pq.ParquetFile(path).read().to_pylist():
            record = builder(row)
            provenance = Provenance(str(row["provenance"]))
            self._fence.allow_read(
                provenance,
                trust_token=record.trust_token,
                payload=seal_material(record),
                session_date=record.session_date,
                dataset=dataset,
                feed=feed_for_record(record),
            )
            self._fence.require_frame_bindings(record)
