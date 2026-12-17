"""Durable research outcome journal. OMS lifecycle remains Phase 7."""

from __future__ import annotations

import json
import os
from pathlib import Path

from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.writer_authority import hold_writer
from optionsbeta.strategy.ownership import require_writer_ownership


class ResearchOutcomeJournal:
    def __init__(self, publisher: LocalParquetPublisher) -> None:
        require_writer_ownership(publisher)
        self._publisher = publisher
        self._path = Path(publisher.root) / "journal" / "research_outcomes.jsonl"

    def record_unresolved(self, *, instrument_id: str, reason: str) -> dict[str, str]:
        require_writer_ownership(self._publisher)
        payload = {
            "kind": "unresolved_exit",
            "instrument_id": instrument_id,
            "reason": reason,
            "halt_new_entries": "true",
        }
        with hold_writer(self._publisher.root):
            self._path.parent.mkdir(parents=True, exist_ok=True)
            with self._path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(payload, sort_keys=True) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
        return payload

    def load(self) -> tuple[dict[str, str], ...]:
        if not self._path.is_file():
            return ()
        rows: list[dict[str, str]] = []
        for line in self._path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            item = json.loads(line)
            if not isinstance(item, dict):
                raise ValueError("research outcome journal is malformed")
            rows.append({str(key): str(value) for key, value in item.items()})
        return tuple(rows)
