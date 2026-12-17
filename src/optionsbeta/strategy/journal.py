"""Durable research outcome journal. OMS lifecycle remains Phase 7."""

from __future__ import annotations

import json
import os
from pathlib import Path

from optionsbeta.storage.budgets import StorageBudgets, ensure_path_within_cap
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.rights import Provenance, RightsDenied, Sink
from optionsbeta.storage.writer_authority import hold_writer
from optionsbeta.strategy.ownership import require_writer_ownership

_JOURNAL_BOUND = 4096
_ALLOWED_KINDS = frozenset(
    {"candidate", "reject", "fill", "no_fill", "unresolved_exit", "cost"}
)


class ResearchOutcomeJournal:
    def __init__(self, publisher: LocalParquetPublisher) -> None:
        require_writer_ownership(publisher)
        self._publisher = publisher
        self._path = Path(publisher.root) / "journal" / "research_outcomes.jsonl"
        self._budgets = publisher.budgets or StorageBudgets(free_space_reserve_bytes=1)

    def record_unresolved(
        self,
        *,
        instrument_id: str,
        reason: str,
        provenance: str = Provenance.TRUSTED_SYNTHETIC.value,
        **fields: str,
    ) -> dict[str, str]:
        return self.record(
            kind="unresolved_exit",
            instrument_id=instrument_id,
            reason=reason,
            provenance=provenance,
            halt_new_entries="true",
            **fields,
        )

    def record(
        self,
        *,
        kind: str,
        instrument_id: str,
        reason: str,
        provenance: str,
        **fields: str,
    ) -> dict[str, str]:
        require_writer_ownership(self._publisher)
        if kind not in _ALLOWED_KINDS:
            raise ValueError("unknown research outcome kind")
        parsed = Provenance(provenance)
        if parsed is Provenance.UNKNOWN:
            raise RightsDenied("unknown provenance denied for research journal")
        if parsed is Provenance.REAL:
            dataset = fields.get("dataset")
            feed = fields.get("feed")
            if not dataset or not feed:
                raise RightsDenied("REAL research journal requires dataset and feed binding")
            self._publisher._fence.allow_persist(
                parsed,
                Sink.DERIVED,
                session_date=fields.get("session_date"),
                dataset=dataset,
                feed=feed,
            )
        payload = {
            "kind": kind,
            "instrument_id": instrument_id,
            "reason": reason,
            "provenance": parsed.value,
            **{str(key): str(value) for key, value in fields.items()},
        }
        encoded = json.dumps(payload, sort_keys=True)
        encoded_bytes = len(encoded.encode("utf-8")) + 1
        with hold_writer(self._publisher.root):
            require_writer_ownership(self._publisher)
            self._path.parent.mkdir(parents=True, exist_ok=True)
            current = self._path.stat().st_size if self._path.is_file() else 0
            if current + encoded_bytes > self._budgets.staging_max_bytes:
                raise ValueError("research journal preflight exceeds staging cap")
            existing = self._path.read_text(encoding="utf-8").splitlines() if self._path.is_file() else []
            if len([line for line in existing if line.strip()]) >= _JOURNAL_BOUND:
                raise ValueError("research outcome journal bound exceeded")
            with self._path.open("a", encoding="utf-8") as handle:
                handle.write(encoded + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            ensure_path_within_cap(
                self._path.parent,
                self._budgets.staging_max_bytes,
                label="research journal",
            )
        return payload

    def load(self) -> tuple[dict[str, str], ...]:
        require_writer_ownership(self._publisher)
        with hold_writer(self._publisher.root):
            require_writer_ownership(self._publisher)
            if not self._path.is_file():
                return ()
            rows: list[dict[str, str]] = []
            for line in self._path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                item = json.loads(line)
                if not isinstance(item, dict):
                    raise ValueError("research outcome journal is malformed")
                provenance = Provenance(str(item.get("provenance", Provenance.UNKNOWN.value)))
                if provenance is Provenance.UNKNOWN:
                    raise RightsDenied("research journal provenance is missing")
                if provenance is Provenance.REAL:
                    dataset = str(item.get("dataset") or "")
                    feed = str(item.get("feed") or "")
                    if not dataset or not feed:
                        raise RightsDenied("REAL research journal requires dataset and feed binding")
                    self._publisher._fence.allow_persist(
                        provenance,
                        Sink.DERIVED,
                        session_date=str(item.get("session_date") or ""),
                        dataset=dataset,
                        feed=feed,
                    )
                rows.append({str(key): str(value) for key, value in item.items()})
                if len(rows) > _JOURNAL_BOUND:
                    raise ValueError("research outcome journal bound exceeded")
            return tuple(rows)
