"""Durable Phase 7 journal. Persist before simulated side effects."""

from __future__ import annotations

import json
from typing import Any

from optionsbeta.storage.operational_seal import (
    operational_journal_material,
    register_operational_seal,
)
from optionsbeta.storage.rights import Provenance
from optionsbeta.storage.sqlite_store import SqliteOperationalStore


_JOURNAL_PROVENANCE = frozenset({Provenance.TRUSTED_SYNTHETIC, Provenance.OPERATIONAL})


class PaperJournal:
    def __init__(
        self,
        store: SqliteOperationalStore,
        *,
        provenance: Provenance = Provenance.TRUSTED_SYNTHETIC,
    ) -> None:
        if provenance not in _JOURNAL_PROVENANCE:
            raise ValueError("paper journal provenance must be trusted_synthetic or operational")
        self._store = store
        self.provenance = provenance
        self.append_count = 0
        self.fault_after_append = False

    def append(self, *, event_key: str, kind: str, payload: dict[str, Any]) -> None:
        payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        token = register_operational_seal(
            self._store._fence,
            operational_journal_material(
                kind=kind,
                payload_json=payload_json,
                provenance=self.provenance,
            ),
        )
        self._store.durable_append(
            event_key=event_key,
            kind=kind,
            payload_json=payload_json,
            provenance=self.provenance,
            trust_token=token,
        )
        self.append_count += 1
        if self.fault_after_append:
            raise RuntimeError("journal fault after durable commit")

    def events(self) -> tuple[dict[str, Any], ...]:
        return tuple(item for item in self._store.list_events() if str(item["kind"]).startswith("phase7_"))
