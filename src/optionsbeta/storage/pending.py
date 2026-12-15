"""Owner-loop immutable captures — sealed only on the analytics worker."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True, slots=True)
class PendingCapture:
    """Bounded hot-path capture. No catalog IO, no Parquet, no sealing."""

    dataset: str
    sequence: int
    symbol: str
    session_date: str
    run_id: str
    schema_version: int
    producer_version: str
    material: Mapping[str, Any]

    def estimate_bytes(self) -> int:
        return len(
            json.dumps(dict(self.material), sort_keys=True, separators=(",", ":"), default=str).encode(
                "utf-8"
            )
        )
