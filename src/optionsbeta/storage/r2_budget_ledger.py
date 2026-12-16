"""Persistent G2 synthetic usage ledger (process-restart durable, not Cloudflare bill)."""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from optionsbeta.storage.rights import RightsDenied


@dataclass(frozen=True, slots=True)
class LedgerSnapshot:
    month: str
    class_a: int
    class_b: int
    bytes_put: int


class R2BudgetLedger:
    """Conservative monthly allocation tracked on local disk (fail closed on hard caps)."""

    def __init__(
        self,
        path: Path,
        *,
        max_class_a: int,
        max_class_b: int,
        max_bytes: int,
        soft_cost_usd: float,
        hard_cost_usd: float,
        estimate_cost,
    ) -> None:
        self._path = Path(path)
        self._max_class_a = max_class_a
        self._max_class_b = max_class_b
        self._max_bytes = max_bytes
        self._soft_cost_usd = soft_cost_usd
        self._hard_cost_usd = hard_cost_usd
        self._estimate_cost = estimate_cost
        self.soft_alert = False
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def _month(self) -> str:
        return date.today().isoformat()[:7]

    def load(self) -> LedgerSnapshot:
        month = self._month()
        if not self._path.exists():
            return LedgerSnapshot(month=month, class_a=0, class_b=0, bytes_put=0)
        raw = json.loads(self._path.read_text(encoding="utf-8"))
        if raw.get("month") != month:
            return LedgerSnapshot(month=month, class_a=0, class_b=0, bytes_put=0)
        return LedgerSnapshot(
            month=month,
            class_a=int(raw.get("class_a", 0)),
            class_b=int(raw.get("class_b", 0)),
            bytes_put=int(raw.get("bytes_put", 0)),
        )

    def _write(self, snap: LedgerSnapshot) -> None:
        payload = {
            "month": snap.month,
            "class_a": snap.class_a,
            "class_b": snap.class_b,
            "bytes_put": snap.bytes_put,
        }
        data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        fd, tmp = tempfile.mkstemp(prefix=".r2ledger.", suffix=".tmp", dir=str(self._path.parent))
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self._path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

    def charge(self, *, class_a: int = 0, class_b: int = 0, bytes_put: int = 0) -> LedgerSnapshot:
        snap = self.load()
        nxt = LedgerSnapshot(
            month=snap.month,
            class_a=snap.class_a + class_a,
            class_b=snap.class_b + class_b,
            bytes_put=snap.bytes_put + bytes_put,
        )
        if nxt.class_a > self._max_class_a:
            raise RightsDenied("persistent R2 Class A monthly budget exceeded")
        if nxt.class_b > self._max_class_b:
            raise RightsDenied("persistent R2 Class B monthly budget exceeded")
        if nxt.bytes_put > self._max_bytes:
            raise RightsDenied("persistent R2 storage monthly budget exceeded")
        cost = float(
            self._estimate_cost(
                storage_bytes=nxt.bytes_put, class_a=nxt.class_a, class_b=nxt.class_b
            )
        )
        if cost > self._hard_cost_usd:
            raise RightsDenied("persistent R2 hard cost review ceiling exceeded")
        if cost > self._soft_cost_usd:
            self.soft_alert = True
        self._write(nxt)
        return nxt
