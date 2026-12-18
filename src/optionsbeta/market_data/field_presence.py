"""Aggregate provider raw vs normalized vs consumed field presence (no values)."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from threading import Lock
from typing import Mapping

# Keys counted at each layer. Values themselves are never retained.
AUX_KEYS = (
    "imp_vol",
    "delta",
    "gamma",
    "theta",
    "vega",
    "rho",
    "price",
    "volume",
    "open_interest",
    "last_trade_time",
)
NORMALIZED_KEYS = (
    "implied_volatility",
    "delta",
    "gamma",
    "theta",
    "vega",
    "rho",
    "last",
    "volume",
    "open_interest",
    "last_trade_timestamp_ns",
)


@dataclass(slots=True)
class FieldPresenceAggregate:
    """Counts only. Never stores quotes, IV, or other market values."""

    provider_raw: Counter[str] = field(default_factory=Counter)
    normalized: Counter[str] = field(default_factory=Counter)
    admitted_aux: Counter[str] = field(default_factory=Counter)
    consumed: Counter[str] = field(default_factory=Counter)
    samples: int = 0
    _lock: Lock = field(default_factory=Lock, repr=False)

    def note_provider_raw(self, record: Mapping[str, object]) -> None:
        with self._lock:
            self.samples += 1
            for key in AUX_KEYS:
                if key in record and record[key] not in (None, ""):
                    self.provider_raw[key] += 1

    def note_normalized(self, quote) -> None:
        with self._lock:
            for key in NORMALIZED_KEYS:
                if getattr(quote, key, None) is not None:
                    self.normalized[key] += 1

    def note_admitted_aux(self, auxiliary) -> None:
        if auxiliary is None:
            return
        with self._lock:
            mapping = {
                "implied_volatility": auxiliary.implied_volatility,
                "delta": auxiliary.delta,
                "gamma": auxiliary.gamma,
                "theta": auxiliary.theta,
                "vega": auxiliary.vega,
                "rho": auxiliary.rho,
                "last": auxiliary.last,
                "volume": auxiliary.volume,
                "open_interest": auxiliary.open_interest,
                "last_trade_timestamp_ns": auxiliary.last_trade_timestamp_ns,
                "iv_status": getattr(auxiliary, "iv_status", None),
            }
            for key, value in mapping.items():
                if value is not None:
                    self.admitted_aux[key] += 1

    def note_consumed(self, *, implied_volatility: bool = False, premium: bool = False) -> None:
        with self._lock:
            if implied_volatility:
                self.consumed["implied_volatility"] += 1
            if premium:
                self.consumed["premium_mid"] += 1

    def dump(self) -> dict[str, object]:
        with self._lock:
            return {
                "samples": self.samples,
                "provider_raw": dict(self.provider_raw),
                "normalized": dict(self.normalized),
                "admitted_aux": dict(self.admitted_aux),
                "consumed": dict(self.consumed),
                "note": "counts only; provider IV availability remains unverified until measured",
            }
