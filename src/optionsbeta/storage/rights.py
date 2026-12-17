"""Default-deny rights fence for every storage sink (Phase 3A–3D).

Real/unknown provenance is always rejected until a future 3E unlock. Trusted
synthetic acceptance requires content-bound seals registered in a durable
catalog that survives process restart — not freely minted reusable tokens.
Market sinks recompute the seal from the actual payload and reject reuse with
altered content.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from enum import StrEnum
from pathlib import Path
from datetime import datetime
from typing import Mapping

from optionsbeta.storage.root_lock import OwnershipError


class Provenance(StrEnum):
    TRUSTED_SYNTHETIC = "trusted_synthetic"
    OPERATIONAL = "operational"
    REAL = "real"
    UNKNOWN = "unknown"


class Sink(StrEnum):
    SQLITE = "sqlite"
    PARQUET = "parquet"
    MANIFEST = "manifest"
    LOG = "log"
    TEMP = "temp"
    DUCKDB_SPILL = "duckdb_spill"
    STAGING = "staging"
    DERIVED = "derived"
    READ = "read"


# Sinks that carry market-shaped observation payloads must bind seal ↔ payload.
_PAYLOAD_BOUND_SINKS = frozenset(
    {
        Sink.PARQUET,
        Sink.MANIFEST,
        Sink.READ,
        Sink.DERIVED,
        Sink.DUCKDB_SPILL,
        Sink.STAGING,
        Sink.TEMP,
        Sink.LOG,
    }
)


class RightsDenied(PermissionError):
    """Persistence or read refused by the default-deny rights fence."""


def content_seal(payload: Mapping[str, object]) -> str:
    """Immutable content-bound seal over canonical JSON (sorted keys).

    Always materializes via ``dict(...)`` so MappingProxyType and other mappings
    seal identically to plain dicts (json.dumps does not treat proxies as objects).
    """
    material = json.dumps(dict(payload), sort_keys=True, separators=(",", ":"), default=str)
    digest = hashlib.sha256(material.encode("utf-8")).hexdigest()
    return f"seal:sha256:{digest}"


class SyntheticCatalog:
    """Durable allowlist of content seals for trusted-synthetic records."""

    def __init__(self, path: Path, *, max_seals: int = 100_000) -> None:
        self._path = Path(path)
        self._max_seals = max_seals
        self._seals: set[str] = set()
        self._seal_view: frozenset[str] = frozenset()
        self._dirty = False
        self._persist_lock = threading.RLock()
        self._owner_root: Path | None = None
        self._load()

    def bind_owner(self, root: Path) -> None:
        self._owner_root = Path(root).resolve()

    def unbind_owner(self) -> None:
        self._owner_root = None

    def reload(self) -> None:
        with self._persist_lock:
            self._seals = set()
            self._seal_view = frozenset()
            self._dirty = False
            self._load()

    def _require_owner(self) -> None:
        if self._owner_root is None:
            raise OwnershipError("catalog writes require the storage-root owner")
        from optionsbeta.storage.root_lock import owner_holds

        if not owner_holds(self._owner_root):
            raise OwnershipError("catalog writes require a live exclusive root lock")

    @property
    def path(self) -> Path:
        return self._path

    @property
    def seal_count(self) -> int:
        return len(self._seals)

    def _load(self) -> None:
        if not self._path.exists():
            return
        raw = json.loads(self._path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict) or raw.get("schema_version") != 1:
            raise RightsDenied("synthetic catalog schema invalid")
        seals = raw.get("seals")
        if not isinstance(seals, list) or not all(isinstance(item, str) for item in seals):
            raise RightsDenied("synthetic catalog seals invalid")
        for seal in seals:
            if not seal.startswith("seal:sha256:") or len(seal) != 12 + 64:
                raise RightsDenied("synthetic catalog contains invalid seal")
        if len(seals) > self._max_seals:
            raise RightsDenied("synthetic catalog exceeds seal bound")
        self._seals = set(seals)
        self._seal_view = frozenset(self._seals)

    def contains(self, seal: str) -> bool:
        # Owner-loop reads use the immutable snapshot and never wait on catalog fsync.
        return seal in self._seal_view

    def register(self, seal: str, *, persist: bool = True) -> None:
        """Register a seal. Persist only when requested (worker / producer path)."""
        if not seal.startswith("seal:sha256:") or len(seal) != 12 + 64:
            raise ValueError("invalid content seal")
        with self._persist_lock:
            if persist:
                self._require_owner()
            if seal in self._seals:
                return
            if len(self._seals) >= self._max_seals:
                raise RightsDenied("synthetic catalog seal bound exceeded")
            self._seals.add(seal)
            self._seal_view = frozenset(self._seals)
            self._dirty = True
            if persist:
                self._persist_locked()

    def flush(self) -> None:
        with self._persist_lock:
            self._require_owner()
            if not self._dirty and self._path.exists():
                return
            self._persist_locked()

    def projected_persist_bytes(self) -> int:
        payload = {
            "schema_version": 1,
            "seals": sorted(self._seal_view),
        }
        return len(json.dumps(payload, sort_keys=True, indent=2).encode("utf-8")) + 4096

    def _persist_locked(self) -> None:
        self._persist()
        self._dirty = False

    def _persist(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "schema_version": 1,
            "seals": sorted(self._seals),
        }
        data = json.dumps(payload, sort_keys=True, indent=2).encode("utf-8")
        fd, tmp_name = tempfile.mkstemp(
            prefix=".catalog.",
            suffix=".tmp",
            dir=str(self._path.parent),
        )
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, self._path)
            dir_fd = os.open(str(self._path.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        finally:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)


_REAL_SINKS = frozenset(
    {
        Sink.PARQUET,
        Sink.MANIFEST,
        Sink.READ,
        Sink.DERIVED,
        Sink.DUCKDB_SPILL,
        Sink.STAGING,
    }
)

_DATASET_PRODUCT = {
    "option_quotes": "OPRA Real-Time Non-Display",
    "underlying_quotes": "Nasdaq Basic Non-Display",
    "candles": "Nasdaq Basic Non-Display",
    "decision_frames": "OPRA Real-Time Non-Display",
}


def feed_for_record(item: object) -> str:
    dataset = str(getattr(item, "dataset", ""))
    if dataset == "candles":
        return "underlying M1 candles"
    if getattr(item, "request_ns", None) is not None:
        return "OpenAPI REST"
    return "OpenAPI stream"


def frame_referenced_entitlements(record: object) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Bind decision frames to every referenced product and feed."""
    import json

    products = {"OPRA Real-Time Non-Display"}
    feeds = {feed_for_record(record)}
    admitted_raw = str(getattr(record, "admitted_json", "[]"))
    expected_raw = str(getattr(record, "expected_json", "[]"))
    candles_raw = str(getattr(record, "candle_refs_json", "[]"))
    try:
        admitted = json.loads(admitted_raw)
        expected = json.loads(expected_raw)
        candles = json.loads(candles_raw)
    except json.JSONDecodeError as exc:
        raise RightsDenied("decision frame membership is malformed") from exc
    referenced_underlyings = False
    if isinstance(admitted, list):
        for item in admitted:
            if isinstance(item, dict) and item.get("underlying_symbol"):
                referenced_underlyings = True
            if isinstance(item, str) and not str(item).endswith("OPT") and item not in {"__frame__"}:
                # Instrument ids alone are insufficient to drop equity binding when
                # candle or underlying refs are also present.
                pass
    if isinstance(expected, list):
        for item in expected:
            if isinstance(item, dict) and (item.get("underlying_symbol") or item.get("dataset") == "underlying_quotes"):
                referenced_underlyings = True
            if isinstance(item, str) and item.isalpha():
                referenced_underlyings = True
    if isinstance(candles, list) and candles:
        referenced_underlyings = True
        feeds.add("underlying M1 candles")
        products.add("Nasdaq Basic Non-Display")
    if referenced_underlyings:
        products.add("Nasdaq Basic Non-Display")
        feeds.add("OpenAPI REST")
        feeds.add("OpenAPI stream")
    return tuple(sorted(products)), tuple(sorted(feeds))


class RightsFence:
    """Reject real/unknown unless complete G1 evidence and in-process unlock hold.

    Committed YAML keeps ``allow_real_market_persistence`` false. Tests may
    construct an in-process fence with complete fixture evidence. Incomplete
    evidence never unlocks REAL. Trusted-synthetic paths remain independent of G1.

    Trusted-synthetic acceptance is origin-bound at ``PendingCapture`` construction
    (``CaptureOrigin`` tokens + ``source_authority``) and content-seal verified here.
    No in-process denylist of prior REAL payloads — that is not durable provenance.
    """

    def __init__(
        self,
        *,
        catalog: SyntheticCatalog,
        allow_real_market_persistence: bool = False,
        rights_evidence_path: str | Path | None = None,
        now_utc: datetime | None = None,
        expected_scope: str | None = None,
    ) -> None:
        self._catalog = catalog
        self._allow_real = allow_real_market_persistence
        self._evidence_path = rights_evidence_path
        self._now_utc = now_utc
        self._expected_scope = expected_scope

    @property
    def catalog(self) -> SyntheticCatalog:
        return self._catalog

    def _require_real(
        self,
        sink: Sink,
        *,
        session_date: str | None,
        dataset: str | None = None,
        product: str | None = None,
        feed: str | None = None,
    ) -> None:
        from optionsbeta.storage.evidence import parse_rights_evidence
        from optionsbeta.storage.retention import enforce_retention

        if not self._allow_real:
            raise RightsDenied(
                f"real provenance denied for sink={sink.value}; persistence remains locked"
            )
        if self._expected_scope is None or not str(self._expected_scope).strip():
            raise RightsDenied("G1 expected scope is mandatory")
        if sink not in _REAL_SINKS:
            raise RightsDenied(f"real provenance denied for sink={sink.value}")
        evidence = parse_rights_evidence(
            self._evidence_path,
            now_utc=self._now_utc,
            expected_scope=self._expected_scope,
        )
        if "local_parquet" not in evidence.sinks:
            raise RightsDenied("G1 sinks do not authorize local_parquet")
        if dataset is None or not str(dataset).strip():
            raise RightsDenied("real access requires dataset entitlement binding")
        required_product = product or _DATASET_PRODUCT.get(dataset)
        if required_product is None or required_product not in evidence.products:
            raise RightsDenied("G1 products do not authorize this dataset")
        required_feed = feed or "OpenAPI REST"
        if required_feed not in evidence.feeds:
            raise RightsDenied("G1 feeds do not authorize this observation")
        if sink in {Sink.DERIVED, Sink.DUCKDB_SPILL} and not evidence.derived_use_allowed:
            raise RightsDenied("G1 derived_use does not authorize derived real access")
        window = enforce_retention(evidence, session_date=session_date, now_utc=self._now_utc)
        if dataset in {"candles"} and window.kinds == "quotes":
            raise RightsDenied("G1 retention kinds do not authorize bar persistence")
        if dataset in {"option_quotes", "underlying_quotes", "decision_frames"} and window.kinds == "bars":
            raise RightsDenied("G1 retention kinds do not authorize quote persistence")

    def allow_persist(
        self,
        provenance: Provenance,
        sink: Sink,
        *,
        trust_token: str | None = None,
        payload: Mapping[str, object] | None = None,
        session_date: str | None = None,
        dataset: str | None = None,
        product: str | None = None,
        feed: str | None = None,
    ) -> None:
        if provenance is Provenance.TRUSTED_SYNTHETIC:
            if trust_token is None or not self._catalog.contains(trust_token):
                raise RightsDenied(
                    f"trusted_synthetic seal missing from durable catalog for sink={sink.value}"
                )
            if sink in _PAYLOAD_BOUND_SINKS:
                if payload is None:
                    raise RightsDenied(
                        f"payload required to verify seal for sink={sink.value}"
                    )
                if content_seal(payload) != trust_token:
                    raise RightsDenied(
                        f"seal does not match payload for sink={sink.value}"
                    )
            return
        if provenance is Provenance.OPERATIONAL:
            # Minimum paper OMS/recovery records. Not a market-data persistence unlock.
            if sink not in {Sink.SQLITE, Sink.READ}:
                raise RightsDenied(
                    f"operational provenance denied for sink={sink.value}; market sinks stay locked"
                )
            if trust_token is None or not self._catalog.contains(trust_token):
                raise RightsDenied(
                    f"operational seal missing from durable catalog for sink={sink.value}"
                )
            if sink in _PAYLOAD_BOUND_SINKS:
                if payload is None:
                    raise RightsDenied(
                        f"payload required to verify seal for sink={sink.value}"
                    )
                if content_seal(payload) != trust_token:
                    raise RightsDenied(
                        f"seal does not match payload for sink={sink.value}"
                    )
            return
        if provenance is Provenance.REAL:
            self._require_real(
                sink,
                session_date=session_date,
                dataset=dataset,
                product=product,
                feed=feed,
            )
            return
        raise RightsDenied(f"unknown provenance denied for sink={sink.value}")

    def allow_read(
        self,
        provenance: Provenance,
        *,
        trust_token: str | None = None,
        payload: Mapping[str, object] | None = None,
        session_date: str | None = None,
        dataset: str | None = None,
        product: str | None = None,
        feed: str | None = None,
    ) -> None:
        self.allow_persist(
            provenance,
            Sink.READ,
            trust_token=trust_token,
            payload=payload,
            session_date=session_date,
            dataset=dataset,
            product=product,
            feed=feed,
        )

    def require_frame_bindings(self, record: object) -> None:
        provenance = getattr(record, "provenance", None)
        if provenance is not Provenance.REAL:
            return
        if str(getattr(record, "dataset", "")) != "decision_frames":
            return
        from optionsbeta.storage.evidence import parse_rights_evidence

        evidence = parse_rights_evidence(
            self._evidence_path,
            now_utc=self._now_utc,
            expected_scope=self._expected_scope,
        )
        products, feeds = frame_referenced_entitlements(record)
        if any(item not in evidence.products for item in products):
            raise RightsDenied("G1 products do not authorize referenced decision-frame products")
        if "underlying M1 candles" in feeds and "underlying M1 candles" not in evidence.feeds:
            raise RightsDenied("G1 feeds do not authorize referenced candle observations")
        if any(item in feeds for item in ("OpenAPI REST", "OpenAPI stream")):
            if not any(item in evidence.feeds for item in ("OpenAPI REST", "OpenAPI stream")):
                raise RightsDenied("G1 feeds do not authorize referenced equity observations")
