"""Idempotent local commit manifests; readers never consume raw globs."""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from optionsbeta.storage.writer_authority import hold_writer


@dataclass(frozen=True, slots=True)
class ManifestEntry:
    object_key: str
    checksum_sha256: str
    schema_version: int
    dataset: str
    session_date: str
    row_count: int
    producer_run_id: str
    byte_size: int
    content_hash: str = ""


@dataclass(frozen=True, slots=True)
class CommitManifest:
    manifest_id: str
    schema_version: int
    entries: tuple[ManifestEntry, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "manifest_id": self.manifest_id,
            "schema_version": self.schema_version,
            "entries": [asdict(entry) for entry in self.entries],
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> CommitManifest:
        entries = tuple(ManifestEntry(**item) for item in payload["entries"])
        return cls(
            manifest_id=str(payload["manifest_id"]),
            schema_version=int(payload["schema_version"]),
            entries=entries,
        )


class ManifestStore:
    """Single-publisher local manifest catalog with atomic replace."""

    def __init__(self, root: Path) -> None:
        self._root = Path(root)
        self._path = self._root / "commits" / "manifest.json"

    @property
    def path(self) -> Path:
        return self._path

    def load(self) -> CommitManifest | None:
        if not self._path.exists():
            return None
        payload = json.loads(self._path.read_text(encoding="utf-8"))
        return CommitManifest.from_dict(payload)

    def find(self, object_key: str) -> ManifestEntry | None:
        manifest = self.load()
        if manifest is None:
            return None
        for entry in manifest.entries:
            if entry.object_key == object_key:
                return entry
        return None

    def replace(self, manifest: CommitManifest) -> None:
        """Atomically replace the committed manifest snapshot."""
        with hold_writer(self._root):
            self._path.parent.mkdir(parents=True, exist_ok=True)
            data = json.dumps(manifest.to_dict(), sort_keys=True, indent=2).encode("utf-8")
            fd, tmp_name = tempfile.mkstemp(
                prefix=".manifest.",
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

    def publish(self, manifest: CommitManifest) -> None:
        """Atomically publish a full manifest snapshot (idempotent by content hash/key)."""
        with hold_writer(self._root):
            existing = self.load()
            merged: dict[str, ManifestEntry] = {}
            if existing is not None:
                for entry in existing.entries:
                    merged[entry.object_key] = entry
            for entry in manifest.entries:
                prior = merged.get(entry.object_key)
                if prior is not None:
                    if (
                        prior.checksum_sha256 != entry.checksum_sha256
                        or prior.content_hash != entry.content_hash
                        or prior.row_count != entry.row_count
                    ):
                        raise ValueError(
                            f"duplicate object_key with conflicting identity: {entry.object_key}"
                        )
                    continue
                # Also reject same content_hash under a different key (should not happen).
                for other in merged.values():
                    if other.content_hash and entry.content_hash and other.content_hash == entry.content_hash:
                        if other.object_key != entry.object_key:
                            raise ValueError("content_hash already committed under another key")
                merged[entry.object_key] = entry
            final = CommitManifest(
                manifest_id=manifest.manifest_id,
                schema_version=manifest.schema_version,
                entries=tuple(sorted(merged.values(), key=lambda item: item.object_key)),
            )
            self._root.mkdir(parents=True, exist_ok=True)
            self._path.parent.mkdir(parents=True, exist_ok=True)
            data = json.dumps(final.to_dict(), sort_keys=True, indent=2).encode("utf-8")
            fd, tmp_name = tempfile.mkstemp(
                prefix=".manifest.",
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

    def committed_paths(self, dataset: str | None = None) -> list[Path]:
        """Legacy helper — prefer LocalParquetPublisher.verified_paths for readers."""
        manifest = self.load()
        if manifest is None:
            return []
        out: list[Path] = []
        for entry in manifest.entries:
            if dataset is not None and entry.dataset != dataset:
                continue
            out.append(self._root / entry.object_key)
        return out
