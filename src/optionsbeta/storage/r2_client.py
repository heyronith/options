"""G2-gated object store interface for synthetic R2 (3F-synth).

Default construction is denied until the owner completes Cloudflare setup and
explicitly authorizes G2 synthetic use. No network I/O and no boto3 dependency
in this prep module — live client lands only after that authorization.

Trusted-synthetic provenance remains required at the rights fence. Real market
data is never accepted here (G1 still pending).
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Mapping, MutableMapping, Protocol

from optionsbeta.storage.rights import RightsDenied


@dataclass(frozen=True, slots=True)
class ObjectHead:
    """Metadata for one immutable object key."""

    key: str
    size_bytes: int
    etag: str
    checksum_sha256: str


class ObjectStore(Protocol):
    """Minimal S3-compatible surface used by synthetic R2 publish/recovery."""

    def put_bytes(self, key: str, payload: bytes, *, content_type: str = "application/octet-stream") -> ObjectHead:
        """Store immutable bytes. Callers must never overwrite a committed key."""

    def head(self, key: str) -> ObjectHead | None:
        """Return metadata or None if missing."""

    def get_bytes(self, key: str) -> bytes | None:
        """Return object bytes or None if missing."""

    def delete(self, key: str) -> bool:
        """Delete one key. Returns True if deleted or already absent."""


def _sha256_hex(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


@dataclass
class FakeObjectStore:
    """In-memory store for offline orphan/duplicate tests (no network)."""

    _objects: MutableMapping[str, bytes] = field(default_factory=dict)
    puts: int = 0
    gets: int = 0
    heads: int = 0
    deletes: int = 0

    def put_bytes(
        self, key: str, payload: bytes, *, content_type: str = "application/octet-stream"
    ) -> ObjectHead:
        del content_type
        if key in self._objects:
            raise RightsDenied(f"immutable key already exists: {key}")
        self._objects[key] = payload
        self.puts += 1
        digest = _sha256_hex(payload)
        return ObjectHead(key=key, size_bytes=len(payload), etag=digest, checksum_sha256=digest)

    def head(self, key: str) -> ObjectHead | None:
        self.heads += 1
        payload = self._objects.get(key)
        if payload is None:
            return None
        digest = _sha256_hex(payload)
        return ObjectHead(key=key, size_bytes=len(payload), etag=digest, checksum_sha256=digest)

    def get_bytes(self, key: str) -> bytes | None:
        self.gets += 1
        return self._objects.get(key)

    def delete(self, key: str) -> bool:
        self.deletes += 1
        self._objects.pop(key, None)
        return True


def assert_g2_synthetic_authorized(*, owner_authorized: bool) -> None:
    """Fail closed until the owner posts an explicit G2 synthetic authorization."""
    if not owner_authorized:
        raise RightsDenied(
            "G2 synthetic R2 not authorized; complete Cloudflare setup "
            "(docs/G2_CLOUDFLARE_SETUP_STEPS.md) and reply with the G2 template"
        )


def require_synthetic_only_env(env: Mapping[str, str]) -> dict[str, str]:
    """Validate R2 env **names** are present without logging secret values."""
    required = (
        "R2_ACCOUNT_ID",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "R2_BUCKET",
        "R2_ENDPOINT",
    )
    missing = [name for name in required if not str(env.get(name, "")).strip()]
    if missing:
        raise RightsDenied(f"R2 env incomplete for synthetic client: missing {missing}")
    bucket = str(env["R2_BUCKET"]).strip()
    endpoint = str(env["R2_ENDPOINT"]).strip().rstrip("/")
    if not endpoint.startswith("https://"):
        raise RightsDenied("R2_ENDPOINT must be https://<account>.r2.cloudflarestorage.com")
    return {
        "account_id": str(env["R2_ACCOUNT_ID"]).strip(),
        "access_key_id": str(env["R2_ACCESS_KEY_ID"]).strip(),
        "secret_access_key": str(env["R2_SECRET_ACCESS_KEY"]).strip(),
        "bucket": bucket,
        "endpoint": endpoint,
    }


def build_live_r2_client(
    *,
    owner_authorized: bool,
    env: Mapping[str, str],
) -> ObjectStore:
    """Live R2 client — refused until G2 owner authorization and a follow-up unlock PR.

    Prep intentionally does not import an S3 SDK. After owner G2 reply, a reviewed
    PR may add an optional dependency and return a real client here.
    """
    assert_g2_synthetic_authorized(owner_authorized=owner_authorized)
    require_synthetic_only_env(env)
    raise RightsDenied(
        "live R2 client not unlocked in this prep revision; "
        "await owner G2 authorization reply then reviewed 3F-synth implementation"
    )
