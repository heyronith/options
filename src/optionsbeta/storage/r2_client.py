"""G2-gated object store for synthetic R2 (3F-synth).

Live construction requires explicit owner G2 authorization, exact endpoint host
``{account_id}.r2.cloudflarestorage.com``, and the authorized private bucket.
Credentials are never logged. Real market-data uploads remain denied (G1 pending).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Mapping, MutableMapping, Protocol
from urllib.parse import urlparse

from optionsbeta.storage.rights import RightsDenied

_ACCOUNT_ID_RE = re.compile(r"^[a-f0-9]{32}$")
_AUTHORIZED_BUCKET = "optionsbeta-synth-dev"
_DEFAULT_MAX_WORKERS = 2
_DEFAULT_MAX_ATTEMPTS = 3


@dataclass(frozen=True, slots=True)
class ObjectHead:
    """Metadata for one immutable object key."""

    key: str
    size_bytes: int
    etag: str
    checksum_sha256: str


@dataclass(frozen=True, slots=True)
class R2Budgets:
    """Owner-approved G2 synthetic ceilings (planning caps, not a fill target)."""

    max_storage_bytes: int = 2 * 1024 * 1024 * 1024
    max_class_a_ops: int = 50_000
    max_class_b_ops: int = 500_000
    soft_cost_usd: float = 2.0
    hard_cost_usd: float = 5.0
    max_workers: int = _DEFAULT_MAX_WORKERS
    max_attempts: int = _DEFAULT_MAX_ATTEMPTS
    max_object_bytes: int = 8 * 1024 * 1024


@dataclass
class R2UsageStats:
    """Measured Class A/B ops and bytes for this process (not Cloudflare billing)."""

    class_a: int = 0
    class_b: int = 0
    bytes_put: int = 0
    puts: int = 0
    gets: int = 0
    heads: int = 0
    deletes: int = 0
    retries: int = 0
    latency_ns_total: int = 0


class ObjectStore(Protocol):
    """Minimal S3-compatible surface used by synthetic R2 publish/recovery."""

    def put_bytes(
        self,
        key: str,
        payload: bytes,
        *,
        content_type: str = "application/octet-stream",
        immutable: bool = True,
    ) -> ObjectHead: ...

    def head(self, key: str) -> ObjectHead | None: ...

    def get_bytes(self, key: str) -> bytes | None: ...

    def delete(self, key: str) -> bool: ...


def _sha256_hex(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def assert_g2_synthetic_authorized(*, owner_authorized: bool) -> None:
    if not owner_authorized:
        raise RightsDenied(
            "G2 synthetic R2 not authorized; complete Cloudflare setup "
            "(docs/G2_CLOUDFLARE_SETUP_STEPS.md) and reply with the G2 template"
        )


def require_synthetic_only_env(
    env: Mapping[str, str],
    *,
    authorized_bucket: str = _AUTHORIZED_BUCKET,
) -> dict[str, str]:
    """Validate R2 env without logging secret values."""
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
    account_id = str(env["R2_ACCOUNT_ID"]).strip().lower()
    if not _ACCOUNT_ID_RE.fullmatch(account_id):
        raise RightsDenied("R2_ACCOUNT_ID must be a 32-char lowercase hex Cloudflare account id")
    bucket = str(env["R2_BUCKET"]).strip()
    if bucket != authorized_bucket:
        raise RightsDenied(
            f"R2_BUCKET must equal authorized synthetic bucket {authorized_bucket!r}"
        )
    endpoint = str(env["R2_ENDPOINT"]).strip().rstrip("/")
    expected_host = f"{account_id}.r2.cloudflarestorage.com"
    parsed = urlparse(endpoint)
    if (
        parsed.scheme != "https"
        or parsed.netloc.lower() != expected_host
        or parsed.path not in ("", "/")
    ):
        raise RightsDenied(
            "R2_ENDPOINT must be exactly https://{account_id}.r2.cloudflarestorage.com"
        )
    access_key = str(env["R2_ACCESS_KEY_ID"]).strip()
    secret = str(env["R2_SECRET_ACCESS_KEY"]).strip()
    if not access_key or not secret:
        raise RightsDenied("R2 access key / secret must be non-empty")
    # Cloudflare R2 S3 tokens expose a 32-char Access Key ID and a longer Secret.
    # A 64-char value in R2_ACCESS_KEY_ID usually means the Secret or an API token
    # was pasted into the wrong field.
    if len(access_key) != 32:
        raise RightsDenied(
            "R2_ACCESS_KEY_ID must be the 32-character R2 S3 Access Key ID "
            "(not the Secret Access Key and not a Cloudflare API token)"
        )
    if len(secret) < 32:
        raise RightsDenied("R2_SECRET_ACCESS_KEY appears truncated")
    return {
        "account_id": account_id,
        "access_key_id": access_key,
        "secret_access_key": secret,
        "bucket": bucket,
        "endpoint": f"https://{expected_host}",
    }


@dataclass
class FakeObjectStore:
    """In-memory store for offline orphan/duplicate tests (no network)."""

    _objects: MutableMapping[str, bytes] = field(default_factory=dict)
    puts: int = 0
    gets: int = 0
    heads: int = 0
    deletes: int = 0
    stats: R2UsageStats = field(default_factory=R2UsageStats)

    def put_bytes(
        self,
        key: str,
        payload: bytes,
        *,
        content_type: str = "application/octet-stream",
        immutable: bool = True,
    ) -> ObjectHead:
        del content_type
        if immutable and key in self._objects:
            raise RightsDenied(f"immutable key already exists: {key}")
        prior = self._objects.get(key)
        self._objects[key] = payload
        self.puts += 1
        self.stats.puts += 1
        self.stats.class_a += 1
        if prior is None:
            self.stats.bytes_put += len(payload)
        else:
            self.stats.bytes_put += max(0, len(payload) - len(prior))
        digest = _sha256_hex(payload)
        return ObjectHead(key=key, size_bytes=len(payload), etag=digest, checksum_sha256=digest)

    def head(self, key: str) -> ObjectHead | None:
        self.heads += 1
        self.stats.heads += 1
        self.stats.class_b += 1
        payload = self._objects.get(key)
        if payload is None:
            return None
        digest = _sha256_hex(payload)
        return ObjectHead(key=key, size_bytes=len(payload), etag=digest, checksum_sha256=digest)

    def get_bytes(self, key: str) -> bytes | None:
        self.gets += 1
        self.stats.gets += 1
        self.stats.class_b += 1
        return self._objects.get(key)

    def delete(self, key: str) -> bool:
        self.deletes += 1
        self.stats.deletes += 1
        self._objects.pop(key, None)
        return True


class LiveR2Client:
    """S3-compatible R2 client with immutable conditional puts and usage budgets."""

    def __init__(
        self,
        *,
        endpoint: str,
        bucket: str,
        access_key_id: str,
        secret_access_key: str,
        budgets: R2Budgets | None = None,
    ) -> None:
        import boto3
        from botocore.config import Config as BotoConfig
        from botocore.exceptions import ClientError

        self._ClientError = ClientError
        self._bucket = bucket
        self._budgets = budgets or R2Budgets()
        self.stats = R2UsageStats()
        self._client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            region_name="auto",
            config=BotoConfig(
                signature_version="s3v4",
                retries={"max_attempts": 1, "mode": "standard"},
                connect_timeout=10,
                read_timeout=60,
            ),
        )
        self._pool = ThreadPoolExecutor(max_workers=self._budgets.max_workers)

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)

    def _charge_a(self, n: int = 1) -> None:
        if self.stats.class_a + n > self._budgets.max_class_a_ops:
            raise RightsDenied("R2 Class A operation budget exceeded")
        self.stats.class_a += n

    def _charge_b(self, n: int = 1) -> None:
        if self.stats.class_b + n > self._budgets.max_class_b_ops:
            raise RightsDenied("R2 Class B operation budget exceeded")
        self.stats.class_b += n

    def _charge_bytes(self, size: int) -> None:
        if size > self._budgets.max_object_bytes:
            raise RightsDenied("R2 object exceeds max_object_bytes")
        if self.stats.bytes_put + size > self._budgets.max_storage_bytes:
            raise RightsDenied("R2 storage byte budget exceeded")

    def put_bytes(
        self,
        key: str,
        payload: bytes,
        *,
        content_type: str = "application/octet-stream",
        immutable: bool = True,
    ) -> ObjectHead:
        self._charge_bytes(len(payload))
        digest = _sha256_hex(payload)
        if immutable:
            existing = self.head(key)
            if existing is not None:
                if existing.checksum_sha256 and existing.checksum_sha256 != digest:
                    raise RightsDenied(f"immutable key already exists: {key}")
                if existing.size_bytes == len(payload) and (
                    not existing.checksum_sha256 or existing.checksum_sha256 == digest
                ):
                    return existing
                raise RightsDenied(f"immutable key already exists: {key}")

        attempts = 0
        last_exc: Exception | None = None
        while attempts < self._budgets.max_attempts:
            attempts += 1
            started = time.perf_counter_ns()
            try:
                kwargs: dict = {
                    "Bucket": self._bucket,
                    "Key": key,
                    "Body": payload,
                    "ContentType": content_type,
                    "Metadata": {"sha256": digest},
                }
                if immutable:
                    kwargs["IfNoneMatch"] = "*"
                self._charge_a()
                try:
                    self._client.put_object(**kwargs)
                except TypeError:
                    # Older botocore without IfNoneMatch kw — head-gated above.
                    kwargs.pop("IfNoneMatch", None)
                    self._client.put_object(**kwargs)
                except self._ClientError as exc:
                    code = str(exc.response.get("Error", {}).get("Code", ""))
                    # R2 may reject unknown conditional; retry without IfNoneMatch.
                    if immutable and code in {"InvalidArgument", "NotImplemented", "InvalidRequest"}:
                        kwargs.pop("IfNoneMatch", None)
                        self._client.put_object(**kwargs)
                    else:
                        raise
                self.stats.puts += 1
                self.stats.bytes_put += len(payload)
                self.stats.latency_ns_total += time.perf_counter_ns() - started
                verified = self.head(key)
                if verified is None:
                    raise RightsDenied("post-put integrity verification failed")
                if verified.size_bytes != len(payload):
                    raise RightsDenied("post-put size mismatch")
                # Prefer metadata checksum; if absent, GET once to verify.
                if verified.checksum_sha256 and verified.checksum_sha256 != digest:
                    raise RightsDenied("post-put checksum mismatch")
                if not verified.checksum_sha256:
                    body = self.get_bytes(key)
                    if body is None or _sha256_hex(body) != digest:
                        raise RightsDenied("post-put body checksum mismatch")
                return ObjectHead(
                    key=key,
                    size_bytes=len(payload),
                    etag=verified.etag,
                    checksum_sha256=digest,
                )
            except self._ClientError as exc:
                last_exc = exc
                code = str(exc.response.get("Error", {}).get("Code", ""))
                status = int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0))
                if code in {"PreconditionFailed"} or status == 412:
                    raise RightsDenied(f"immutable key already exists: {key}") from None
                if code in {"AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch"}:
                    raise RightsDenied("R2 authentication/authorization failed") from None
                self.stats.retries += 1
            except RightsDenied:
                raise
            except Exception as exc:  # noqa: BLE001 — bounded retry for transport faults
                last_exc = exc
                self.stats.retries += 1
        raise RightsDenied(f"R2 put failed after retries: {type(last_exc).__name__}")

    def head(self, key: str) -> ObjectHead | None:
        started = time.perf_counter_ns()
        try:
            self._charge_b()
            resp = self._client.head_object(Bucket=self._bucket, Key=key)
            self.stats.heads += 1
            self.stats.latency_ns_total += time.perf_counter_ns() - started
            meta = resp.get("Metadata") or {}
            digest = str(meta.get("sha256") or "")
            if not digest and "ChecksumSHA256" in resp:
                digest = base64.b64decode(resp["ChecksumSHA256"]).hex()
            etag = str(resp.get("ETag", "")).strip('"')
            return ObjectHead(
                key=key,
                size_bytes=int(resp["ContentLength"]),
                etag=etag,
                checksum_sha256=digest,
            )
        except self._ClientError as exc:
            if self._is_missing(exc):
                return None
            if self._is_auth(exc):
                raise RightsDenied("R2 authentication/authorization failed") from None
            code = str(exc.response.get("Error", {}).get("Code", ""))
            raise RightsDenied(f"R2 head failed: {code or type(exc).__name__}") from None

    def get_bytes(self, key: str) -> bytes | None:
        started = time.perf_counter_ns()
        try:
            self._charge_b()
            resp = self._client.get_object(Bucket=self._bucket, Key=key)
            body = resp["Body"].read()
            self.stats.gets += 1
            self.stats.latency_ns_total += time.perf_counter_ns() - started
            meta = resp.get("Metadata") or {}
            expected = str(meta.get("sha256") or "")
            if expected and _sha256_hex(body) != expected:
                raise RightsDenied("R2 get checksum mismatch")
            return body
        except self._ClientError as exc:
            if self._is_missing(exc):
                return None
            if self._is_auth(exc):
                raise RightsDenied("R2 authentication/authorization failed") from None
            code = str(exc.response.get("Error", {}).get("Code", ""))
            raise RightsDenied(f"R2 get failed: {code or type(exc).__name__}") from None

    @staticmethod
    def _is_auth(exc: Exception) -> bool:
        response = getattr(exc, "response", {}) or {}
        code = str(response.get("Error", {}).get("Code", ""))
        return code in {"AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch"}

    @staticmethod
    def _is_missing(exc: Exception) -> bool:
        response = getattr(exc, "response", {}) or {}
        code = str(response.get("Error", {}).get("Code", ""))
        status = int(response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0))
        return status == 404 or code in {"404", "NoSuchKey", "NotFound", "NoSuchBucket"}

    def delete(self, key: str) -> bool:
        self._client.delete_object(Bucket=self._bucket, Key=key)
        self.stats.deletes += 1
        return True

    async def aput_bytes(
        self,
        key: str,
        payload: bytes,
        *,
        content_type: str = "application/octet-stream",
        immutable: bool = True,
    ) -> ObjectHead:
        return await asyncio.to_thread(
            self.put_bytes, key, payload, content_type=content_type, immutable=immutable
        )

    async def aget_bytes(self, key: str) -> bytes | None:
        return await asyncio.to_thread(self.get_bytes, key)

    async def ahead(self, key: str) -> ObjectHead | None:
        return await asyncio.to_thread(self.head, key)


def build_live_r2_client(
    *,
    owner_authorized: bool,
    env: Mapping[str, str],
    budgets: R2Budgets | None = None,
    authorized_bucket: str = _AUTHORIZED_BUCKET,
) -> LiveR2Client:
    """Construct a live R2 client after G2 authorization and strict env validation."""
    assert_g2_synthetic_authorized(owner_authorized=owner_authorized)
    parsed = require_synthetic_only_env(env, authorized_bucket=authorized_bucket)
    return LiveR2Client(
        endpoint=parsed["endpoint"],
        bucket=parsed["bucket"],
        access_key_id=parsed["access_key_id"],
        secret_access_key=parsed["secret_access_key"],
        budgets=budgets,
    )


def load_dotenv_presence(path: str | None = ".env") -> dict[str, str]:
    """Load KEY=VALUE pairs from a local dotenv file without printing values."""
    from pathlib import Path

    target = Path(path or ".env")
    if not target.is_file():
        return {}
    out: dict[str, str] = {}
    for line in target.read_text(encoding="utf-8").splitlines():
        raw = line.strip()
        if not raw or raw.startswith("#") or "=" not in raw:
            continue
        key, value = raw.split("=", 1)
        out[key.strip()] = value.strip().strip('"').strip("'")
    return out


def estimate_standard_cost_usd(*, storage_bytes: int, class_a: int, class_b: int) -> float:
    """Illustrative Standard cost using $0.0185/GB-month with free tier applied."""
    storage_gb = storage_bytes / (1024 * 1024 * 1024)
    billable_gb = max(0.0, storage_gb - 10.0)
    billable_a = max(0.0, (class_a - 1_000_000) / 1_000_000)
    billable_b = max(0.0, (class_b - 10_000_000) / 1_000_000)
    return billable_gb * 0.0185 + billable_a * 4.50 + billable_b * 0.36
