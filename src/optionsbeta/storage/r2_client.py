"""G2-gated object store for synthetic R2 (3F-synth).

Live construction requires explicit owner G2 authorization, exact endpoint host
``{cf_acct}.r2.cloudflarestorage.com``, and the authorized private bucket.
Credentials are never logged. Real market-data uploads remain denied (G1 pending).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Mapping, MutableMapping, Protocol
from urllib.parse import urlparse

from optionsbeta.storage.r2_budget_ledger import R2BudgetLedger
from optionsbeta.storage.rights import RightsDenied

_ACCOUNT_ID_RE = re.compile(r"^[a-f0-9]{32}$")
_AUTHORIZED_BUCKET = "optionsbeta-synth-dev"
_DEFAULT_MAX_WORKERS = 2
_DEFAULT_MAX_ATTEMPTS = 3
_DEFAULT_LIST_PAGE = 100
# Sum of documented pre-ledger live synthetic puts, rounded up (reservation, not bill).
PRE_LEDGER_SYNTHETIC_RETAINED_BYTES = 1 * 1024 * 1024
_STABLE_LEDGER_NAME = "r2_usage_ledger.json"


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
    max_list_keys: int = 500
    ledger_path: str = ".local/r2_usage_ledger.json"
    # Conservative retained-byte floor for synthetic objects uploaded before the
    # persistent ledger existed. Counts are reservations, not Cloudflare billing.
    retained_floor_bytes: int = 0


@dataclass
class R2UsageStats:
    """Measured Class A/B ops and bytes for this process (not Cloudflare billing)."""

    class_a: int = 0
    class_b: int = 0
    bytes_put: int = 0
    bytes_get: int = 0
    puts: int = 0
    gets: int = 0
    heads: int = 0
    deletes: int = 0
    lists: int = 0
    retries: int = 0
    latency_ns_total: int = 0
    soft_alert: bool = False


class ObjectStore(Protocol):
    """Minimal S3-compatible surface used by synthetic R2 publish/recovery."""

    def put_bytes(
        self,
        key: str,
        payload: bytes,
        *,
        content_type: str = "application/octet-stream",
        immutable: bool = True,
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> ObjectHead: ...

    def head(self, key: str) -> ObjectHead | None: ...

    def get_bytes(self, key: str, *, max_bytes: int | None = None) -> bytes | None: ...

    def delete(self, key: str) -> bool: ...

    def list_keys(self, *, prefix: str, max_keys: int) -> list[str]: ...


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
    cf_acct = str(env["R2_ACCOUNT_ID"]).strip().lower()
    if not _ACCOUNT_ID_RE.fullmatch(cf_acct):
        raise RightsDenied("R2_ACCOUNT_ID must be a 32-char lowercase hex Cloudflare account id")
    bucket = str(env["R2_BUCKET"]).strip()
    if bucket != authorized_bucket:
        raise RightsDenied(
            f"R2_BUCKET must equal authorized synthetic bucket {authorized_bucket!r}"
        )
    endpoint = str(env["R2_ENDPOINT"]).strip().rstrip("/")
    expected_host = f"{cf_acct}.r2.cloudflarestorage.com"
    parsed = urlparse(endpoint)
    if (
        parsed.scheme != "https"
        or parsed.netloc.lower() != expected_host
        or parsed.path not in ("", "/")
    ):
        raise RightsDenied(
            "R2_ENDPOINT must be exactly https://{cf_acct}.r2.cloudflarestorage.com"
        )
    key_id = str(env["R2_ACCESS_KEY_ID"]).strip()
    key_secret = str(env["R2_SECRET_ACCESS_KEY"]).strip()
    if not key_id or not key_secret:
        raise RightsDenied("R2 access key / secret must be non-empty")
    if len(key_id) != 32:
        raise RightsDenied(
            "R2_ACCESS_KEY_ID must be the 32-character R2 S3 Access Key ID "
            "(not the Secret Access Key and not a Cloudflare API token)"
        )
    if len(key_secret) < 32:
        raise RightsDenied("R2_SECRET_ACCESS_KEY appears truncated")
    return {
        "cf_acct": cf_acct,
        "key_id": key_id,
        "key_secret": key_secret,
        "bucket": bucket,
        "endpoint": f"https://{expected_host}",
    }


@dataclass
class FakeObjectStore:
    """In-memory store for offline orphan/duplicate tests (no network)."""

    _objects: MutableMapping[str, bytes] = field(default_factory=dict)
    _etags: MutableMapping[str, str] = field(default_factory=dict)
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
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> ObjectHead:
        del content_type
        if if_match is not None:
            current = self._etags.get(key)
            if current is None or current != if_match:
                raise RightsDenied(f"CAS precondition failed for key: {key}")
        elif if_none_match or immutable:
            if key in self._objects:
                if if_none_match:
                    raise RightsDenied(f"CAS precondition failed for key: {key}")
                raise RightsDenied(f"immutable key already exists: {key}")
        prior = self._objects.get(key)
        digest = _sha256_hex(payload)
        self._objects[key] = payload
        self._etags[key] = digest
        self.puts += 1
        self.stats.puts += 1
        self.stats.class_a += 1
        if prior is None:
            self.stats.bytes_put += len(payload)
        else:
            self.stats.bytes_put += max(0, len(payload) - len(prior))
        return ObjectHead(key=key, size_bytes=len(payload), etag=digest, checksum_sha256=digest)

    def head(self, key: str) -> ObjectHead | None:
        self.heads += 1
        self.stats.heads += 1
        self.stats.class_b += 1
        payload = self._objects.get(key)
        if payload is None:
            return None
        digest = self._etags.get(key) or _sha256_hex(payload)
        return ObjectHead(key=key, size_bytes=len(payload), etag=digest, checksum_sha256=digest)

    def get_bytes(self, key: str, *, max_bytes: int | None = None) -> bytes | None:
        self.gets += 1
        self.stats.gets += 1
        self.stats.class_b += 1
        payload = self._objects.get(key)
        if payload is None:
            return None
        if max_bytes is not None and len(payload) > max_bytes:
            raise RightsDenied("R2 get exceeds max_bytes bound")
        self.stats.bytes_get += len(payload)
        return payload

    def delete(self, key: str) -> bool:
        self.deletes += 1
        self.stats.deletes += 1
        self._objects.pop(key, None)
        self._etags.pop(key, None)
        return True

    def list_keys(self, *, prefix: str, max_keys: int) -> list[str]:
        self.stats.lists += 1
        self.stats.class_a += 1
        keys = sorted(k for k in self._objects if k.startswith(prefix))
        return keys[:max_keys]


class LiveR2Client:
    """S3-compatible R2 client with immutable conditional puts and usage budgets."""

    def __init__(
        self,
        *,
        endpoint: str,
        bucket: str,
        key_id: str,
        key_secret: str,
        budgets: R2Budgets | None = None,
        ledger: R2BudgetLedger | None = None,
    ) -> None:
        import boto3
        from botocore.config import Config as BotoConfig
        from botocore.exceptions import ClientError

        self._ClientError = ClientError
        self._bucket = bucket
        self._endpoint = endpoint
        self._budgets = budgets or R2Budgets()
        self.stats = R2UsageStats()
        self._ledger = ledger or R2BudgetLedger(
            Path(self._budgets.ledger_path),
            max_class_a=self._budgets.max_class_a_ops,
            max_class_b=self._budgets.max_class_b_ops,
            max_bytes=self._budgets.max_storage_bytes,
            soft_cost_usd=self._budgets.soft_cost_usd,
            hard_cost_usd=self._budgets.hard_cost_usd,
            estimate_cost=estimate_standard_cost_usd,
            retained_floor_bytes=_retained_floor_for(self._budgets),
        )
        self._client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=key_id,
            aws_secret_access_key=key_secret,
            region_name="auto",
            config=BotoConfig(
                signature_version="s3v4",
                # total_max_attempts includes the initial call (Config max_attempts does not).
                retries={"total_max_attempts": 1, "mode": "standard"},
                connect_timeout=10,
                read_timeout=60,
            ),
        )
        self._pool = ThreadPoolExecutor(max_workers=self._budgets.max_workers)

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def bucket(self) -> str:
        return self._bucket

    def close(self) -> None:
        self._pool.shutdown(wait=True, cancel_futures=False)

    def _reserve(self, *, class_a: int = 0, class_b: int = 0, bytes_put: int = 0) -> None:
        """Durably reserve budget before any network attempt (no refund on failure)."""
        if self.stats.class_a + class_a > self._budgets.max_class_a_ops:
            raise RightsDenied("R2 Class A operation budget exceeded")
        if self.stats.class_b + class_b > self._budgets.max_class_b_ops:
            raise RightsDenied("R2 Class B operation budget exceeded")
        if self.stats.bytes_put + bytes_put > self._budgets.max_storage_bytes:
            raise RightsDenied("R2 storage byte budget exceeded")
        snap = self._ledger.reserve(class_a=class_a, class_b=class_b, bytes_put=bytes_put)
        self.stats.class_a += class_a
        self.stats.class_b += class_b
        self.stats.bytes_put += bytes_put
        if self._ledger.soft_alert:
            self.stats.soft_alert = True
        del snap

    def put_bytes(
        self,
        key: str,
        payload: bytes,
        *,
        content_type: str = "application/octet-stream",
        immutable: bool = True,
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> ObjectHead:
        if len(payload) > self._budgets.max_object_bytes:
            raise RightsDenied("R2 object exceeds max_object_bytes")
        digest = _sha256_hex(payload)
        create_only = if_none_match or (immutable and if_match is None)
        if immutable and if_match is None and not if_none_match:
            existing = self.head(key)
            if existing is not None:
                body = self.get_bytes(key, max_bytes=self._budgets.max_object_bytes)
                if body is not None and _sha256_hex(body) == digest:
                    return ObjectHead(
                        key=key,
                        size_bytes=len(payload),
                        etag=existing.etag,
                        checksum_sha256=digest,
                    )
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
                if create_only:
                    kwargs["IfNoneMatch"] = "*"
                if if_match is not None:
                    kwargs["IfMatch"] = if_match
                # Reserve before the SDK call so a later denial cannot follow a mutation.
                self._reserve(class_a=1, bytes_put=len(payload))
                try:
                    self._client.put_object(**kwargs)
                except TypeError as exc:
                    raise RightsDenied(
                        "botocore lacks conditional put support required for immutable/CAS writes"
                    ) from exc
                self.stats.puts += 1
                self.stats.latency_ns_total += time.perf_counter_ns() - started
                body = self.get_bytes(key, max_bytes=self._budgets.max_object_bytes)
                if body is None or _sha256_hex(body) != digest or len(body) != len(payload):
                    raise RightsDenied("post-put body integrity verification failed")
                verified = self.head(key)
                if verified is None or verified.size_bytes != len(payload):
                    raise RightsDenied("post-put head verification failed")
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
                    raise RightsDenied(f"immutable/CAS precondition failed for key: {key}") from None
                if code in {"AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch"}:
                    raise RightsDenied("R2 authentication/authorization failed") from None
                if (immutable or if_none_match) and code in {
                    "InvalidArgument",
                    "NotImplemented",
                    "InvalidRequest",
                }:
                    raise RightsDenied(
                        "R2 rejected conditional immutable put; refusing non-conditional fallback"
                    ) from None
                self.stats.retries += 1
            except RightsDenied:
                raise
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                self.stats.retries += 1
        raise RightsDenied(f"R2 put failed after retries: {type(last_exc).__name__}")

    def head(self, key: str) -> ObjectHead | None:
        started = time.perf_counter_ns()
        try:
            self._reserve(class_b=1)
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

    def get_bytes(self, key: str, *, max_bytes: int | None = None) -> bytes | None:
        bound = self._budgets.max_object_bytes if max_bytes is None else max_bytes
        started = time.perf_counter_ns()
        try:
            # Bound via HEAD first when possible.
            meta = self.head(key)
            if meta is None:
                return None
            if meta.size_bytes > bound:
                raise RightsDenied("R2 get exceeds max_bytes bound")
            self._reserve(class_b=1)
            resp = self._client.get_object(Bucket=self._bucket, Key=key)
            # Stream with hard cap.
            chunks: list[bytes] = []
            total = 0
            body = resp["Body"]
            while True:
                piece = body.read(64 * 1024)
                if not piece:
                    break
                total += len(piece)
                if total > bound:
                    raise RightsDenied("R2 get exceeds max_bytes bound while streaming")
                chunks.append(piece)
            payload = b"".join(chunks)
            self.stats.gets += 1
            self.stats.bytes_get += len(payload)
            self.stats.latency_ns_total += time.perf_counter_ns() - started
            expected = str((resp.get("Metadata") or {}).get("sha256") or "")
            if expected and _sha256_hex(payload) != expected:
                raise RightsDenied("R2 get checksum mismatch")
            return payload
        except self._ClientError as exc:
            if self._is_missing(exc):
                return None
            if self._is_auth(exc):
                raise RightsDenied("R2 authentication/authorization failed") from None
            code = str(exc.response.get("Error", {}).get("Code", ""))
            raise RightsDenied(f"R2 get failed: {code or type(exc).__name__}") from None

    def list_keys(self, *, prefix: str, max_keys: int) -> list[str]:
        if max_keys <= 0:
            return []
        limit = min(max_keys, self._budgets.max_list_keys)
        out: list[str] = []
        token: str | None = None
        while len(out) < limit:
            page = min(_DEFAULT_LIST_PAGE, limit - len(out))
            self._reserve(class_a=1)
            kwargs = {"Bucket": self._bucket, "Prefix": prefix, "MaxKeys": page}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self._client.list_objects_v2(**kwargs)
            self.stats.lists += 1
            for item in resp.get("Contents") or []:
                key = str(item["Key"])
                out.append(key)
                if len(out) >= limit:
                    break
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
            if not token:
                break
        return out

    def delete(self, key: str) -> bool:
        self._reserve(class_a=1)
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
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> ObjectHead:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._pool,
            lambda: self.put_bytes(
                key,
                payload,
                content_type=content_type,
                immutable=immutable,
                if_match=if_match,
                if_none_match=if_none_match,
            ),
        )

    async def aget_bytes(self, key: str, *, max_bytes: int | None = None) -> bytes | None:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._pool, lambda: self.get_bytes(key, max_bytes=max_bytes)
        )

    async def ahead(self, key: str) -> ObjectHead | None:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._pool, lambda: self.head(key))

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


def build_live_r2_client(
    *,
    owner_authorized: bool,
    env: Mapping[str, str],
    budgets: R2Budgets | None = None,
    authorized_bucket: str = _AUTHORIZED_BUCKET,
    ledger_path: Path | None = None,
) -> LiveR2Client:
    """Construct a live R2 client after G2 authorization and strict env validation."""
    assert_g2_synthetic_authorized(owner_authorized=owner_authorized)
    parsed = require_synthetic_only_env(env, authorized_bucket=authorized_bucket)
    budgets = budgets or R2Budgets()
    if ledger_path is not None:
        budgets = replace(budgets, ledger_path=str(ledger_path))
    return LiveR2Client(
        endpoint=parsed["endpoint"],
        bucket=parsed["bucket"],
        key_id=parsed["key_id"],
        key_secret=parsed["key_secret"],
        budgets=budgets,
    )


def load_dotenv_presence(path: str | None = ".env") -> dict[str, str]:
    """Load KEY=VALUE pairs from a local dotenv file without printing values."""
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


def _retained_floor_for(budgets: R2Budgets) -> int:
    """Apply the pre-ledger synthetic floor only to the stable authorized-bucket ledger."""
    path = Path(budgets.ledger_path)
    if path.name == _STABLE_LEDGER_NAME and path.parent.name == ".local":
        return max(int(budgets.retained_floor_bytes), PRE_LEDGER_SYNTHETIC_RETAINED_BYTES)
    return max(0, int(budgets.retained_floor_bytes))


def estimate_standard_cost_usd(*, storage_bytes: int, class_a: int, class_b: int) -> float:
    """Illustrative Standard cost using $0.0185/GB-month with free tier applied."""
    storage_gb = storage_bytes / (1024 * 1024 * 1024)
    billable_gb = max(0.0, storage_gb - 10.0)
    billable_a = max(0.0, (class_a - 1_000_000) / 1_000_000)
    billable_b = max(0.0, (class_b - 10_000_000) / 1_000_000)
    return billable_gb * 0.0185 + billable_a * 4.50 + billable_b * 0.36
