"""G1 rights-evidence parser. Missing or invalid evidence denies REAL access.

Fixture files are accepted in tests. Production evidence is recorded outside
git only after independent review. A marker string alone is never sufficient.
Clauses are typed. Unknown products, feeds, sources, or contradictory rights
fail closed. No actual G1 file is required for fixture engineering.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from optionsbeta.storage.rights import RightsDenied

G1_MARKER = "G1_RIGHTS_EVIDENCE_RECORDED"
REQUIRED_FIELDS = (
    "scope",
    "products",
    "feeds",
    "source",
    "retention",
    "derived_use",
    "sinks",
    "effective_utc",
    "expires_utc",
    "review_by_utc",
    "revocation",
    "source_docs",
    "fail_closed",
)

ALLOWED_SCOPES = frozenset({"local_research_opra_nondisplay_no_redistrib"})
ALLOWED_PRODUCTS = frozenset(
    {
        "OPRA Real-Time Non-Display",
        "Nasdaq Basic Non-Display",
    }
)
ALLOWED_FEEDS = frozenset(
    {
        "OpenAPI REST",
        "OpenAPI stream",
        "underlying M1 candles",
    }
)
ALLOWED_SOURCE = "Webull OpenAPI non-display"
ALLOWED_SINKS = frozenset({"local_parquet"})
FAIL_CLOSED_CLAUSE = "missing_expired_revoked_mismatched_scope_denies_real_persistence"


@dataclass(frozen=True, slots=True)
class RightsEvidence:
    scope: str
    products: tuple[str, ...]
    feeds: tuple[str, ...]
    source: str
    retention: str
    derived_use: str
    derived_use_allowed: bool
    derived_bounds: str
    sinks: tuple[str, ...]
    effective_utc: datetime
    expires_utc: datetime | None
    until_revoked: bool
    review_by_utc: datetime
    revocation: str
    revocation_status: str
    source_docs: str
    fail_closed: str
    revoked: bool


def _parse_utc(value: str, *, field: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise RightsDenied(f"G1 {field} is not a valid UTC timestamp") from exc
    if parsed.tzinfo is None:
        raise RightsDenied(f"G1 {field} must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def _split_csv(value: str) -> tuple[str, ...]:
    parts = tuple(item.strip() for item in value.split(",") if item.strip())
    if not parts:
        raise RightsDenied("G1 list field is empty")
    return parts


def _parse_kv_clause(value: str) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for part in value.split(";"):
        item = part.strip()
        if not item:
            continue
        if "=" not in item:
            raise RightsDenied("G1 typed clause is malformed")
        key, raw = item.split("=", 1)
        key = key.strip().lower()
        raw = raw.strip()
        if not key or not raw:
            raise RightsDenied("G1 typed clause is empty")
        if key in parsed:
            raise RightsDenied("G1 typed clause has duplicate keys")
        parsed[key] = raw
    return parsed


_DERIVED_KEYS = frozenset({"bounds"})
_REVOCATION_KEYS = frozenset({"status", "detect"})


def _parse_derived_use(value: str) -> tuple[bool, str]:
    token = value.strip()
    if token == "no":
        return False, ""
    if token.startswith("yes;"):
        parsed = _parse_kv_clause(token[4:])
        unknown = set(parsed) - _DERIVED_KEYS
        if unknown:
            raise RightsDenied("G1 derived_use has unknown typed keys")
        bounds = parsed.get("bounds", "")
        if bounds != "private_research":
            raise RightsDenied("G1 derived_use bounds are unauthorized")
        return True, bounds
    raise RightsDenied("G1 derived_use must be typed yes;bounds=private_research or no")


def parse_rights_evidence(
    path: str | Path | None,
    *,
    now_utc: datetime | None = None,
    expected_scope: str | None = None,
    allow_expired_or_revoked: bool = False,
) -> RightsEvidence:
    """Parse and validate an evidence file. Fail closed on any defect."""
    if expected_scope is None or expected_scope.strip() == "":
        raise RightsDenied("G1 expected scope is mandatory")
    if expected_scope not in ALLOWED_SCOPES:
        raise RightsDenied("G1 expected scope is unknown")
    if path is None or str(path).strip() == "":
        raise RightsDenied("G1 evidence path is missing")
    evidence_path = Path(path)
    if not evidence_path.is_file():
        raise RightsDenied("G1 evidence file is missing")
    try:
        text = evidence_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise RightsDenied("G1 evidence file could not be read") from exc
    lines = [line.strip() for line in text.splitlines()]
    if G1_MARKER not in lines:
        raise RightsDenied("G1 marker is missing")
    fields: dict[str, str] = {}
    for line in lines:
        if not line or line == G1_MARKER or line.startswith("#"):
            continue
        if ":" not in line:
            raise RightsDenied("G1 evidence line is malformed")
        key, value = line.split(":", 1)
        key = key.strip().lower()
        value = value.strip()
        if not key or not value:
            raise RightsDenied("G1 evidence field is empty")
        if key in fields:
            raise RightsDenied(f"G1 duplicate field {key}")
        fields[key] = value
    missing = [name for name in REQUIRED_FIELDS if name not in fields]
    if missing:
        raise RightsDenied("G1 evidence is incomplete")
    if fields["fail_closed"] != FAIL_CLOSED_CLAUSE:
        raise RightsDenied("G1 fail_closed statement is insufficient")
    revocation = _parse_kv_clause(fields["revocation"])
    unknown_revocation = set(revocation) - _REVOCATION_KEYS
    if unknown_revocation:
        raise RightsDenied("G1 revocation has unknown typed keys")
    if "detect" in revocation and not revocation["detect"].strip():
        raise RightsDenied("G1 revocation detect clause is empty")
    status = revocation.get("status")
    if status not in {"active", "revoked"}:
        raise RightsDenied("G1 revocation status must be typed active or revoked")
    if status == "revoked" and not allow_expired_or_revoked:
        raise RightsDenied("G1 evidence is revoked")
    products = _split_csv(fields["products"])
    if any(item not in ALLOWED_PRODUCTS for item in products):
        raise RightsDenied("G1 product is unknown")
    feeds = _split_csv(fields["feeds"])
    if any(item not in ALLOWED_FEEDS for item in feeds):
        raise RightsDenied("G1 feed is unknown")
    if fields["source"] != ALLOWED_SOURCE:
        raise RightsDenied("G1 source is unknown")
    sinks = tuple(item.lower() for item in _split_csv(fields["sinks"]))
    if any(item not in ALLOWED_SINKS and item != "r2" for item in sinks):
        raise RightsDenied("G1 sink is unknown")
    derived_allowed, derived_bounds = _parse_derived_use(fields["derived_use"])
    expires_raw = fields["expires_utc"]
    until_revoked = expires_raw.strip().lower() == "until_revoked"
    expires_utc = None if until_revoked else _parse_utc(expires_raw, field="expires_utc")
    effective = _parse_utc(fields["effective_utc"], field="effective_utc")
    review_by = _parse_utc(fields["review_by_utc"], field="review_by_utc")
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    else:
        now = now.astimezone(timezone.utc)
    if now < effective and not allow_expired_or_revoked:
        raise RightsDenied("G1 evidence is not yet effective")
    if expires_utc is not None and now >= expires_utc and not allow_expired_or_revoked:
        raise RightsDenied("G1 evidence is expired")
    if now >= review_by and not allow_expired_or_revoked:
        raise RightsDenied("G1 evidence review is overdue")
    scope = fields["scope"]
    if scope not in ALLOWED_SCOPES or scope != expected_scope:
        raise RightsDenied("G1 scope mismatch")
    return RightsEvidence(
        scope=scope,
        products=products,
        feeds=feeds,
        source=fields["source"],
        retention=fields["retention"],
        derived_use=fields["derived_use"],
        derived_use_allowed=derived_allowed,
        derived_bounds=derived_bounds,
        sinks=sinks,
        effective_utc=effective,
        expires_utc=expires_utc,
        until_revoked=until_revoked,
        review_by_utc=review_by,
        revocation=fields["revocation"],
        revocation_status=status,
        source_docs=fields["source_docs"],
        fail_closed=fields["fail_closed"],
        revoked=status == "revoked" or (expires_utc is not None and now >= expires_utc),
    )
