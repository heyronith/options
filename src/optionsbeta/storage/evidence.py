"""G1 rights-evidence parser. Missing or invalid evidence denies REAL access.

Fixture files are accepted in tests. Production evidence is recorded outside
git only after independent review. A marker string alone is never sufficient.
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


@dataclass(frozen=True, slots=True)
class RightsEvidence:
    scope: str
    products: tuple[str, ...]
    feeds: tuple[str, ...]
    source: str
    retention: str
    derived_use: str
    sinks: tuple[str, ...]
    effective_utc: datetime
    expires_utc: datetime | None
    until_revoked: bool
    review_by_utc: datetime
    revocation: str
    source_docs: str
    fail_closed: str
    revoked: bool

    @property
    def derived_use_allowed(self) -> bool:
        token = self.derived_use.strip().lower()
        return token.startswith("yes") or token in {"true", "allowed", "private_research"}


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


def parse_rights_evidence(
    path: str | Path | None,
    *,
    now_utc: datetime | None = None,
    expected_scope: str | None = None,
) -> RightsEvidence:
    """Parse and validate an evidence file. Fail closed on any defect."""
    if path is None or str(path).strip() == "":
        raise RightsDenied("G1 evidence path is missing")
    evidence_path = Path(path)
    if not evidence_path.is_file():
        raise RightsDenied("G1 evidence file is missing")
    try:
        text = evidence_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise RightsDenied("G1 evidence file could not be read") from exc
    if G1_MARKER not in text.splitlines() and G1_MARKER not in {line.strip() for line in text.splitlines()}:
        raise RightsDenied("G1 marker is missing")
    fields: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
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
    fail_closed = fields["fail_closed"].lower()
    if "den" not in fail_closed and "fail" not in fail_closed:
        raise RightsDenied("G1 fail_closed statement is insufficient")
    revocation = fields["revocation"].lower()
    revoked = any(token in revocation for token in ("revoked", "revocation_active", "status=revoked"))
    if revoked:
        raise RightsDenied("G1 evidence is revoked")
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
    if now < effective:
        raise RightsDenied("G1 evidence is not yet effective")
    if expires_utc is not None and now >= expires_utc:
        raise RightsDenied("G1 evidence is expired")
    if now >= review_by:
        raise RightsDenied("G1 evidence review is overdue")
    scope = fields["scope"]
    if expected_scope is not None and scope != expected_scope:
        raise RightsDenied("G1 scope mismatch")
    sinks = tuple(item.lower() for item in _split_csv(fields["sinks"]))
    return RightsEvidence(
        scope=scope,
        products=_split_csv(fields["products"]),
        feeds=_split_csv(fields["feeds"]),
        source=fields["source"],
        retention=fields["retention"],
        derived_use=fields["derived_use"],
        sinks=sinks,
        effective_utc=effective,
        expires_utc=expires_utc,
        until_revoked=until_revoked,
        review_by_utc=review_by,
        revocation=fields["revocation"],
        source_docs=fields["source_docs"],
        fail_closed=fields["fail_closed"],
        revoked=False,
    )
