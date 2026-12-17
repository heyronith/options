"""Fail-closed retention for real rows, including derived artifacts and reads."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timezone

from optionsbeta.storage.evidence import RightsEvidence
from optionsbeta.storage.rights import RightsDenied

_MAX_DAYS = re.compile(r"(?:max_days\s*=\s*|max_retention_days\s*=\s*)(\d+)", re.I)
_NDAYS = re.compile(r"\b(\d+)\s*d(?:ays?)?\b", re.I)


@dataclass(frozen=True, slots=True)
class RetentionWindow:
    until_revoked: bool
    max_days: int | None

    def allows_session(self, session_date: str, *, as_of: date) -> bool:
        try:
            session = date.fromisoformat(session_date)
        except ValueError as exc:
            raise RightsDenied("session_date is not a valid date") from exc
        if session > as_of:
            raise RightsDenied("session_date is in the future")
        if self.until_revoked and self.max_days is None:
            return True
        if self.max_days is None:
            raise RightsDenied("unknown retention window denies real access")
        age = (as_of - session).days
        return age <= self.max_days


def parse_retention_window(retention: str, *, expires_until_revoked: bool) -> RetentionWindow:
    text = retention.strip()
    if not text:
        raise RightsDenied("unknown retention window denies real access")
    lowered = text.lower()
    until_revoked = expires_until_revoked or "until_revoked" in lowered
    match = _MAX_DAYS.search(text) or _NDAYS.search(text)
    max_days = int(match.group(1)) if match else None
    if max_days is not None and max_days < 0:
        raise RightsDenied("retention max_days is invalid")
    if max_days is None and not until_revoked:
        raise RightsDenied("unknown retention window denies real access")
    return RetentionWindow(until_revoked=until_revoked, max_days=max_days)


def enforce_retention(
    evidence: RightsEvidence,
    *,
    session_date: str | None,
    now_utc: datetime | None = None,
) -> None:
    window = parse_retention_window(
        evidence.retention, expires_until_revoked=evidence.until_revoked
    )
    if session_date is None or session_date.strip() == "":
        raise RightsDenied("unknown retention identity denies real access")
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    as_of = now.astimezone(timezone.utc).date()
    if not window.allows_session(session_date, as_of=as_of):
        raise RightsDenied("retention window expired for real session")


def deletion_count_log(*, removed: int, reason: str) -> str:
    """Deletion diagnostics record counts only. No raw market values."""
    return f"retention_delete removed={int(removed)} reason={reason}"
