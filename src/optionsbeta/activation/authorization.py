"""Per-session authorization. Missing or mismatched files deny authenticated access."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from optionsbeta.activation.scope import DATED_SCOPE_ID

AUTHORIZATION_MARKER = "OPTIONSBETA_SESSION_AUTHORIZATION"
ALLOWED_MODES = frozenset(
    {
        "entitlement_metadata",
        "read_only_discovery",
        "read_only_preflight",
        "read_only_snapshot_diagnostic",
        "paper_session",
    }
)


class AuthorizationRejected(ValueError):
    """Session authorization is missing, expired, or out of scope."""


@dataclass(frozen=True, slots=True)
class SessionAuthorization:
    session_id: str
    mode: str
    scope: str
    expires_utc: datetime
    owner_statement: str
    path: str


def authorization_path_from_env() -> str:
    return os.environ.get("OPTIONSBETA_SESSION_AUTHORIZATION_PATH", "").strip()


def _parse_utc(value: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise AuthorizationRejected("authorization expires_utc must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def parse_session_authorization(path: str | Path | None, *, now_utc: datetime | None = None) -> SessionAuthorization:
    if path is None or str(path).strip() == "":
        raise AuthorizationRejected("per-session authorization path is missing")
    auth_path = Path(path)
    if not auth_path.is_file():
        raise AuthorizationRejected("per-session authorization file is missing")
    text = auth_path.read_text(encoding="utf-8")
    lines = [line.strip() for line in text.splitlines()]
    if AUTHORIZATION_MARKER not in lines:
        raise AuthorizationRejected("session authorization marker is missing")
    fields: dict[str, str] = {}
    for line in lines:
        if not line or line == AUTHORIZATION_MARKER or line.startswith("#"):
            continue
        if ":" not in line:
            raise AuthorizationRejected("session authorization line is malformed")
        key, value = line.split(":", 1)
        key = key.strip().lower()
        value = value.strip()
        if not key or not value:
            raise AuthorizationRejected("session authorization field is empty")
        if key in fields:
            raise AuthorizationRejected(f"duplicate authorization field {key}")
        fields[key] = value
    required = ("session_id", "mode", "scope", "expires_utc", "owner_statement")
    missing = [name for name in required if name not in fields]
    if missing:
        raise AuthorizationRejected("session authorization is incomplete")
    if fields["mode"] not in ALLOWED_MODES:
        raise AuthorizationRejected("session authorization mode is unknown")
    if fields["scope"] != DATED_SCOPE_ID:
        raise AuthorizationRejected("session authorization scope mismatch")
    expires = _parse_utc(fields["expires_utc"])
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    else:
        now = now.astimezone(timezone.utc)
    if now >= expires:
        raise AuthorizationRejected("session authorization is expired")
    return SessionAuthorization(
        session_id=fields["session_id"],
        mode=fields["mode"],
        scope=fields["scope"],
        expires_utc=expires,
        owner_statement=fields["owner_statement"],
        path=str(auth_path),
    )


def require_session_authorization(
    path: str | Path | None,
    *,
    mode: str,
    now_utc: datetime | None = None,
) -> SessionAuthorization:
    authorization = parse_session_authorization(path, now_utc=now_utc)
    if authorization.mode != mode:
        raise AuthorizationRejected("session authorization mode does not match the requested command")
    return authorization
