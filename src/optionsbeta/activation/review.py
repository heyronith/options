"""Independent activation review and preflight artifacts. SHA mismatch fails closed."""

from __future__ import annotations

import os
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

REVIEW_MARKER = "OPTIONSBETA_ACTIVATION_REVIEW"
PREFLIGHT_MARKER = "OPTIONSBETA_PREFLIGHT_REPORT"


class ReviewRejected(ValueError):
    """Review or preflight artifact is missing, stale, or mismatched."""


@dataclass(frozen=True, slots=True)
class ActivationReview:
    git_head: str
    status: str
    reviewer: str
    reviewed_utc: datetime
    path: str


@dataclass(frozen=True, slots=True)
class PreflightReport:
    git_head: str
    scope: str
    session_id: str
    load_ok: bool
    health_ok: bool
    executed_utc: datetime
    path: str


def current_git_head() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return ""


def review_path_from_env() -> str:
    return os.environ.get("OPTIONSBETA_ACTIVATION_REVIEW_PATH", "").strip()


def preflight_path_from_env() -> str:
    return os.environ.get("OPTIONSBETA_PREFLIGHT_REPORT_PATH", "").strip()


def _parse_fields(path: Path, marker: str) -> dict[str, str]:
    if not path.is_file():
        raise ReviewRejected(f"{marker} file is missing")
    lines = [line.strip() for line in path.read_text(encoding="utf-8").splitlines()]
    if marker not in lines:
        raise ReviewRejected(f"{marker} marker is missing")
    fields: dict[str, str] = {}
    for line in lines:
        if not line or line == marker or line.startswith("#"):
            continue
        if ":" not in line:
            raise ReviewRejected(f"{marker} line is malformed")
        key, value = line.split(":", 1)
        key = key.strip().lower()
        value = value.strip()
        if not key or not value:
            raise ReviewRejected(f"{marker} field is empty")
        if key in fields:
            raise ReviewRejected(f"duplicate {marker} field {key}")
        fields[key] = value
    return fields


def _parse_utc(value: str, *, label: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ReviewRejected(f"{label} must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def parse_activation_review(path: str | Path | None, *, git_head: str) -> ActivationReview:
    if path is None or str(path).strip() == "":
        raise ReviewRejected("independent activation review path is missing")
    fields = _parse_fields(Path(path), REVIEW_MARKER)
    required = ("git_head", "status", "reviewer", "reviewed_utc")
    missing = [name for name in required if name not in fields]
    if missing:
        raise ReviewRejected("activation review is incomplete")
    if not git_head:
        raise ReviewRejected("current git head is unavailable")
    if fields["git_head"] != git_head:
        raise ReviewRejected("activation review git head does not match the current SHA")
    if fields["status"] != "ACCEPT":
        raise ReviewRejected("activation review status is not ACCEPT")
    if fields["reviewer"].lower() in {"author", "implementation-author", "self"}:
        raise ReviewRejected("activation review is not independent")
    return ActivationReview(
        git_head=fields["git_head"],
        status=fields["status"],
        reviewer=fields["reviewer"],
        reviewed_utc=_parse_utc(fields["reviewed_utc"], label="reviewed_utc"),
        path=str(path),
    )


def parse_preflight_report(path: str | Path | None, *, git_head: str, scope: str) -> PreflightReport:
    if path is None or str(path).strip() == "":
        raise ReviewRejected("authenticated read-only preflight report path is missing")
    fields = _parse_fields(Path(path), PREFLIGHT_MARKER)
    required = ("git_head", "scope", "session_id", "load_ok", "health_ok", "executed_utc")
    missing = [name for name in required if name not in fields]
    if missing:
        raise ReviewRejected("preflight report is incomplete")
    if fields["git_head"] != git_head:
        raise ReviewRejected("preflight report git head does not match the current SHA")
    if fields["scope"] != scope:
        raise ReviewRejected("preflight report scope mismatch")
    if fields["load_ok"].lower() != "true" or fields["health_ok"].lower() != "true":
        raise ReviewRejected("preflight load or health checks did not pass")
    return PreflightReport(
        git_head=fields["git_head"],
        scope=fields["scope"],
        session_id=fields["session_id"],
        load_ok=True,
        health_ok=True,
        executed_utc=_parse_utc(fields["executed_utc"], label="executed_utc"),
        path=str(path),
    )
