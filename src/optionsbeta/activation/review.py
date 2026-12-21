"""Independent activation review and preflight artifacts. SHA mismatch fails closed."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping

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
    shortlist_digest: str = ""
    inputs_digest: str = ""
    attestation_digest: str = ""
    entitlement_digest: str = ""  # legacy alias; prefer attestation_digest
    tree_clean: bool = False
    config_digest: str = ""
    pipeline_ok: bool = False
    completed_contracts: int = 0
    abstention_class: str = ""
    decision_kind: str = ""
    session_date: str = ""
    expiry: str = ""
    frame_digest: str = ""
    decision_digest: str = ""
    sustained_valid_batches: int = 0
    risk_exercised: bool = False


PREFLIGHT_REQUIRED_FIELDS = (
    "git_head",
    "scope",
    "session_id",
    "load_ok",
    "health_ok",
    "executed_utc",
    "shortlist_digest",
    "inputs_digest",
    "tree_clean",
    "config_digest",
    "pipeline_ok",
    "completed_contracts",
    "abstention_class",
    "decision_kind",
    "session_date",
    "expiry",
    "frame_digest",
    "decision_digest",
    "sustained_valid_batches",
    "risk_exercised",
)
# Only legitimate outcomes after complete marks; ABSTAIN/missing evidence never passes.
PREFLIGHT_ALLOWED_OUTCOMES = {
    "legitimate_no_trade": "NO_TRADE",
    "paper_candidate": "RESEARCH_PAPER_CANDIDATE",
}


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


def content_digest(payload: Mapping[str, object] | str | bytes) -> str:
    if isinstance(payload, bytes):
        material = payload
    elif isinstance(payload, str):
        material = payload.encode("utf-8")
    else:
        material = json.dumps(dict(payload), sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def git_tree_clean() -> bool:
    try:
        status = subprocess.check_output(
            ["git", "status", "--porcelain"],
            text=True,
            stderr=subprocess.DEVNULL,
        )
    except (OSError, subprocess.CalledProcessError):
        return False
    return status.strip() == ""


def write_preflight_report(path: Path, fields: Mapping[str, object]) -> PreflightReport:
    required = PREFLIGHT_REQUIRED_FIELDS
    # attestation_digest is preferred; entitlement_digest remains a legacy write alias.
    if "attestation_digest" not in fields and "entitlement_digest" not in fields:
        raise ReviewRejected("preflight report fields are incomplete")
    missing = [name for name in required if name not in fields]
    if missing:
        raise ReviewRejected("preflight report fields are incomplete")
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [PREFLIGHT_MARKER]
    for key in required:
        value = fields[key]
        if isinstance(value, bool):
            text = "true" if value else "false"
        else:
            text = str(value)
        lines.append(f"{key}: {text}")
    attestation = str(fields.get("attestation_digest") or fields.get("entitlement_digest") or "")
    lines.append(f"attestation_digest: {attestation}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return parse_preflight_report(path, git_head=str(fields["git_head"]), scope=str(fields["scope"]))


def parse_preflight_report(path: str | Path | None, *, git_head: str, scope: str) -> PreflightReport:
    if path is None or str(path).strip() == "":
        raise ReviewRejected("authenticated read-only preflight report path is missing")
    from optionsbeta.activation.full_preflight import SUSTAINED_BATCHES_REQUIRED
    from optionsbeta.activation.scope import MAX_MONITORED_CONTRACTS, MIN_READY_FOR_ENTRY
    from optionsbeta.market_data.sessions import market_date

    fields = _parse_fields(Path(path), PREFLIGHT_MARKER)
    missing = [name for name in PREFLIGHT_REQUIRED_FIELDS if name not in fields]
    if missing:
        raise ReviewRejected("preflight report is incomplete: missing " + ", ".join(missing))
    attestation = fields.get("attestation_digest") or fields.get("entitlement_digest") or ""
    if fields["git_head"] != git_head:
        raise ReviewRejected("preflight report git head does not match the current SHA")
    if fields["scope"] != scope:
        raise ReviewRejected("preflight report scope mismatch")
    if fields["load_ok"].lower() != "true" or fields["health_ok"].lower() != "true":
        raise ReviewRejected("preflight load or health checks did not pass")
    if fields["tree_clean"].lower() != "true":
        raise ReviewRejected("preflight requires a clean git tree")
    if not fields["shortlist_digest"] or not fields["inputs_digest"] or not attestation:
        raise ReviewRejected("preflight digests are incomplete")
    if not fields["config_digest"]:
        raise ReviewRejected("preflight config digest is missing")
    if fields["pipeline_ok"].lower() != "true":
        raise ReviewRejected("preflight pipeline did not pass")
    try:
        completed = int(fields["completed_contracts"])
        sustained = int(fields["sustained_valid_batches"])
    except ValueError:
        raise ReviewRejected("preflight contract or batch counts are malformed") from None
    if completed < MIN_READY_FOR_ENTRY or completed > MAX_MONITORED_CONTRACTS:
        raise ReviewRejected(
            f"preflight completed_contracts must be {MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS}"
        )
    if sustained != SUSTAINED_BATCHES_REQUIRED:
        raise ReviewRejected(
            f"preflight requires {SUSTAINED_BATCHES_REQUIRED}/{SUSTAINED_BATCHES_REQUIRED} complete valid batches"
        )
    expected_kind = PREFLIGHT_ALLOWED_OUTCOMES.get(fields["abstention_class"])
    if expected_kind is None or fields["decision_kind"] != expected_kind:
        raise ReviewRejected("preflight decision/abstention class is not an allowed outcome")
    if fields["risk_exercised"].lower() != "true":
        raise ReviewRejected("preflight risk/OMS diagnostic was not exercised")
    if not fields["frame_digest"] or not fields["decision_digest"]:
        raise ReviewRejected("preflight frame/decision digests are missing")
    executed = _parse_utc(fields["executed_utc"], label="executed_utc")
    executed_ns = int(executed.timestamp() * 1_000_000_000)
    if fields["session_date"] != market_date(executed_ns).isoformat():
        raise ReviewRejected("preflight session_date does not match the execution market date")
    return PreflightReport(
        git_head=fields["git_head"],
        scope=fields["scope"],
        session_id=fields["session_id"],
        load_ok=True,
        health_ok=True,
        executed_utc=executed,
        path=str(path),
        shortlist_digest=fields["shortlist_digest"],
        inputs_digest=fields["inputs_digest"],
        attestation_digest=attestation,
        entitlement_digest=attestation,
        tree_clean=True,
        config_digest=fields["config_digest"],
        pipeline_ok=True,
        completed_contracts=completed,
        abstention_class=fields["abstention_class"],
        decision_kind=fields["decision_kind"],
        session_date=fields["session_date"],
        expiry=fields["expiry"],
        frame_digest=fields["frame_digest"],
        decision_digest=fields["decision_digest"],
        sustained_valid_batches=sustained,
        risk_exercised=True,
    )
