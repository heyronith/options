"""No-market-data-retention evaluation.

Owner attestation under policy amendment 7818703537 is the internal
authorization basis for narrow no-retention paper/preflight. It is not G1
evidence and is not independent verification of Webull terms.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from optionsbeta.activation.scope import DATED_SCOPE_ID

RETENTION_NO_MARKET_DATA = "no_market_data_retention"
RETENTION_PERSISTENT = "persistent_collection"
ALLOWED_RETENTION_MODES = frozenset({RETENTION_NO_MARKET_DATA, RETENTION_PERSISTENT})
ATTESTATION_MARKER = "OPTIONSBETA_OWNER_ATTESTATION"
POLICY_AMENDMENT_ID = "7818703537"
AUTHORIZATION_BASIS = "owner_confirmed_webull_licensing_processing_retention"
RECORDED_AS = "owner_attestation_internal_authorization_not_independent_verification"


class RetentionRejected(ValueError):
    """Retention mode or operational-record policy is incomplete."""


@dataclass(frozen=True, slots=True)
class OwnerAttestation:
    path: str
    statement: str
    policy_amendment: str
    mode: str
    scope: str
    authorization_basis: str
    expires_utc: datetime
    recorded_as: str = RECORDED_AS


@dataclass(frozen=True, slots=True)
class PermissionEvaluation:
    retention_mode: str
    g1_persistence_unlocked: bool
    transient_processing_established: bool
    operational_records_established: bool
    entitlement_metadata_found: bool
    attestation: OwnerAttestation | None
    limitation: str
    inspected_paths: tuple[str, ...]
    authorization_basis: str | None = None


def retention_mode_from_env() -> str:
    value = os.environ.get("OPTIONSBETA_RETENTION_MODE", RETENTION_NO_MARKET_DATA).strip()
    if value not in ALLOWED_RETENTION_MODES:
        raise RetentionRejected("unknown retention mode")
    return value


def attestation_path_from_env() -> str:
    value = os.environ.get("OPTIONSBETA_OWNER_ATTESTATION_PATH", "").strip()
    if value:
        return value
    default = Path(".local/owner_attestation.txt")
    return str(default) if default.is_file() else ""


def _parse_utc(value: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise RetentionRejected("owner attestation expires_utc must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def load_owner_attestation(
    path: str | Path | None,
    *,
    now_utc: datetime | None = None,
) -> OwnerAttestation | None:
    if path is None or str(path).strip() == "":
        return None
    attestation_path = Path(path)
    if not attestation_path.is_file():
        return None
    text = attestation_path.read_text(encoding="utf-8")
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if ATTESTATION_MARKER not in lines:
        raise RetentionRejected("owner attestation marker is missing")
    fields: dict[str, str] = {}
    for line in lines:
        if line == ATTESTATION_MARKER or line.startswith("#"):
            continue
        if ":" not in line:
            raise RetentionRejected("owner attestation line is malformed")
        key, value = line.split(":", 1)
        key = key.strip().lower()
        value = value.strip()
        if not key or not value:
            raise RetentionRejected("owner attestation field is empty")
        if key in fields:
            raise RetentionRejected(f"duplicate owner attestation field {key}")
        fields[key] = value
    required = (
        "owner_statement",
        "policy_amendment",
        "mode",
        "scope",
        "authorization_basis",
        "expires_utc",
    )
    missing = [name for name in required if name not in fields]
    if missing:
        raise RetentionRejected("owner attestation is incomplete for policy amendment 7818703537")
    if fields["policy_amendment"] != POLICY_AMENDMENT_ID:
        raise RetentionRejected("owner attestation policy amendment mismatch")
    if fields["mode"] != RETENTION_NO_MARKET_DATA:
        raise RetentionRejected("owner attestation mode is outside no-market-data-retention")
    if fields["scope"] != DATED_SCOPE_ID:
        raise RetentionRejected("owner attestation scope mismatch")
    if fields["authorization_basis"] != AUTHORIZATION_BASIS:
        raise RetentionRejected("owner attestation authorization_basis is not admitted")
    expires = _parse_utc(fields["expires_utc"])
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    else:
        now = now.astimezone(timezone.utc)
    if now >= expires:
        raise RetentionRejected("owner attestation is expired")
    return OwnerAttestation(
        path=str(attestation_path),
        statement=fields["owner_statement"],
        policy_amendment=fields["policy_amendment"],
        mode=fields["mode"],
        scope=fields["scope"],
        authorization_basis=fields["authorization_basis"],
        expires_utc=expires,
        recorded_as=RECORDED_AS,
    )


def evaluate_permissions(
    *,
    retention_mode: str | None = None,
    g1_ok: bool = False,
    attestation_path: str | None = None,
    git_head: str | None = None,
) -> PermissionEvaluation:
    _ = git_head
    mode = retention_mode if retention_mode is not None else retention_mode_from_env()
    if mode not in ALLOWED_RETENTION_MODES:
        raise RetentionRejected("unknown retention mode")
    attestation = load_owner_attestation(
        attestation_path if attestation_path is not None else attestation_path_from_env() or None
    )
    processing = False
    operational = False
    authorization_basis: str | None = None
    limitation_parts: list[str] = []
    if mode == RETENTION_NO_MARKET_DATA:
        if attestation is None:
            limitation_parts.append(
                "no-market-data-retention paper/preflight requires owner attestation under "
                f"policy amendment {POLICY_AMENDMENT_ID}; this is internal authorization, "
                "not independent verification of Webull terms and not G1 evidence"
            )
        else:
            processing = True
            operational = True
            authorization_basis = attestation.authorization_basis
    if mode == RETENTION_PERSISTENT and not g1_ok:
        processing = False
        operational = False
        limitation_parts.append("persistent collection remains gated by independently accepted G1 evidence")
    if attestation is not None:
        limitation_parts.append(
            "owner attestation is recorded as internal authorization under amendment "
            f"{POLICY_AMENDMENT_ID}, not independent verification and not accepted G1 evidence"
        )
    if mode == RETENTION_NO_MARKET_DATA:
        limitation_parts.append(
            "G1 remains locked; no quote/bar/forecast-series persistence, raw market logs, or R2"
        )
    limitation = "; ".join(dict.fromkeys(limitation_parts)) if limitation_parts else "permissions established"
    return PermissionEvaluation(
        retention_mode=mode,
        g1_persistence_unlocked=g1_ok,
        transient_processing_established=processing,
        operational_records_established=operational,
        entitlement_metadata_found=False,
        attestation=attestation,
        limitation=limitation,
        inspected_paths=() if attestation is None else (attestation.path,),
        authorization_basis=authorization_basis,
    )


def genuine_execution_permitted(evaluation: PermissionEvaluation) -> bool:
    return (
        evaluation.transient_processing_established
        and evaluation.operational_records_established
        and (
            evaluation.retention_mode == RETENTION_NO_MARKET_DATA
            or evaluation.g1_persistence_unlocked
        )
    )
