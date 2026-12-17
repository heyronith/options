"""No-market-data-retention evaluation. Attestation is not G1 evidence."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

RETENTION_NO_MARKET_DATA = "no_market_data_retention"
RETENTION_PERSISTENT = "persistent_collection"
ALLOWED_RETENTION_MODES = frozenset({RETENTION_NO_MARKET_DATA, RETENTION_PERSISTENT})
ATTESTATION_MARKER = "OPTIONSBETA_OWNER_ATTESTATION"


class RetentionRejected(ValueError):
    """Retention mode or operational-record policy is incomplete."""


@dataclass(frozen=True, slots=True)
class OwnerAttestation:
    path: str
    statement: str
    recorded_as: str = "owner_attestation_not_g1"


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


def retention_mode_from_env() -> str:
    value = os.environ.get("OPTIONSBETA_RETENTION_MODE", RETENTION_NO_MARKET_DATA).strip()
    if value not in ALLOWED_RETENTION_MODES:
        raise RetentionRejected("unknown retention mode")
    return value


def attestation_path_from_env() -> str:
    return os.environ.get("OPTIONSBETA_OWNER_ATTESTATION_PATH", "").strip()


def load_owner_attestation(path: str | Path | None) -> OwnerAttestation | None:
    if path is None or str(path).strip() == "":
        return None
    attestation_path = Path(path)
    if not attestation_path.is_file():
        return None
    text = attestation_path.read_text(encoding="utf-8")
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if ATTESTATION_MARKER not in lines:
        raise RetentionRejected("owner attestation marker is missing")
    statement = ""
    for line in lines:
        if line.startswith("owner_statement:"):
            statement = line.split(":", 1)[1].strip()
    if not statement:
        raise RetentionRejected("owner attestation statement is missing")
    return OwnerAttestation(path=str(attestation_path), statement=statement)


def _local_entitlement_metadata() -> tuple[bool, tuple[str, ...]]:
    candidates = (
        Path(".local/webull_entitlement.json"),
        Path(".local/account_entitlement.json"),
        Path("data/webull_entitlement.json"),
    )
    found = tuple(str(path) for path in candidates if path.is_file())
    return bool(found), found


def evaluate_permissions(
    *,
    retention_mode: str | None = None,
    g1_ok: bool = False,
    attestation_path: str | None = None,
) -> PermissionEvaluation:
    mode = retention_mode if retention_mode is not None else retention_mode_from_env()
    if mode not in ALLOWED_RETENTION_MODES:
        raise RetentionRejected("unknown retention mode")
    attestation = load_owner_attestation(
        attestation_path if attestation_path is not None else attestation_path_from_env() or None
    )
    metadata_found, inspected = _local_entitlement_metadata()
    # Authenticated account/entitlement reads are not authorized in this engineering pass.
    # Local machine-readable entitlement metadata was not present. Owner attestation is
    # recorded as attestation only and does not establish processing or retention rights.
    limitation = (
        "transient processing permission and minimum durable operational-record permission "
        "are not independently established: authenticated Webull account/entitlement metadata "
        "was not read because authenticated access is unauthorized in this engineering pass, "
        "and no local machine-readable entitlement or account-permission record was found"
    )
    if attestation is not None:
        limitation += "; owner attestation is recorded as attestation, not accepted G1 evidence"
    if mode == RETENTION_PERSISTENT and not g1_ok:
        limitation += "; persistent collection remains gated by independently accepted G1 evidence"
    if mode == RETENTION_NO_MARKET_DATA:
        limitation += "; no-retention mode does not by itself authorize ephemeral use or operational retention"
    if metadata_found:
        limitation += "; found local files were not treated as verified permissions without validated fields"
    return PermissionEvaluation(
        retention_mode=mode,
        g1_persistence_unlocked=g1_ok,
        transient_processing_established=False,
        operational_records_established=False,
        entitlement_metadata_found=metadata_found,
        attestation=attestation,
        limitation=limitation,
        inspected_paths=inspected,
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
