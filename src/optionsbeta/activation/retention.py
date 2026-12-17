"""No-market-data-retention evaluation. Attestation is not G1 evidence."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from optionsbeta.activation.entitlement import (
    EntitlementMetadataReport,
    EntitlementProbeRejected,
    entitlement_report_path_from_env,
    parse_entitlement_metadata,
)
from optionsbeta.activation.review import current_git_head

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
    entitlement: EntitlementMetadataReport | None = None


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


def _candidate_entitlement_paths() -> tuple[Path, ...]:
    configured = entitlement_report_path_from_env()
    paths = []
    if configured:
        paths.append(Path(configured))
    paths.extend(
        (
            Path(".local/webull_entitlement.json"),
            Path(".local/account_entitlement.json"),
            Path("data/webull_entitlement.json"),
        )
    )
    return tuple(paths)


def load_validated_entitlement(
    *,
    path: str | Path | None = None,
    git_head: str | None = None,
) -> EntitlementMetadataReport | None:
    head = git_head if git_head is not None else current_git_head()
    candidates: list[Path] = []
    if path is not None and str(path).strip():
        candidates.append(Path(path))
    else:
        candidates.extend(_candidate_entitlement_paths())
    last_error: str | None = None
    for candidate in candidates:
        if not candidate.is_file():
            continue
        try:
            return parse_entitlement_metadata(candidate, git_head=head or None)
        except EntitlementProbeRejected as exc:
            last_error = str(exc)
            continue
    if last_error:
        raise RetentionRejected(last_error)
    return None


def evaluate_permissions(
    *,
    retention_mode: str | None = None,
    g1_ok: bool = False,
    attestation_path: str | None = None,
    entitlement_path: str | Path | None = None,
    git_head: str | None = None,
    entitlement: EntitlementMetadataReport | None = None,
) -> PermissionEvaluation:
    mode = retention_mode if retention_mode is not None else retention_mode_from_env()
    if mode not in ALLOWED_RETENTION_MODES:
        raise RetentionRejected("unknown retention mode")
    attestation = load_owner_attestation(
        attestation_path if attestation_path is not None else attestation_path_from_env() or None
    )
    inspected = tuple(str(path) for path in _candidate_entitlement_paths() if path.is_file())
    report = entitlement
    if report is None:
        try:
            report = load_validated_entitlement(path=entitlement_path, git_head=git_head)
        except RetentionRejected:
            report = None
    processing = bool(report is not None and report.processing_granted)
    operational = bool(report is not None and report.operational_retention_granted)
    # Owner attestation is never treated as a processing or retention grant.
    if attestation is not None and report is not None and report.source == "owner_attestation_not_g1":
        processing = False
        operational = False
    limitation_parts: list[str] = []
    if report is None:
        limitation_parts.append(
            "transient processing permission and minimum durable operational-record permission "
            "are not independently established: no validated entitlement metadata report was found"
        )
    elif report.provider_fields_unavailable:
        limitation_parts.append(
            "Webull OpenAPI metadata probe exposed no fields that establish non-display "
            "processing permission or minimum durable operational-record permission"
        )
    else:
        if not processing:
            limitation_parts.append(
                f"non-display processing permission is {report.non_display_processing} "
                f"from {report.source}"
            )
        if not operational:
            limitation_parts.append(
                f"minimum durable operational-record permission is {report.operational_record_retention} "
                f"from {report.source}"
            )
    if attestation is not None:
        limitation_parts.append("owner attestation is recorded as attestation, not accepted G1 evidence")
    if mode == RETENTION_PERSISTENT and not g1_ok:
        limitation_parts.append("persistent collection remains gated by independently accepted G1 evidence")
    if mode == RETENTION_NO_MARKET_DATA and (not processing or not operational):
        limitation_parts.append(
            "no-retention mode does not by itself authorize ephemeral use or operational retention"
        )
    if inspected and report is None:
        limitation_parts.append(
            "found local entitlement files were not treated as verified permissions without validated fields"
        )
    limitation = "; ".join(dict.fromkeys(limitation_parts)) if limitation_parts else "permissions established"
    return PermissionEvaluation(
        retention_mode=mode,
        g1_persistence_unlocked=g1_ok,
        transient_processing_established=processing,
        operational_records_established=operational,
        entitlement_metadata_found=report is not None or bool(inspected),
        attestation=attestation,
        limitation=limitation,
        inspected_paths=inspected if report is None else (report.path,),
        entitlement=report,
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
