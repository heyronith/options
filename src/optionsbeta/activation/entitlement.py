"""Metadata-only Webull entitlement probe. No quotes, OMS, or market persistence."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

ENTITLEMENT_PROBE_MODE = "entitlement_metadata"
ENTITLEMENT_REPORT_MARKER = "OPTIONSBETA_ENTITLEMENT_METADATA_REPORT"
ALLOWED_PRODUCT_HINTS = frozenset(
    {
        "OPRA Real-Time Non-Display",
        "Nasdaq Basic Non-Display",
        "unknown",
        "unavailable",
    }
)


class EntitlementProbeRejected(ValueError):
    """Entitlement metadata probe refused or incomplete."""


@dataclass(frozen=True, slots=True)
class EntitlementMetadataReport:
    """Validated entitlement/account metadata. Not G1 evidence."""

    path: str
    source: str
    captured_utc: datetime
    account_environment: str
    products: tuple[str, ...]
    feeds: tuple[str, ...]
    feed_entitlement: str
    non_display_processing: str
    operational_record_retention: str
    market_data_persistence: str
    fields_available: tuple[str, ...]
    fields_unavailable: tuple[str, ...]
    probe_kind: str
    session_id: str
    git_head: str

    @property
    def processing_granted(self) -> bool:
        return self.non_display_processing == "granted"

    @property
    def operational_retention_granted(self) -> bool:
        return self.operational_record_retention == "granted"

    @property
    def provider_fields_unavailable(self) -> bool:
        return (
            self.non_display_processing == "unavailable"
            and self.operational_record_retention == "unavailable"
        )


def entitlement_report_path_from_env() -> str:
    return os.environ.get("OPTIONSBETA_ENTITLEMENT_METADATA_PATH", "").strip()


def _parse_utc(value: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise EntitlementProbeRejected("entitlement captured_utc must include a UTC offset")
    return parsed.astimezone(timezone.utc)


def _tri_state(value: object, *, field: str) -> str:
    if value is True or value == "granted":
        return "granted"
    if value is False or value == "denied":
        return "denied"
    if value in {None, "unknown", "unavailable"}:
        text = "unavailable" if value == "unavailable" else ("unavailable" if value is None else str(value))
        if text not in {"unknown", "unavailable"}:
            raise EntitlementProbeRejected(f"entitlement field {field} is invalid")
        return text
    raise EntitlementProbeRejected(f"entitlement field {field} is invalid")


def _string_tuple(value: object, *, field: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if not isinstance(value, (list, tuple)):
        raise EntitlementProbeRejected(f"entitlement field {field} must be a list")
    rows: list[str] = []
    for item in value:
        text = str(item).strip()
        if not text:
            raise EntitlementProbeRejected(f"entitlement field {field} contains an empty value")
        rows.append(text)
    return tuple(rows)


def parse_entitlement_metadata(path: str | Path | None, *, git_head: str | None = None) -> EntitlementMetadataReport:
    if path is None or str(path).strip() == "":
        raise EntitlementProbeRejected("entitlement metadata path is missing")
    report_path = Path(path)
    if not report_path.is_file():
        raise EntitlementProbeRejected("entitlement metadata file is missing")
    try:
        body = json.loads(report_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise EntitlementProbeRejected("entitlement metadata is not valid JSON") from exc
    if not isinstance(body, Mapping):
        raise EntitlementProbeRejected("entitlement metadata root must be an object")
    if body.get("marker") != ENTITLEMENT_REPORT_MARKER and body.get("probe_kind") != "metadata_only":
        raise EntitlementProbeRejected("entitlement metadata marker or probe_kind is missing")
    required = (
        "source",
        "captured_utc",
        "account_environment",
        "feed_entitlement",
        "non_display_processing",
        "operational_record_retention",
        "market_data_persistence",
        "probe_kind",
        "session_id",
        "git_head",
    )
    missing = [name for name in required if name not in body]
    if missing:
        raise EntitlementProbeRejected("entitlement metadata is incomplete")
    if str(body["probe_kind"]) != "metadata_only":
        raise EntitlementProbeRejected("entitlement probe_kind must be metadata_only")
    if str(body["source"]) not in {
        "webull_openapi_metadata_probe",
        "local_validated_account_metadata",
        "owner_attestation_not_g1",
    }:
        raise EntitlementProbeRejected("entitlement metadata source is not admitted")
    if git_head and str(body["git_head"]) != git_head:
        raise EntitlementProbeRejected("entitlement metadata git head does not match the current SHA")
    products = _string_tuple(body.get("products"), field="products")
    feeds = _string_tuple(body.get("feeds"), field="feeds")
    available = _string_tuple(body.get("fields_available"), field="fields_available")
    unavailable = _string_tuple(body.get("fields_unavailable"), field="fields_unavailable")
    persistence = _tri_state(body["market_data_persistence"], field="market_data_persistence")
    if persistence == "granted":
        raise EntitlementProbeRejected("market-data persistence grant requires independently accepted G1 evidence")
    return EntitlementMetadataReport(
        path=str(report_path),
        source=str(body["source"]),
        captured_utc=_parse_utc(str(body["captured_utc"])),
        account_environment=str(body["account_environment"]),
        products=products,
        feeds=feeds,
        feed_entitlement=str(body["feed_entitlement"]),
        non_display_processing=_tri_state(body["non_display_processing"], field="non_display_processing"),
        operational_record_retention=_tri_state(
            body["operational_record_retention"], field="operational_record_retention"
        ),
        market_data_persistence=persistence,
        fields_available=available,
        fields_unavailable=unavailable,
        probe_kind="metadata_only",
        session_id=str(body["session_id"]),
        git_head=str(body["git_head"]),
    )


def write_entitlement_metadata_report(path: Path, payload: Mapping[str, Any]) -> EntitlementMetadataReport:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = dict(payload)
    body["marker"] = ENTITLEMENT_REPORT_MARKER
    body["probe_kind"] = "metadata_only"
    path.write_text(json.dumps(body, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return parse_entitlement_metadata(path, git_head=str(body.get("git_head") or "") or None)


def run_metadata_only_probe(
    *,
    http_client: Any,
    session_id: str,
    git_head: str,
    environment: str,
    output_path: Path,
) -> EntitlementMetadataReport:
    """Authenticated metadata-only probe. Callers must not sample quotes or OMS."""

    async def _probe() -> dict[str, object]:
        available: list[str] = []
        unavailable: list[str] = [
            "non_display_processing_right",
            "operational_record_retention_right",
            "opra_product_grant",
            "nasdaq_basic_product_grant",
        ]
        token_check: bool | None = None
        try:
            token_check = await http_client.check_config()
            available.append("token_check_enabled")
        except Exception:
            unavailable.append("token_check_enabled")
        # Official OpenAPI surfaces used here do not expose non-display processing or
        # operational-retention rights. Record that gap precisely; do not invent terms.
        return {
            "source": "webull_openapi_metadata_probe",
            "captured_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "account_environment": environment,
            "products": ["unavailable"],
            "feeds": ["unavailable"],
            "feed_entitlement": "unavailable",
            "non_display_processing": "unavailable",
            "operational_record_retention": "unavailable",
            "market_data_persistence": "denied",
            "fields_available": available,
            "fields_unavailable": unavailable,
            "session_id": session_id,
            "git_head": git_head,
            "token_check_enabled": token_check,
            "limitation": (
                "Webull OpenAPI metadata probe exposed no fields that establish non-display "
                "processing permission or minimum durable operational-record permission"
            ),
        }

    import asyncio

    payload = asyncio.run(_probe())
    return write_entitlement_metadata_report(output_path, payload)
