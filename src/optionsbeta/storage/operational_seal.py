"""Content-bound seals for typed operational journal payloads."""

from __future__ import annotations

from typing import Any

from optionsbeta.storage.rights import Provenance, RightsFence, content_seal


def operational_journal_material(
    *,
    kind: str,
    payload_json: str,
    provenance: Provenance,
) -> dict[str, Any]:
    return {
        "schema": "operational_journal_v1",
        "kind": kind,
        "payload_json": payload_json,
        "provenance": provenance.value,
    }


def operational_state_material(
    *,
    key: str,
    value: str,
    provenance: Provenance,
) -> dict[str, Any]:
    return {
        "schema": "operational_state_v1",
        "key": key,
        "value": value,
        "provenance": provenance.value,
    }


def register_operational_seal(fence: RightsFence, material: dict[str, Any]) -> str:
    provenance = material.get("provenance")
    if provenance not in {Provenance.TRUSTED_SYNTHETIC.value, Provenance.OPERATIONAL.value}:
        raise ValueError("operational seal requires trusted_synthetic or operational provenance")
    seal = content_seal(material)
    from optionsbeta.storage.root_lock import owner_holds

    owned = fence.catalog._owner_root is not None and owner_holds(fence.catalog._owner_root)
    fence.catalog.register(seal, persist=owned)
    return seal
