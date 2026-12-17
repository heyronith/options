"""Verified fee, rate, and dividend inputs. Unknown values fail closed."""

from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from optionsbeta.config import PricingConfig
from optionsbeta.strategy.costs import VerifiedFeeSchedule


class InputsRejected(ValueError):
    """Verified activation inputs are missing or unlabeled."""


@dataclass(frozen=True, slots=True)
class VerifiedActivationInputs:
    fees: VerifiedFeeSchedule
    pricing: PricingConfig
    source_path: str


def inputs_path_from_env() -> str:
    value = os.environ.get("OPTIONSBETA_VERIFIED_INPUTS_PATH", "").strip()
    if value:
        return value
    default = Path(".local/verified_inputs.txt")
    return str(default) if default.is_file() else ""


def load_verified_inputs(path: str | Path | None) -> VerifiedActivationInputs:
    if path is None or str(path).strip() == "":
        raise InputsRejected("verified fee, rate, and dividend inputs are missing")
    inputs_path = Path(path)
    if not inputs_path.is_file():
        raise InputsRejected("verified inputs file is missing")
    fields: dict[str, str] = {}
    for line in inputs_path.read_text(encoding="utf-8").splitlines():
        item = line.strip()
        if not item or item.startswith("#"):
            continue
        if ":" not in item:
            raise InputsRejected("verified inputs line is malformed")
        key, value = item.split(":", 1)
        key = key.strip().lower()
        value = value.strip()
        if not key or not value:
            raise InputsRejected("verified inputs field is empty")
        if key in fields:
            raise InputsRejected(f"duplicate verified input {key}")
        fields[key] = value
    required = (
        "fee_version",
        "fee_per_contract_open",
        "fee_per_contract_close",
        "rate_assumption_version",
        "risk_free_rate",
        "dividend_assumption_version",
        "dividend_schedule_kind",
        "dividend_yield",
    )
    missing = [name for name in required if name not in fields]
    if missing:
        raise InputsRejected("verified inputs are incomplete")
    if fields["fee_version"].startswith("synthetic") or fields["fee_version"].startswith("gated-test"):
        raise InputsRejected("test or synthetic fee versions cannot enter a real paper session")
    if fields["rate_assumption_version"].startswith("synthetic") or fields["rate_assumption_version"].startswith("gated-test"):
        raise InputsRejected("test or synthetic rate versions cannot enter a real paper session")
    if fields["dividend_assumption_version"].startswith("synthetic") or fields["dividend_assumption_version"].startswith("gated-test"):
        raise InputsRejected("test or synthetic dividend versions cannot enter a real paper session")
    kind = fields["dividend_schedule_kind"]
    if kind not in {"continuous_yield", "discrete_schedule"}:
        raise InputsRejected("unknown dividend schedule fails closed")
    fees = VerifiedFeeSchedule(
        version=fields["fee_version"],
        per_contract_open=Decimal(fields["fee_per_contract_open"]),
        per_contract_close=Decimal(fields["fee_per_contract_close"]),
        synthetic=False,
    )
    pricing = PricingConfig(
        enabled=True,
        risk_free_rate=Decimal(fields["risk_free_rate"]),
        rate_assumption_version=fields["rate_assumption_version"],
        dividend_assumption="explicit_verified",
        dividend_schedule_kind=kind,
        dividend_yield=None if kind == "discrete_schedule" else Decimal(fields["dividend_yield"]),
        dividend_assumption_version=fields["dividend_assumption_version"],
    )
    return VerifiedActivationInputs(fees=fees, pricing=pricing, source_path=str(inputs_path))
