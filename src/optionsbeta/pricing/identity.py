"""Immutable pricing identity. Theoretical marks remain non-executable."""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal

from optionsbeta.core.schemas import OptionContract
from optionsbeta.intelligence.forecast_types import InferencePolicy
from optionsbeta.pricing.types import DividendEvent, ObservedPricingInputs


def _dump(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _digest(payload: object) -> str:
    return hashlib.sha256(_dump(payload).encode("utf-8")).hexdigest()


def contract_terms_digest(contract: OptionContract) -> str:
    terms = None if contract.equity_terms is None else contract.equity_terms.model_dump(mode="json")
    return _digest(
        {
            "instrument_id": contract.instrument_id,
            "option_symbol": contract.option_symbol,
            "underlying": contract.underlying,
            "strike": str(contract.strike),
            "expiration_timestamp_ns": contract.expiration_timestamp_ns,
            "decision_end_ns": contract.decision_end_ns,
            "right": contract.right.value,
            "exercise_style": None if contract.exercise_style is None else contract.exercise_style.value,
            "settlement_type": None if contract.settlement_type is None else contract.settlement_type.value,
            "contract_multiplier": contract.contract_multiplier,
            "equity_terms": terms,
        }
    )


def pricing_input_identity(
    *,
    request_id: str,
    request_digest: str,
    contract: OptionContract,
    observed: ObservedPricingInputs,
    risk_free_rate: Decimal,
    rate_assumption_version: str,
    dividend_assumption: str,
    dividend_schedule_kind: str,
    dividend_yield: Decimal | None,
    dividend_schedule: tuple[DividendEvent, ...],
    dividend_assumption_version: str,
    engine_steps: int,
    inference_policy: InferencePolicy,
    max_path_length: int,
    engine_preference: str,
) -> str:
    return _digest(
        {
            "request_id": request_id,
            "request_digest": request_digest,
            "contract_terms": contract_terms_digest(contract),
            "observed": observed.model_dump(mode="json"),
            "risk_free_rate": str(risk_free_rate),
            "rate_assumption_version": rate_assumption_version,
            "dividend_assumption": dividend_assumption,
            "dividend_schedule_kind": dividend_schedule_kind,
            "dividend_yield": None if dividend_yield is None else str(dividend_yield),
            "dividend_schedule": [item.model_dump(mode="json") for item in dividend_schedule],
            "dividend_assumption_version": dividend_assumption_version,
            "engine_steps": engine_steps,
            "inference_policy": inference_policy.value,
            "max_path_length": max_path_length,
            "engine_preference": engine_preference,
        }
    )


def pricing_batch_id(input_identity: str) -> str:
    return hashlib.sha256(input_identity.encode("utf-8")).hexdigest()
