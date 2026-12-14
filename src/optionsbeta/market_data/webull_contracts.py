"""Verified Webull SDK 3.1.3 option-contract request boundary.

Static fields follow the public option-contract-list response schema.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

CONTRACTS_PATH = "/trading/instruments/options/contracts/list"
SDK_VERSION = "3.1.3"
SDK_WHEEL_SHA256 = "87ff2af8a7d4a39ae40bde40931a7a37a1bb5367653743ea1572bd79052cbd7b"


@dataclass(frozen=True, slots=True)
class ContractRequest:
    underlying_symbols: str
    pagination_key: str | None = None

    def params(self) -> Mapping[str, str]:
        if (
            not self.underlying_symbols
            or self.underlying_symbols.strip() != self.underlying_symbols
        ):
            raise ValueError("underlying symbols required")
        result = {"category": "US_OPTION", "underlying_symbols": self.underlying_symbols}
        if self.pagination_key:
            result["pagination_key"] = self.pagination_key
        return result


@dataclass(frozen=True, slots=True)
class Terms:
    """Additional independently verified values keyed by contract ID."""

    expiration_ns: int
    tick_size: Decimal
    underlying_id: str


def documented_row(row: object, terms: Mapping[str, Terms]) -> dict:
    """Translate only standard, fully supported USD equity and ETF contracts."""
    if not isinstance(row, dict):
        raise ValueError("expected a contract")
    key, stock = row["instrument_id"], row["underlying_symbol"]
    extra = terms[key]
    expiry = date.fromisoformat(row["expiration_date"])
    local = datetime.fromtimestamp(extra.expiration_ns // 10**9, ZoneInfo("America/New_York"))
    right = row["option_type"]
    if (
        not extra.underlying_id
        or row["underlying_instrument_id"] != extra.underlying_id
        or row["status"] != "LISTING"
        or row["tradable_status"] != "OC"
        or row["def_type"] != "STANDARD"
        or row["currency"] != "USD"
        or row["root_symbol"] != stock
        or row["multiplier"] != "100"
        or row["underlying_type"] not in (f"EQUITY_{right}_OPTION", f"ETF_{right}_OPTION")
        or local.date() != expiry
        or row["settlement_method"] != "PHYSICAL"
        or row["style"] != "AMERICAN"
        or not isinstance(row["strike_price"], str)
    ):
        raise ValueError("ambiguous terms")
    if right not in ("CALL", "PUT") or not re.fullmatch(
        r"[0-9]{1,5}(?:\.[0-9]{1,9})?", row["strike_price"]
    ):
        raise ValueError("invalid contract economics")
    mills = Decimal(row["strike_price"]) * 1000
    expected = f"{stock}{expiry:%y%m%d}{right[0]}{int(mills):08d}"
    if mills != int(mills) or row["symbol"] != expected:
        raise ValueError("OCC identity mismatch")
    legs = row["deliverables"]
    if not isinstance(legs, list) or len(legs) != 1:
        raise ValueError("ambiguous deliverable")
    leg = legs[0]
    if (
        leg["asset_type"] != "EQUITY"
        or leg["symbol"] != stock
        or leg["instrument_id"] != extra.underlying_id
        or leg["amount"] != "100"
        or leg["allocation_percentage"] != "100"
        or leg["settlement_type"] != "T_1"
        or leg["settlement_method"] != "PHYSICAL"
        or leg["settlement_status"] != "REGULAR"
    ):
        raise ValueError("unsupported deliverable")
    return dict(
        instrument_id=key,
        option_symbol=row["symbol"],
        underlying=stock,
        expiration_timestamp_ns=extra.expiration_ns,
        strike=row["strike_price"],
        right=right,
        exercise_style=row["style"],
        settlement_type=row["settlement_method"],
        contract_multiplier=100,
        tick_size=extra.tick_size,
        tradable=True,
        deliverable=f"100 shares {stock}",
    )
