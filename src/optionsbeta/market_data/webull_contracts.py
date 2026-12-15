"""Verified Webull SDK 3.1.3 option-contract request boundary.

Static fields follow the public option-contract-list response schema.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from optionsbeta.core.schemas import EquityTerms

from .sessions import instant, regular_session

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


# Deliverable clearing codes are separate from the contract's PHYSICAL/CASH field.
# Only documented equity codes for the single standard equity leg are handled.
EQUITY_CLEARING = ("BTOB", "PHYSICAL", "CCC", "PHYS")
RULE_REVISION = "AAPL-20261218-OCC-I-ISE3-C1-20261214"
EXPIRY = date(2026, 12, 18)


def resolve_equity(row: dict, now_ns: int) -> EquityTerms:
    """Narrow dated product coverage. See PROGRESS.md for the source register."""
    session = regular_session(EXPIRY)
    effective = instant(date(2026, 12, 14), 0)
    if (
        not session
        or not effective <= now_ns < session.close_ns
        or row["underlying_symbol"] != "AAPL"
        or row["expiration_date"] != EXPIRY.isoformat()
        or row["expired_cycle"] != "MONTHLY"
        or row["ppind"] is not True
        or row["underlying_type"] not in ("EQUITY_CALL_OPTION", "EQUITY_PUT_OPTION")
    ):
        raise ValueError("outside reviewed equity scope")
    legs = row["deliverables"]
    if (
        not isinstance(legs, list)
        or len(legs) != 1
        or not isinstance(legs[0], dict)
        or legs[0].get("settlement_method") not in EQUITY_CLEARING
    ):
        raise ValueError("unsupported equity clearing")
    return EquityTerms(
        clearing_method=legs[0]["settlement_method"],
        source_revision=RULE_REVISION,
        underlying_id=row["underlying_instrument_id"],
        effective_ns=effective,
        last_regular_ns=session.close_ns,
        last_curb_ns=session.close_ns + 15 * 60 * 10**9,
        expiration_ns=instant(EXPIRY, 23, 59),
        low_tick="0.01",
        high_tick="0.05",
        threshold="3",
    )


def hundred(value: object) -> bool:
    return isinstance(value, str) and bool(re.fullmatch(r"100(?:\.0+)?", value))


def documented_row(row: object, now_ns: int) -> dict:
    """Translate only standard, fully supported USD equity contracts."""
    if not isinstance(row, dict):
        raise ValueError("expected a contract")
    key, stock = row["instrument_id"], row["underlying_symbol"]
    extra = resolve_equity(row, now_ns)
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
        or not hundred(row["multiplier"])
        or row["underlying_type"] != f"EQUITY_{right}_OPTION"
        or local.date() != expiry
        or row["settlement_method"] != "PHYSICAL"
        or row["style"] != "AMERICAN"
    ):
        raise ValueError("ambiguous terms")
    # Compare against the independently encoded eight OCC strike digits.
    # A long decimal tail must never be rounded into agreement.
    if right not in ("CALL", "PUT"):
        raise ValueError("invalid option type")
    prefix = f"{stock}{expiry:%y%m%d}{right[0]}"
    symbol = row["symbol"]
    if not isinstance(symbol, str) or not re.fullmatch(re.escape(prefix) + r"[0-9]{8}", symbol):
        raise ValueError("OCC identity mismatch")
    price = row["strike_price"]
    if isinstance(price, str):
        if not re.fullmatch(r"[0-9]{1,16}(?:[.][0-9]{1,48})?", price):
            raise ValueError("invalid strike string")
        price = Decimal(price)
    elif type(price) is int:
        price = Decimal(price)
    if (
        not isinstance(price, Decimal)
        or not price.is_finite()
        or price <= 0
        or price != Decimal(symbol[-8:]).scaleb(-3)
    ):
        raise ValueError("OCC strike mismatch")
    legs = row["deliverables"]
    if not isinstance(legs, list) or len(legs) != 1:
        raise ValueError("ambiguous deliverable")
    leg = legs[0]
    if (
        leg["asset_type"] != "EQUITY"
        or leg["symbol"] != stock
        or leg["instrument_id"] != extra.underlying_id
        or not hundred(leg["amount"])
        or not hundred(leg["allocation_percentage"])
        or leg["settlement_type"] != "T_1"
        or leg["settlement_status"] != "REGULAR"
    ):
        raise ValueError("unsupported deliverable")
    return dict(
        instrument_id=key,
        option_symbol=row["symbol"],
        underlying=stock,
        expiration_timestamp_ns=extra.expiration_ns,
        strike=price,
        right=right,
        exercise_style=row["style"],
        settlement_type=row["settlement_method"],
        contract_multiplier=100,
        tick_size=None,
        equity_terms=extra,
        tradable=True,
        deliverable=f"100 shares {stock}",
    )
