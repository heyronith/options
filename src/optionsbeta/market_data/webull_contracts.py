"""Verified Webull SDK 3.1.3 option-contract request boundary.

Response records deliberately remain opaque until their schema is verified.
"""

from collections.abc import Mapping
from dataclasses import dataclass

CONTRACTS_PATH = "/trading/instruments/options/contracts/list"
SDK_VERSION = "3.1.3"
SDK_WHEEL_SHA256 = "87ff2af8a7d4a39ae40bde40931a7a37a1bb5367653743ea1572bd79052cbd7b"


@dataclass(frozen=True, slots=True)
class ContractRequest:
    underlying_symbols: str
    pagination_key: str | None = None

    def params(self) -> Mapping[str, str]:
        if not self.underlying_symbols or self.underlying_symbols.strip() != self.underlying_symbols:
            raise ValueError("underlying symbols required")
        result = {"category": "US_OPTION", "underlying_symbols": self.underlying_symbols}
        if self.pagination_key:
            result["pagination_key"] = self.pagination_key
        return result
