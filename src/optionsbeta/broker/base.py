"""Narrow broker protocol for current read-only market-data work."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from optionsbeta.core.schemas import OptionQuote


class ReadOnlyMarketDataBroker(Protocol):
    async def get_option_snapshots(self, symbols: Sequence[str]) -> tuple[OptionQuote, ...]: ...
