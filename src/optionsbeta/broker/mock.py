"""Mock read-only broker backed only by an explicitly synthetic fixture."""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from optionsbeta.broker.base import ReadOnlyMarketDataBroker
from optionsbeta.core.schemas import DataQuality, OptionQuote


class MockFixtureError(ValueError):
    """The mock fixture is malformed or is not identified as simulated."""


class MockReadOnlyBroker(ReadOnlyMarketDataBroker):
    def __init__(self, fixture_path: str | Path) -> None:
        path = Path(fixture_path)
        try:
            document: Any = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise MockFixtureError(f"could not load mock fixture: {path}") from exc

        metadata = document.get("fixture_metadata") if isinstance(document, dict) else None
        if not isinstance(metadata, dict) or metadata.get("origin") != "synthetic" or metadata.get("simulated") is not True:
            raise MockFixtureError("mock fixtures must declare synthetic origin and simulated=true")

        try:
            snapshots = tuple(OptionQuote.model_validate(item) for item in document["snapshots"])
        except (KeyError, TypeError, ValueError) as exc:
            raise MockFixtureError("mock fixture snapshots failed schema validation") from None
        if any(item.data_quality is not DataQuality.SYNTHETIC for item in snapshots):
            raise MockFixtureError("every mock quote must be marked synthetic")
        if len({item.symbol for item in snapshots}) != len(snapshots):
            raise MockFixtureError("mock fixture option symbols must be unique")
        self._snapshots = snapshots

    async def get_option_snapshots(self, symbols: Sequence[str]) -> tuple[OptionQuote, ...]:
        requested = set(symbols)
        return tuple(item for item in self._snapshots if item.symbol in requested)
