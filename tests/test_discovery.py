"""Synthetic internal pages. No Webull response schema is implied."""
import asyncio
from decimal import Decimal

import pytest

from conftest import contract
from optionsbeta.config import UniverseConfig
from optionsbeta.market_data.discovery import Discovery
from optionsbeta.market_data.sdk import ProviderError

NOW = 1_797_260_400_000_000_000
CONFIG = UniverseConfig(tickers=("SIM",))


def page(*rows, token=None, terminal=True):
    return dict(synthetic=True, rows=list(rows), terminal=terminal, token=token)


def refresh(*pages, config=CONFIG, synthetic=True, **kwargs):
    pending = iter(pages)
    async def fetch(request):
        return next(pending)
    return asyncio.run(Discovery(config, fetch, synthetic=synthetic, **kwargs).refresh(NOW))


def test_multiple_tickers_pagination_dedupe_and_reserved_position():
    c = contract()
    far = contract("FAR", "id2", strike="130")
    other = contract("OTHER", "id3", "XYZ")
    requests = []
    async def fetch(request):
        requests.append(request)
        if request.underlying_symbols == "XYZ":
            return page(other.model_dump())
        if request.pagination_key:
            return page(c.model_dump(), far.model_dump())
        return page(c.model_dump(), terminal=False, token="more")
    config = UniverseConfig(tickers=("SIM", "XYZ"))
    result = asyncio.run(Discovery(config, fetch, synthetic=True).refresh(NOW))
    assert result.synthetic and result.pages == 3 and result.duplicates == 1
    assert [r.pagination_key for r in requests] == [None, "more", None]
    spots = {"SIM": Decimal(101), "XYZ": Decimal(90)}
    assert result.shortlist(spots, 2) == (c, other)
    assert result.shortlist(spots, 2, "id2") == (far, c)
    with pytest.raises(ProviderError):
        result.shortlist(spots, 1, "unknown")


@pytest.mark.parametrize("change", [
    dict(contract_multiplier=None), dict(contract_multiplier=10), dict(tradable="true"),
    dict(tradable=False), dict(exercise_style="EUROPEAN"), dict(settlement_type="CASH"),
    dict(deliverable="adjusted"), dict(tick_size=None), dict(strike=0), dict(right="BOTH"),
    dict(expiration_timestamp_ns=NOW), dict(expiration_timestamp_ns=NOW+40*86400*10**9),
    dict(instrument_id=" "), dict(option_symbol="x,y"), dict(unknown=True)])
def test_unknown_or_unsupported_terms_excluded(change):
    result = refresh(page(contract().model_dump() | change))
    assert result.rejected == 1 and not result.contracts


def test_incomplete_conflicting_or_unverified_chain_never_published():
    row = contract().model_dump()
    more = page(row, terminal=False, token="more")
    for pages in [(more, more), (page(row, terminal=False),), (page(row, token="next"),),
                  (page(row, dict(row, strike="200")),), (page(row, dict(row, instrument_id="x")),),
                  (page(dict(row, underlying="XYZ")),), ({"rows": []},)]:
        with pytest.raises(ProviderError, match="malformed"):
            refresh(*pages)
    with pytest.raises(ProviderError, match="unsupported"):
        refresh(page(row), synthetic=False)
    with pytest.raises(ProviderError, match="overload"):
        refresh(more, max_pages=1)
    with pytest.raises(ProviderError, match="overload"):
        refresh(page(row, row), max_records=1)
