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


@pytest.mark.parametrize(
    "change",
    [
        dict(contract_multiplier=None),
        dict(contract_multiplier=10),
        dict(tradable="true"),
        dict(tradable=False),
        dict(exercise_style="EUROPEAN"),
        dict(settlement_type="CASH"),
        dict(deliverable="adjusted"),
        dict(tick_size=None),
        dict(strike=0),
        dict(right="BOTH"),
        dict(expiration_timestamp_ns=NOW),
        dict(expiration_timestamp_ns=NOW + 40 * 86400 * 10**9),
        dict(instrument_id=" "),
        dict(option_symbol="x,y"),
        dict(unknown=True),
    ],
)
def test_unknown_or_unsupported_terms_excluded(change):
    result = refresh(page(contract().model_dump() | change))
    assert result.rejected == 1 and not result.contracts


def test_incomplete_conflicting_or_unverified_chain_never_published():
    row = contract().model_dump()
    more = page(row, terminal=False, token="more")
    for pages in [
        (more, more),
        (page(row, terminal=False),),
        (page(row, token="next"),),
        (page(row, dict(row, strike="200")),),
        (page(row, dict(row, instrument_id="x")),),
        (page(dict(row, underlying="XYZ")),),
        ({"rows": []},),
    ]:
        with pytest.raises(ProviderError, match="malformed"):
            refresh(*pages)
    with pytest.raises(ProviderError, match="malformed"):
        refresh(page(row), synthetic=False)
    with pytest.raises(ProviderError, match="overload"):
        refresh(more, max_pages=1)
    with pytest.raises(ProviderError, match="overload"):
        refresh(page(row, row), max_records=1)


def synthetic_row():
    return dict(
        instrument_id="id",
        symbol="AAPL261218C00001000",
        status="LISTING",
        tradable_status="OC",
        expiration_date="2026-12-18",
        expired_cycle="MONTHLY",
        ppind=True,
        root_symbol="AAPL",
        underlying_symbol="AAPL",
        underlying_instrument_id="stock",
        underlying_type="EQUITY_CALL_OPTION",
        option_type="CALL",
        style="AMERICAN",
        strike_price="1",
        multiplier="100",
        settlement_method="PHYSICAL",
        currency="USD",
        def_type="STANDARD",
        deliverables=[
            dict(
                asset_type="EQUITY",
                symbol="AAPL",
                instrument_id="stock",
                amount="100",
                allocation_percentage="100",
                settlement_type="T_1",
                settlement_method="PHYSICAL",
                settlement_status="REGULAR",
            )
        ],
    )


def test_dated_equity_terms_and_signed_price_bands():
    from datetime import date

    from optionsbeta.market_data.sessions import instant, regular_session
    from optionsbeta.market_data.webull_contracts import documented_row

    row = synthetic_row()
    config = UniverseConfig(tickers=("AAPL",))

    def check(change):
        return refresh({"data": [row | change]}, synthetic=False, config=config)

    (contract,) = check({}).contracts
    terms = contract.equity_terms
    expiry = date(2026, 12, 18)
    assert terms.last_regular_ns == contract.decision_end_ns == instant(expiry, 16)
    assert terms.last_curb_ns == instant(expiry, 16, 15)
    assert terms.expiration_ns == contract.expiration_timestamp_ns == instant(expiry, 23, 59)
    assert contract.tick_size is None
    assert terms.increment(Decimal("2.99")) == Decimal(".01")
    assert terms.increment(Decimal("3")) == Decimal(".05")
    assert terms.increment(Decimal("3.01")) == Decimal(".05")
    assert regular_session(date(2026, 12, 24)).close_ns == instant(date(2026, 12, 24), 13)
    for day in (date(2026, 12, 25), date(2026, 12, 26), date(2027, 1, 1), date(2028, 1, 3)):
        assert regular_session(day) is None
    assert regular_session(date(2027, 1, 4)) is not None
    # WEEKLY cycles are admitted under the 0–14 DTE rule when other terms match.
    assert check(dict(expired_cycle="WEEKLY")).rejected == 0
    for change in (
        dict(tradable_status="CO"),
        dict(ppind=False),
        dict(ppind="true"),
        dict(symbol="AAPL261218P00001000"),
        dict(settlement_method="CASH"),
        dict(underlying_instrument_id="wrong"),
        dict(deliverables=[dict(row["deliverables"][0], amount="99")]),
        dict(expiration_date="2026-12-24"),  # OCC symbol still Dec 18 → identity reject
        dict(root_symbol="AAPL1"),
        dict(multiplier="100.1"),
        dict(underlying_type="ETF_CALL_OPTION"),
        dict(expiration_date="2027-02-01"),  # outside 0–14 DTE from discovery now
    ):
        assert check(change).rejected == 1
    for code in ("CCC", "BTOB", "PHYSICAL", "PHYS", "CADF", "POST", "UNKNOWN", None):
        result = check(dict(deliverables=[dict(row["deliverables"][0], settlement_method=code)]))
        if code in ("CCC", "BTOB", "PHYSICAL", "PHYS"):
            assert result.contracts[0].equity_terms.clearing_method == code
        else:
            assert result.rejected == 1
    for price in ("0001.0000000000000000000", Decimal("1.00"), 1):
        assert check(dict(strike_price=price)).contracts == (contract,)
    for price in ("1.000000000000000000000000000000001", True, 1.0, "1.001", "1e0", "1.1", None):
        assert check(dict(strike_price=price)).rejected == 1
    # Past the expiry's last regular session (or contractual end) fails closed.
    for cutoff in (terms.last_regular_ns, terms.expiration_ns):
        with pytest.raises(ValueError):
            documented_row(row, cutoff)
