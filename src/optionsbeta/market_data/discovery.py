"""Bounded, atomic chain refresh. No inferred production response fields."""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from optionsbeta.config import UniverseConfig
from optionsbeta.core.schemas import OptionContract

from .sdk import Failure, ProviderError
from .state import identity, standard
from .webull_contracts import ContractRequest, Terms, documented_row

EASTERN = ZoneInfo("America/New_York")


def market_date(ns: int) -> date:
    return datetime.fromtimestamp(ns // 1_000_000_000, EASTERN).date()


@dataclass(frozen=True, slots=True)
class Page:
    rows: tuple[object, ...]
    terminal: bool
    token: str | None


@dataclass(frozen=True, slots=True)
class Universe:
    contracts: tuple[OptionContract, ...]
    rejected: int
    duplicates: int
    pages: int
    synthetic: bool

    def shortlist(
        self, spots: dict[str, Decimal], capacity: int, position: str | None = None
    ) -> tuple[OptionContract, ...]:
        """Reserve the position first, then interleave nearest strikes by stock."""
        if capacity < 1:
            raise ValueError("invalid shortlist capacity")
        groups: dict[str, list[OptionContract]] = {}
        result = []
        for c in self.contracts:
            if c.instrument_id == position:
                result.append(c)
            elif c.underlying in spots:
                groups.setdefault(c.underlying, []).append(c)
        if position is not None and not result:
            raise ProviderError(Failure.UNSUPPORTED)
        for stock, group in groups.items():
            group.sort(
                key=lambda c: (
                    abs(c.strike - spots[stock]),
                    c.expiration_timestamp_ns,
                    c.option_symbol,
                ),
                reverse=True,
            )
        while groups and len(result) < capacity:
            for key in sorted(groups):
                result.append(groups[key].pop())
                if not groups[key]:
                    del groups[key]
                if len(result) == capacity:
                    break
        return tuple(result)


def synthetic_page(body: object) -> Page:
    """Local fixture schema only. Every page must explicitly declare termination."""
    if (
        not isinstance(body, dict)
        or set(body) != {"synthetic", "rows", "terminal", "token"}
        or body["synthetic"] is not True
        or type(body["terminal"]) is not bool
        or not isinstance(body["rows"], list)
    ):
        raise ProviderError(Failure.MALFORMED)
    return Page(tuple(body["rows"]), body["terminal"], body["token"])


def webull_page(body: object) -> Page:
    if not isinstance(body, dict) or not isinstance(body.get("data"), list):
        raise ProviderError(Failure.MALFORMED)
    return Page(tuple(body["data"]), "pagination_key" not in body, body.get("pagination_key"))


class Discovery:
    def __init__(
        self,
        config: UniverseConfig,
        fetch: Callable[[ContractRequest], Awaitable[object]],
        *,
        synthetic: bool = False,
        terms: Mapping[str, Terms] | None = None,
        max_pages: int = 100,
        max_records: int = 25000,
    ):
        if (
            min(max_pages, max_records) <= 0
            or not all(map(identity, config.tickers))
            or len(config.tickers) > max_pages
        ):
            raise ValueError("invalid discovery limits")
        self.config, self.fetch = config, fetch
        self.synthetic = synthetic
        self.decode = synthetic_page if synthetic else webull_page
        self.terms = terms or {}
        self.max_pages, self.max_records = max_pages, max_records

    async def refresh(self, now_ns: int) -> Universe:
        today = market_date(now_ns)
        found: dict[str, OptionContract] = {}
        identities: dict[str, object] = {}
        symbols: dict[str, str] = {}
        pages = rejected = duplicates = total = 0
        for stock in self.config.tickers:
            token = None
            seen: set[str] = set()
            while True:
                if pages >= self.max_pages:
                    raise ProviderError(Failure.OVERLOAD)
                page = self.decode(await self.fetch(ContractRequest(stock, token)))
                pages += 1
                total += len(page.rows)
                if total > self.max_records:
                    raise ProviderError(Failure.OVERLOAD)
                for row in page.rows:
                    if not isinstance(row, dict):
                        rejected += 1
                        continue
                    key, symbol = (
                        row.get("instrument_id"),
                        row.get("option_symbol" if self.synthetic else "symbol"),
                    )
                    if identity(key):
                        if key in identities:
                            if (
                                identities[key] != row
                                or row.get("underlying" if self.synthetic else "underlying_symbol")
                                != stock
                            ):
                                raise ProviderError(Failure.MALFORMED)
                            duplicates += 1
                            continue
                        identities[key] = row
                    if identity(symbol):
                        if symbol in symbols and symbols[symbol] != key:
                            raise ProviderError(Failure.MALFORMED)
                        symbols[symbol] = key
                    try:
                        values = row if self.synthetic else documented_row(row, self.terms)
                        c = OptionContract.model_validate(values)
                        dte = (market_date(c.expiration_timestamp_ns) - today).days
                    except (ValueError, OverflowError, OSError, KeyError, TypeError):
                        rejected += 1
                        continue
                    if c.underlying != stock:
                        raise ProviderError(Failure.MALFORMED)
                    if (
                        not standard(c)
                        or c.expiration_timestamp_ns <= now_ns
                        or c.right not in self.config.directions
                        or not self.config.min_dte <= dte <= self.config.max_dte
                    ):
                        rejected += 1
                        continue
                    found[key] = c
                token = page.token
                if page.terminal:
                    if token is not None:
                        raise ProviderError(Failure.MALFORMED)
                    break
                if (
                    not isinstance(token, str)
                    or not token.strip()
                    or len(token) > 1024
                    or token in seen
                    or not page.rows
                ):
                    raise ProviderError(Failure.MALFORMED)
                seen.add(token)
        return Universe(tuple(found.values()), rejected, duplicates, pages, self.synthetic)
