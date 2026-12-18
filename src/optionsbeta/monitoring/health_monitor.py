"""Field-level health matrix. Missing sources stay unavailable."""

from __future__ import annotations

from dataclasses import dataclass

from optionsbeta.config import AppConfig
from optionsbeta.risk.types import ClockSample, HealthSample
from optionsbeta.strategy.types import ResearchBook, ResearchContract, ResearchGates

CLOCK_UNCERTAINTY_NS = 150_000_000
FRESH_LIMIT_NS = 2_000_000_000
SKEW_LIMIT_NS = 1_000_000_000


@dataclass(frozen=True, slots=True)
class HealthField:
    field_id: str
    required: bool
    source: str
    kind: str
    available: bool
    value: object | None
    missing_reason: str | None
    last_valid_utc_ns: int | None
    symbol: str | None = None

    def dump(self) -> dict[str, object]:
        return {
            "field_id": self.field_id,
            "required": self.required,
            "source": self.source,
            "kind": self.kind,
            "available": self.available,
            "value": self.value,
            "missing_reason": self.missing_reason,
            "last_valid_utc_ns": self.last_valid_utc_ns,
            "symbol": self.symbol,
        }


class HealthMonitor:
    def __init__(self, config: AppConfig) -> None:
        self._config = config
        self._clock: ClockSample | None = None
        self._health: HealthSample | None = None
        self._book: ResearchBook | None = None
        self._underlying: ResearchBook | None = None
        self._contract: ResearchContract | None = None
        self._gates: ResearchGates | None = None
        self._synthetic = False
        self._coverage: dict[str, object] | None = None
        self._stats: dict[str, object] | None = None

    def observe(
        self,
        *,
        clock: ClockSample | None,
        health: HealthSample | None,
        book: ResearchBook | None,
        synthetic: bool,
        contract: ResearchContract | None = None,
        gates: ResearchGates | None = None,
        underlying_book: ResearchBook | None = None,
        coverage: dict[str, object] | None = None,
        stats: dict[str, object] | None = None,
    ) -> None:
        self._clock = clock
        self._health = health
        self._book = book
        self._synthetic = synthetic
        self._contract = contract
        self._gates = gates
        self._underlying = underlying_book
        if coverage is not None:
            self._coverage = coverage
        if stats is not None:
            self._stats = stats

    def matrix(self) -> tuple[HealthField, ...]:
        clock = self._clock
        health = self._health
        book = self._book
        now = None if clock is None else clock.utc_ns
        collection_off = not self._config.storage.collection.enabled
        forecasting_off = not self._config.forecasting.enabled
        pricing_off = not self._config.pricing.enabled
        quote_source = "synthetic_fixture" if self._synthetic else "webull"
        symbol = None if book is None else book.instrument_id
        underlying_symbol = None if self._contract is None else self._contract.underlying
        fields = [
            _missing(
                "webull.authentication",
                required=True,
                source="webull",
                kind="vendor",
                reason="authenticated collection is disabled",
            ),
            HealthField(
                field_id="webull.entitlement",
                required=True,
                source="webull",
                kind="vendor",
                available=False,
                value="unknown",
                missing_reason="entitlement unknown; unknown is not treated as granted",
                last_valid_utc_ns=None,
            ),
            _book_field(
                "underlying.bbo",
                required=True,
                source=quote_source if self._underlying is not None else "webull",
                book=self._underlying,
                now=now,
                attr="bid",
                symbol=underlying_symbol,
                missing="underlying BBO is unavailable; option quotes are not substituted",
            ),
            _context_field(self._stats, configured=self._config.forecasting.min_context_bars, symbol=underlying_symbol, synthetic=self._synthetic),
            _contract_field(self._contract),
            _book_field(
                "option.quote_size",
                required=True,
                source=quote_source,
                book=book,
                now=now,
                attr="ask",
                symbol=symbol,
                missing="no admitted option book",
            ),
            _iv_field(self._stats, synthetic=self._synthetic, now=now, symbol=symbol, gates=self._gates),
            _missing(
                "option.observed_greeks",
                required=False,
                source="webull",
                kind="vendor_optional",
                reason="observed Greeks are optional and unavailable",
                symbol=symbol,
            ),
            _assumption(
                "pricing.risk_free_rate",
                required=True,
                configured=self._config.pricing.risk_free_rate is not None,
                reason="risk_free_rate remains unset",
                value=None
                if self._config.pricing.risk_free_rate is None
                else {
                    "rate": format(self._config.pricing.risk_free_rate, "f"),
                    "version": self._config.pricing.rate_assumption_version,
                    "kind": "local_assumption",
                },
            ),
            _assumption(
                "pricing.dividend",
                required=True,
                configured=False,
                reason="dividend assumption remains fail_closed",
                value={"assumption": self._config.pricing.dividend_assumption, "kind": "local_assumption"},
            ),
            _assumption(
                "fees.schedule",
                required=True,
                configured=self._config.strategy.cost_assumption_version is not None,
                reason="verified fee schedule is unbound in committed config",
                value={
                    "cost_assumption_version": self._config.strategy.cost_assumption_version,
                    "kind": "local_assumption",
                },
            ),
            _clock_field(clock=clock, book=book, health=health),
            HealthField(
                field_id="clock.health_sample",
                required=True,
                source="local_clock",
                kind="local",
                available=health is not None and bool(health.ready),
                value=None if health is None else {"ready": health.ready, "reasons": list(health.reasons)},
                missing_reason=None
                if health is not None and health.ready
                else "paired current health is not ready",
                last_valid_utc_ns=None if health is None else health.utc_ns,
            ),
            _freshness_field(book=book, clock=clock, symbol=symbol),
            _quote_change_field(book=book, clock=clock, symbol=symbol),
            _age_field(book=book, clock=clock, symbol=symbol),
            _missing(
                "webull.transport",
                required=True,
                source="webull",
                kind="vendor",
                reason="transport health is unavailable while collection is disabled"
                if collection_off
                else "transport health unpublished",
            ),
            _missing(
                "webull.rate_limit",
                required=True,
                source="webull",
                kind="vendor",
                reason="rate-limit status is unpublished while collection is disabled"
                if collection_off
                else "rate-limit status unpublished",
            ),
            _coverage_field(self._coverage, collection_off=collection_off),
            _missing(
                "webull.gaps",
                required=True,
                source="webull",
                kind="vendor",
                reason="gap and reconnect generation are unpublished while collection is disabled"
                if collection_off
                else "gap status unpublished",
            ),
            _publication_field(
                "forecast.workers",
                coverage=self._stats,
                key="forecast_publications",
                committed_disabled=forecasting_off,
                value={
                    "kronos": self._config.forecasting.kronos_model,
                    "chronos": self._config.forecasting.chronos_model,
                    "committed_enabled": self._config.forecasting.enabled,
                },
            ),
            _publication_field(
                "pricing.workers",
                coverage=self._stats,
                key="pricing_publications",
                committed_disabled=pricing_off,
                value={
                    "engine": self._config.pricing.engine_preference,
                    "committed_enabled": self._config.pricing.enabled,
                    "required_inputs": ["risk_free_rate", "dividend"],
                },
            ),
            HealthField(
                field_id="storage.rights_fence",
                required=True,
                source="storage",
                kind="local",
                available=not self._config.storage.allow_real_market_persistence,
                value={
                    "allow_real_market_persistence": self._config.storage.allow_real_market_persistence,
                    "collection_enabled": self._config.storage.collection.enabled,
                    "r2_enabled": self._config.storage.r2.enabled,
                    "synthetic_relabel_forbidden": True,
                },
                missing_reason=None,
                last_valid_utc_ns=now,
            ),
            HealthField(
                field_id="forecast.reversal",
                required=True,
                source="local_model",
                kind="model",
                available=False,
                value={"forecast_exit_evidence": "missing_later_complete_batch"},
                missing_reason="forecast reversal remains unavailable until a later complete publication",
                last_valid_utc_ns=None,
            ),
            _hardware_field(self._stats),
            _writer_field(self._stats),
        ]
        return tuple(fields)


def _missing(
    field_id: str,
    *,
    required: bool,
    source: str,
    kind: str,
    reason: str,
    symbol: str | None = None,
) -> HealthField:
    return HealthField(
        field_id=field_id,
        required=required,
        source=source,
        kind=kind,
        available=False,
        value=None,
        missing_reason=reason,
        last_valid_utc_ns=None,
        symbol=symbol,
    )


def _assumption(
    field_id: str,
    *,
    required: bool,
    configured: bool,
    reason: str,
    value: object | None,
) -> HealthField:
    return HealthField(
        field_id=field_id,
        required=required,
        source="local_config",
        kind="local_assumption",
        available=configured,
        value=value,
        missing_reason=None if configured else reason,
        last_valid_utc_ns=None,
    )


def _contract_field(contract: ResearchContract | None) -> HealthField:
    if contract is None:
        return _missing(
            "option.chain_terms",
            required=True,
            source="webull",
            kind="vendor",
            reason="live dated contract terms are unbound",
        )
    return HealthField(
        field_id="option.chain_terms",
        required=True,
        source="local_fixture" if contract.dated_aapl_monthly else "webull",
        kind="terms",
        available=contract.terms_valid,
        value={
            "instrument_id": contract.instrument_id,
            "underlying": contract.underlying,
            "right": contract.right,
            "multiplier": contract.multiplier,
            "dated_aapl_monthly": contract.dated_aapl_monthly,
            "terms_valid": contract.terms_valid,
        },
        missing_reason=None if contract.terms_valid else "contract terms are invalid",
        last_valid_utc_ns=None,
        symbol=contract.instrument_id,
    )


def _book_field(
    field_id: str,
    *,
    required: bool,
    source: str,
    book: ResearchBook | None,
    now: int | None,
    attr: str,
    symbol: str | None,
    missing: str,
) -> HealthField:
    if book is None:
        return _missing(field_id, required=required, source=source, kind="quote", reason=missing, symbol=symbol)
    valid = book.bid > 0 and book.ask > 0 and book.ask >= book.bid and book.bid_size > 0 and book.ask_size > 0
    last_valid = book.request_ns if book.request_ns is not None else book.receipt_ns
    return HealthField(
        field_id=field_id,
        required=required,
        source=source,
        kind="quote",
        available=valid,
        value={
            "instrument_id": book.instrument_id,
            attr: format(getattr(book, attr), "f"),
            "bid": format(book.bid, "f"),
            "ask": format(book.ask, "f"),
            "bid_size": book.bid_size,
            "ask_size": book.ask_size,
            "synthetic": source == "synthetic_fixture",
            "request_ns": book.request_ns,
            "receipt_ns": book.receipt_ns,
        },
        missing_reason=None if valid else "book failed size, side, or cross validation",
        last_valid_utc_ns=last_valid if valid else None,
        symbol=book.instrument_id,
    )


def _freshness_field(
    *,
    book: ResearchBook | None,
    clock: ClockSample | None,
    symbol: str | None,
) -> HealthField:
    ready = book is not None and book.observational_fresh and book.observational_skew_ok
    return HealthField(
        field_id="freshness.observational",
        required=True,
        source="market_data",
        kind="observational",
        available=ready,
        value=None
        if book is None
        else {
            "fresh_limit_s": 2,
            "skew_limit_s": 1,
            "http_recency": "request_start",
            "quote_time": "diagnostic_only",
            "request_ns": book.request_ns,
            "receipt_ns": book.receipt_ns,
            "available_ns": book.available_ns,
            "quote_time_ns": book.quote_time_ns,
            "clock_utc_ns": None if clock is None else clock.utc_ns,
        },
        missing_reason=None if ready else "observational freshness or skew is unavailable",
        last_valid_utc_ns=None if book is None else book.available_ns,
        symbol=symbol,
    )


def _quote_change_field(
    *,
    book: ResearchBook | None,
    clock: ClockSample | None,
    symbol: str | None,
) -> HealthField:
    if book is None or clock is None:
        return _missing(
            "quote_change.diagnostic",
            required=False,
            source="market_data",
            kind="diagnostic",
            reason="quote-change age is diagnostic only and currently unavailable",
            symbol=symbol,
        )
    age_ns = clock.utc_ns - book.quote_time_ns
    return HealthField(
        field_id="quote_change.diagnostic",
        required=False,
        source="market_data",
        kind="diagnostic",
        available=True,
        value={
            "quote_time_ns": book.quote_time_ns,
            "age_ns": age_ns,
            "not_observation_freshness": True,
        },
        missing_reason=None,
        last_valid_utc_ns=book.quote_time_ns,
        symbol=symbol,
    )


def _age_field(
    *,
    book: ResearchBook | None,
    clock: ClockSample | None,
    symbol: str | None,
) -> HealthField:
    if book is None or clock is None:
        return _missing(
            "latency.observation",
            required=True,
            source="market_data",
            kind="measured",
            reason="request, receipt, and availability ages are unavailable",
            symbol=symbol,
        )
    request_age = None if book.request_ns is None else clock.utc_ns - book.request_ns
    return HealthField(
        field_id="latency.observation",
        required=True,
        source="market_data",
        kind="measured",
        available=True,
        value={
            "http_request_start_age_ns": request_age,
            "receipt_age_ns": clock.utc_ns - book.receipt_ns,
            "available_age_ns": clock.utc_ns - book.available_ns,
            "clock_uncertainty_ns": CLOCK_UNCERTAINTY_NS,
            "processing_available_ns_is_not_http_recency": True,
        },
        missing_reason=None,
        last_valid_utc_ns=book.available_ns,
        symbol=symbol,
    )


def _coverage_field(coverage: dict[str, object] | None, *, collection_off: bool) -> HealthField:
    if coverage is None:
        return _missing(
            "webull.coverage",
            required=True,
            source="webull",
            kind="vendor",
            reason="coverage is unpublished while collection is disabled"
            if collection_off
            else "coverage unpublished",
        )
    return HealthField(
        field_id="webull.coverage",
        required=True,
        source="webull",
        kind="vendor",
        available=True,
        value=coverage,
        missing_reason=None,
        last_valid_utc_ns=None,
    )


def _context_field(
    coverage: dict[str, object] | None,
    *,
    configured: int,
    symbol: str | None,
    synthetic: bool,
) -> HealthField:
    count = None if coverage is None else coverage.get("context_bars")
    available = isinstance(count, int) and count >= configured
    return HealthField(
        field_id="underlying.completed_ohlcv",
        required=True,
        source="synthetic_fixture" if synthetic else "webull",
        kind="vendor" if not synthetic else "fixture",
        available=available,
        value={"min_context_bars": configured, "completed_count": count},
        missing_reason=None if available else "completed candle context is unavailable",
        last_valid_utc_ns=None if coverage is None else coverage.get("context_last_ns"),  # type: ignore[arg-type]
        symbol=symbol,
    )


def _iv_field(
    coverage: dict[str, object] | None,
    *,
    synthetic: bool,
    now: int | None,
    symbol: str | None,
    gates: ResearchGates | None,
) -> HealthField:
    fixture_iv = None if coverage is None else coverage.get("observed_iv")
    if synthetic and fixture_iv is not None:
        return HealthField(
            field_id="option.observed_iv",
            required=True,
            source="synthetic_fixture",
            kind="fixture",
            available=True,
            value={"iv": str(fixture_iv), "kind": "fixture_input"},
            missing_reason=None,
            last_valid_utc_ns=None if coverage is None else coverage.get("observed_iv_ns"),  # type: ignore[arg-type]
            symbol=symbol,
        )
    vendor_ok = gates is not None and gates.observed_iv_present and not synthetic
    return HealthField(
        field_id="option.observed_iv",
        required=True,
        source="webull",
        kind="vendor",
        available=vendor_ok,
        value={"present": True} if vendor_ok else None,
        missing_reason=None if vendor_ok else "observed IV is unavailable",
        last_valid_utc_ns=None if not vendor_ok else now,
        symbol=symbol,
    )


def _clock_field(
    *,
    clock: ClockSample | None,
    book: ResearchBook | None,
    health: HealthSample | None,
) -> HealthField:
    if clock is None:
        return _missing(
            "clock.paired",
            required=True,
            source="local_clock",
            kind="local",
            reason="paired clock sample missing",
        )
    lead_ns = None
    uncertainty_ok = True
    if book is not None:
        lead_ns = book.source_ns - clock.utc_ns
        uncertainty_ok = lead_ns <= CLOCK_UNCERTAINTY_NS
    health_ok = health is not None and health.clock_domain_id == clock.clock_domain_id
    available = uncertainty_ok and health_ok
    return HealthField(
        field_id="clock.paired",
        required=True,
        source="local_clock",
        kind="local",
        available=available,
        value={
            "utc_ns": clock.utc_ns,
            "mono_ns": clock.mono_ns,
            "clock_domain_id": clock.clock_domain_id,
            "uncertainty_bound_ms": 150,
            "source_lead_ns": lead_ns,
            "health_domain_match": health_ok,
        },
        missing_reason=None if available else "clock uncertainty or paired health domain failed",
        last_valid_utc_ns=clock.utc_ns if available else None,
    )


def _publication_field(
    field_id: str,
    *,
    coverage: dict[str, object] | None,
    key: str,
    committed_disabled: bool,
    value: dict[str, object],
) -> HealthField:
    count = None if coverage is None else coverage.get(key)
    age = None if coverage is None else coverage.get(f"{key}_age_ns")
    stamp = None if coverage is None else coverage.get(f"{key}_utc_ns")
    available = isinstance(count, int) and count > 0 and isinstance(stamp, int)
    reason = "forecasting remains disabled" if committed_disabled and field_id.startswith("forecast") else None
    if committed_disabled and field_id.startswith("pricing"):
        reason = "pricing remains disabled"
    if available and isinstance(age, int) and age > FRESH_LIMIT_NS:
        available = False
        reason = "model publication is stale"
    if available and not isinstance(age, int):
        available = False
        reason = "model publication age is unknown"
    if not available:
        reason = reason or "model publication missing"
    payload = dict(value)
    payload["publication_count"] = count
    payload["publication_age_ns"] = age
    payload["publication_utc_ns"] = stamp
    return HealthField(
        field_id=field_id,
        required=True,
        source="local_model",
        kind="model",
        available=available,
        value=payload,
        missing_reason=None if available else reason,
        last_valid_utc_ns=None if not isinstance(stamp, int) else stamp,
    )


def _hardware_field(coverage: dict[str, object] | None) -> HealthField:
    rss = None if coverage is None else coverage.get("rss_max")
    available = isinstance(rss, int) and rss > 0
    return HealthField(
        field_id="hardware.pressure",
        required=False,
        source="local_host",
        kind="measured",
        available=available,
        value=None if coverage is None else {"rss_max": rss, "sqlite_bytes": coverage.get("sqlite_bytes")},
        missing_reason=None if available else "hardware pressure is unmeasured",
        last_valid_utc_ns=None,
    )


def _writer_field(coverage: dict[str, object] | None) -> HealthField:
    appends = None if coverage is None else coverage.get("journal_appends")
    available = isinstance(appends, int)
    return HealthField(
        field_id="storage.writer",
        required=True,
        source="storage",
        kind="measured",
        available=available,
        value=None
        if coverage is None
        else {
            "journal_appends": appends,
            "command_queue": coverage.get("command_queue"),
            "frame_queue": coverage.get("frame_queue"),
            "hub_dropped": coverage.get("hub_dropped"),
            "pipeline_runs": coverage.get("pipeline_runs"),
        },
        missing_reason=None if available else "writer statistics are unpublished",
        last_valid_utc_ns=None,
    )


_ = (FRESH_LIMIT_NS, SKEW_LIMIT_NS)
