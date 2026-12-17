"""Causal M1 option series, auxiliary IV sourcing, and per-contract identity.

All quotes, candles, and books here are synthetic or labeled gated test doubles.
"""

from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

import pytest

from optionsbeta.core.schemas import Candle, DataQuality, OptionQuote
from optionsbeta.execution.owner import FixtureRuntimeOwner
from optionsbeta.execution.real_owner import RealRuntimeOwner
from optionsbeta.execution.real_pipeline import RealFrame
from optionsbeta.execution.real_source import (
    GATED_SESSION,
    SourceRejected,
    WebullReadOnlySource,
    _ingest_raw,
    _m1_series_from_raw,
    _quote_book,
    gated_aapl_contract,
    gated_candles,
    gated_real_frame,
)
from optionsbeta.intelligence.errors import ForecastRejected
from optionsbeta.intelligence.freeze import freeze_real_runtime_request
from optionsbeta.market_data.runtime import DualCoverage
from optionsbeta.market_data.sessions import MINUTE
from optionsbeta.market_data.state import CandleObservation, Observation, _extract_auxiliary

T0 = 1_797_000_000 * 1_000_000_000 - (1_797_000_000 * 1_000_000_000) % MINUTE
SEC = 1_000_000_000


def _candles(count: int, *, start: int = T0) -> tuple[Candle, ...]:
    return tuple(
        Candle(
            instrument_id="AAPL",
            start_ns=start + index * MINUTE,
            end_ns=start + (index + 1) * MINUTE,
            open=Decimal("100"),
            high=Decimal("100"),
            low=Decimal("100"),
            close=Decimal("100"),
            volume=Decimal("1"),
            is_complete=True,
            data_quality=DataQuality.COMPLETE_FIELDS,
        )
        for index in range(count)
    )


def _ingest(rows, available, value, *, quote_time=None, receipt=None):
    return _ingest_raw(
        rows,
        available_ns=available,
        receipt_ns=available if receipt is None else receipt,
        quote_time_ns=available if quote_time is None else quote_time,
        value=Decimal(value),
    )


def test_identical_reobservation_refreshes_within_bucket_without_duplicate_stamps() -> None:
    rows: list = []
    rows = _ingest(rows, T0 + 10 * SEC, "0.30", quote_time=T0 + 5 * SEC)
    # Same observation re-sampled: no-op.
    rows = _ingest(rows, T0 + 10 * SEC, "0.30", quote_time=T0 + 5 * SEC)
    assert len(rows) == 1
    # Identical content on a newer request in the same bucket: refresh provenance only.
    rows = _ingest(rows, T0 + 40 * SEC, "0.30", quote_time=T0 + 5 * SEC)
    assert rows == [(T0 + 40 * SEC, T0 + 40 * SEC, T0 + 5 * SEC, Decimal("0.30"))]
    # Identical content in the next bucket is a new causal observation for that bucket.
    rows = _ingest(rows, T0 + 70 * SEC, "0.30", quote_time=T0 + 5 * SEC)
    assert len(rows) == 2
    points = _m1_series_from_raw(rows, _candles(2), min_bars=2)
    stamps = [point[0] for point in points]
    assert stamps == [T0 + MINUTE, T0 + 2 * MINUTE]
    assert len(set(stamps)) == len(stamps)
    # Series timestamps are candle ends, not quote_time.
    assert all(stamp != T0 + 5 * SEC for stamp in stamps)
    assert all(point[1] == point[0] for point in points)


def test_conflicting_or_backward_observations_fail_closed() -> None:
    rows = _ingest([], T0 + 10 * SEC, "0.30")
    with pytest.raises(SourceRejected, match="conflicting"):
        _ingest(list(rows), T0 + 10 * SEC, "0.31")
    with pytest.raises(SourceRejected, match="availability"):
        _ingest(list(rows), T0 + 9 * SEC, "0.30")
    with pytest.raises(SourceRejected, match="quote-change"):
        _ingest(list(rows), T0 + 20 * SEC, "0.30", quote_time=T0 + 1 * SEC)
    with pytest.raises(SourceRejected, match="non-finite"):
        _ingest(list(rows), T0 + 20 * SEC, "NaN")


def test_changing_iv_with_unchanged_bbo_takes_latest_in_bucket() -> None:
    quote_time = T0 + 1 * SEC
    rows: list = []
    rows = _ingest(rows, T0 + 10 * SEC, "0.30", quote_time=quote_time)
    rows = _ingest(rows, T0 + 50 * SEC, "0.32", quote_time=quote_time)
    rows = _ingest(rows, T0 + 70 * SEC, "0.33", quote_time=quote_time)
    assert len(rows) == 3
    points = _m1_series_from_raw(rows, _candles(2), min_bars=2)
    assert [point[2] for point in points] == [Decimal("0.32"), Decimal("0.33")]


def test_gap_ends_tail_and_no_carry_forward() -> None:
    rows: list = []
    rows = _ingest(rows, T0 + 30 * SEC, "1.00")
    # Bucket two (T0+60s, T0+120s] has no observation.
    rows = _ingest(rows, T0 + 150 * SEC, "1.20")
    rows = _ingest(rows, T0 + 210 * SEC, "1.30")
    points = _m1_series_from_raw(rows, _candles(4), min_bars=2)
    assert [point[0] for point in points] == [T0 + 3 * MINUTE, T0 + 4 * MINUTE]
    assert [point[2] for point in points] == [Decimal("1.20"), Decimal("1.30")]
    # The latest bucket is empty: nothing is carried forward into it.
    stale = _m1_series_from_raw(rows, _candles(5), min_bars=1)
    assert stale == ()
    # Fewer than min_bars contiguous points are withheld.
    assert _m1_series_from_raw(rows, _candles(4), min_bars=3) == ()


def test_candle_grid_gap_ends_tail() -> None:
    rows: list = []
    for index in range(4):
        rows = _ingest(rows, T0 + index * MINUTE + 30 * SEC, f"1.0{index}")
    grid = _candles(4)
    gapped = grid[:2] + grid[3:]
    points = _m1_series_from_raw(rows, gapped, min_bars=1)
    assert [point[0] for point in points] == [T0 + 4 * MINUTE]


def test_delayed_observation_is_assigned_by_availability_not_quote_time() -> None:
    rows: list = []
    rows = _ingest(rows, T0 + 30 * SEC, "1.00", quote_time=T0 + 30 * SEC)
    # Quote changed inside bucket one, but this process only had it after T0+60s.
    rows = _ingest(rows, T0 + 65 * SEC, "1.10", quote_time=T0 + 55 * SEC)
    points = _m1_series_from_raw(rows, _candles(2), min_bars=2)
    assert [point[2] for point in points] == [Decimal("1.00"), Decimal("1.10")]
    # An observation available exactly at a candle end belongs to that bucket.
    edge = _ingest([], T0 + MINUTE, "2.00")
    edge = _ingest(edge, T0 + 2 * MINUTE, "2.10")
    assert [point[2] for point in _m1_series_from_raw(edge, _candles(2), min_bars=2)] == [
        Decimal("2.00"),
        Decimal("2.10"),
    ]


def _aux_observation(iv: str | None) -> Observation:
    quote = OptionQuote(
        instrument_id="X",
        symbol="X",
        timestamp_ns=T0,
        bid=Decimal("1"),
        ask=Decimal("2"),
        bid_size=1,
        ask_size=1,
        implied_volatility=None if iv is None else Decimal(iv),
        data_quality=DataQuality.SYNTHETIC,
    )
    bbo = quote.model_copy(update={"implied_volatility": None})
    return Observation(bbo, T0 + 1, "synthetic", auxiliary=_extract_auxiliary(quote))


def test_observed_iv_reads_admitted_auxiliary_and_never_falls_back() -> None:
    assert WebullReadOnlySource._observed_iv(_aux_observation("0.27")) == Decimal("0.27")
    assert WebullReadOnlySource._observed_iv(_aux_observation(None)) is None
    assert WebullReadOnlySource._observed_iv(_aux_observation("0")) is None
    # Auxiliary present but missing: the quote's own IV is not consulted.
    stale = SimpleNamespace(
        auxiliary=_aux_observation(None).auxiliary,
        quote=SimpleNamespace(implied_volatility=Decimal("0.9")),
    )
    assert WebullReadOnlySource._observed_iv(stale) is None
    # Gated doubles without auxiliary may fall back to a positive finite quote IV.
    gated = SimpleNamespace(quote=SimpleNamespace(implied_volatility=Decimal("0.05")))
    assert WebullReadOnlySource._observed_iv(gated) == Decimal("0.05")
    assert WebullReadOnlySource._observed_iv(SimpleNamespace(quote=SimpleNamespace(implied_volatility=Decimal("0")))) is None


def test_quote_book_maps_observation_kind_from_source() -> None:
    quote = SimpleNamespace(bid=Decimal("1"), ask=Decimal("2"), bid_size=1, ask_size=1, timestamp_ns=T0)
    common = dict(instrument_id="X", quote=quote, available_ns=T0, request_ns=None, receipt_ns=T0, clock_domain_id="d")
    assert _quote_book(**common, source="webull.http").observation_kind == "http_request"
    assert _quote_book(**common, source="webull.mqtt").observation_kind == "source_change"
    assert _quote_book(**common).observation_kind == "http_request"
    assert _quote_book(**common, observation_kind="source_change").observation_kind == "source_change"
    with pytest.raises(SourceRejected):
        _quote_book(**common, source="unknown")
    with pytest.raises(SourceRejected):
        _quote_book(**common, source="webull.http", observation_kind="source_change")


def _second_contract():
    return gated_aapl_contract().model_copy(
        update={"instrument_id": "AAPL261218C00105000", "option_symbol": "AAPL261218C00105000", "strike": Decimal("105")}
    )


def _freeze_runtime():
    frozen = gated_candles()
    observations = tuple(
        CandleObservation(item.candle, item.received_ns, item.available_ns, "webull.m1.rth", "AAPL", GATED_SESSION, 1)
        for item in frozen
    )
    return SimpleNamespace(
        state=SimpleNamespace(synthetic=False, generation=1, stock_generation=1),
        stream=SimpleNamespace(generation=1),
        poller=SimpleNamespace(revision=1),
        candles=lambda _symbol: observations,
    ), frozen[-1].candle.end_ns + 15 * SEC


def _snap(contract):
    return SimpleNamespace(contract=contract, generation=1, stream_generation=1, revision=1)


def test_real_freeze_request_id_is_unique_per_contract_at_one_cutoff() -> None:
    runtime, cutoff = _freeze_runtime()
    first, second = gated_aapl_contract(), _second_contract()
    coverage = DualCoverage(cutoff, 0, (_snap(first), _snap(second)), (), True)
    kwargs = dict(run_id="run", clock_domain="d", symbol="AAPL", context_bars=256, health_epoch=1)
    a = freeze_real_runtime_request(runtime, coverage, contract_id=first.instrument_id, **kwargs)  # type: ignore[arg-type]
    b = freeze_real_runtime_request(runtime, coverage, contract_id=second.instrument_id, **kwargs)  # type: ignore[arg-type]
    assert a.cutoff_ns == b.cutoff_ns == cutoff
    assert a.request_id == f"run:{first.instrument_id}:{cutoff}"
    assert b.request_id == f"run:{second.instrument_id}:{cutoff}"
    assert a.request_id != b.request_id
    assert a.mono_ns == b.mono_ns == coverage.mono_ns
    single = DualCoverage(cutoff, 0, (_snap(first),), (), True)
    with pytest.raises(ForecastRejected, match="explicit contract_id"):
        freeze_real_runtime_request(runtime, single, **kwargs)  # type: ignore[arg-type]
    underlying_only = freeze_real_runtime_request(runtime, DualCoverage(cutoff, 0, (), (), True), **kwargs)  # type: ignore[arg-type]
    assert underlying_only.request_id == f"run:AAPL:{cutoff}"


def _frame_for(contract, *, request_id: str) -> RealFrame:
    base = gated_real_frame(request_id=request_id)
    return RealFrame(
        request=base.request.model_copy(update={"contract_id": contract.instrument_id}),
        contract=contract,
        option_book=base.option_book.model_copy(update={"instrument_id": contract.instrument_id}),
        underlying_book=base.underlying_book,
        observed_iv=base.observed_iv,
        source_kind=base.source_kind,
        synthetic=False,
    )


def test_obs_ident_and_quote_key_bind_contract_identity() -> None:
    first = _frame_for(gated_aapl_contract(), request_id="same")
    second = _frame_for(_second_contract(), request_id="same")
    ident = FixtureRuntimeOwner._obs_ident
    assert ident(None, first) != ident(None, second)  # type: ignore[arg-type]
    assert ident(None, first)[0] == first.contract.instrument_id  # type: ignore[arg-type]
    key = FixtureRuntimeOwner._quote_key
    assert key(None, first) != key(None, second)  # type: ignore[arg-type]
    assert key(None, first)[0] == first.contract.instrument_id  # type: ignore[arg-type]
    # Admission order stays temporal; contract identity never orders frames.
    order = FixtureRuntimeOwner._quote_order
    assert order(key(None, first)) == order(key(None, second))  # type: ignore[arg-type]


def test_real_frame_digest_binds_full_cycle_candidate_request() -> None:
    primary = gated_real_frame()
    secondary = _frame_for(_second_contract(), request_id="secondary")
    owner = SimpleNamespace(fees=SimpleNamespace(version="gated-test-fee-not-live-v1"))

    def cycle(candidate: RealFrame) -> RealFrame:
        return RealFrame(
            request=primary.request,
            contract=primary.contract,
            option_book=primary.option_book,
            underlying_book=primary.underlying_book,
            observed_iv=primary.observed_iv,
            source_kind=primary.source_kind,
            synthetic=False,
            cycle_candidates=(candidate,),
        )

    digest = RealRuntimeOwner.frame_digest
    base = digest(owner, cycle(secondary))  # type: ignore[arg-type]
    changed_series = RealFrame(
        request=secondary.request.model_copy(update={"generation": secondary.request.generation + 1}),
        contract=secondary.contract,
        option_book=secondary.option_book,
        underlying_book=secondary.underlying_book,
        observed_iv=secondary.observed_iv,
        source_kind=secondary.source_kind,
        synthetic=False,
    )
    assert digest(owner, cycle(changed_series)) != base  # type: ignore[arg-type]
    assert digest(owner, cycle(secondary)) == base  # type: ignore[arg-type]


def test_source_builds_causal_m1_series_from_runtime_candles(monkeypatch: pytest.MonkeyPatch) -> None:
    import optionsbeta.intelligence.freeze as freeze_mod
    from optionsbeta.core.schemas import UnderlyingQuote
    from optionsbeta.execution.real_source import REAL_CLOCK_DOMAIN, gated_real_request

    contract = gated_aapl_contract()
    frozen = gated_candles()
    candle_obs = tuple(
        CandleObservation(item.candle, item.received_ns, item.available_ns, "webull.m1.rth", "AAPL", GATED_SESSION, 1)
        for item in frozen
    )
    ends = [item.candle.end_ns for item in frozen]
    captured: list[dict] = []

    def _fake_freeze(runtime, coverage, **kwargs):
        captured.append(kwargs)
        return gated_real_request().model_copy(
            update={
                "clock_domain": kwargs["clock_domain"],
                "contract_id": kwargs["contract_id"],
                "mono_ns": coverage.mono_ns,
            }
        )

    monkeypatch.setattr(freeze_mod, "freeze_real_runtime_request", _fake_freeze)
    state: dict[str, object] = {}

    class _Runtime:
        def measure(self):
            return state["coverage"]

        def candles(self, _symbol):
            return candle_obs

        def monitor(self, _position):
            return None

        def stop(self):
            return None

    def _snapshot(available: int, iv: str, cutoff: int):
        quote = OptionQuote(
            instrument_id=contract.instrument_id,
            symbol=contract.option_symbol,
            timestamp_ns=ends[0],
            bid=Decimal("0.01"),
            ask=Decimal("0.04"),
            bid_size=5,
            ask_size=5,
            implied_volatility=Decimal(iv),
            data_quality=DataQuality.COMPLETE_FIELDS,
        )
        option = Observation(
            quote.model_copy(update={"implied_volatility": None}),
            available,
            "webull.http",
            available_ns=available,
            requested_ns=available - 1,
            requested_mono_ns=1,
            received_mono_ns=2,
            auxiliary=_extract_auxiliary(quote),
        )
        stock = Observation(
            UnderlyingQuote(
                symbol="AAPL",
                timestamp_ns=available,
                bid=Decimal("100.00"),
                ask=Decimal("100.05"),
                bid_size=5,
                ask_size=5,
                data_quality=DataQuality.COMPLETE_FIELDS,
            ),
            available,
            "webull.mqtt",
            provider_id="AAPL",
            session="RTH",
            available_ns=available,
            received_mono_ns=2,
        )
        snap = SimpleNamespace(contract=contract, option=option, stock=stock, cutoff_ns=cutoff)
        state["coverage"] = DualCoverage(cutoff, 123, (snap,), (), True)

    source = WebullReadOnlySource(runtime=_Runtime(), gated=False, clock_domain_id=REAL_CLOCK_DOMAIN)  # type: ignore[arg-type]
    source._connected = True
    source.connect_mode = "read_only_preflight"
    source.source_kind = "real_webull_observation"

    _snapshot(ends[28] - 30 * SEC, "0.30", ends[28] + 5 * SEC)
    first = source.sample(now_ns=ends[28] + 5 * SEC, now_mono_ns=999)
    assert first is not None
    assert captured[-1]["iv_series"] == () and captured[-1]["premium_series"] == ()
    assert first.request.mono_ns == 123
    assert first.option_book.observation_kind == "http_request"
    assert first.underlying_book.observation_kind == "source_change"
    assert first.observed_iv == Decimal("0.30")

    _snapshot(ends[29] - 30 * SEC, "0.31", ends[29] + 5 * SEC)
    second = source.sample(now_ns=ends[29] + 5 * SEC, now_mono_ns=999)
    assert second is not None
    iv_series = captured[-1]["iv_series"]
    assert [point.timestamp_ns for point in iv_series] == [ends[28], ends[29]]
    assert [point.available_ns for point in iv_series] == [ends[28], ends[29]]
    assert [point.value for point in iv_series] == [Decimal("0.30"), Decimal("0.31")]
    assert all(point.contract_id == contract.instrument_id for point in iv_series)
    assert [point.timestamp_ns for point in captured[-1]["premium_series"]] == [ends[28], ends[29]]

    # Bucket 30 has no observation: the tail restarts and is withheld, not carried forward.
    _snapshot(ends[31] - 30 * SEC, "0.33", ends[31] + 5 * SEC)
    assert source.sample(now_ns=ends[31] + 5 * SEC, now_mono_ns=999) is not None
    assert captured[-1]["iv_series"] == ()
