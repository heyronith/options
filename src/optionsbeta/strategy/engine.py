"""Cumulative fixture research cycle: capture, score, fill, replay, journal."""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.core.schemas import OptionContract
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_types import Forecast, ForecastRequest, TargetKind
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.pricing.types import PricingBatch
from optionsbeta.risk.session_config import HARD_RISK_PCT
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.capture import ProductionCapture
from optionsbeta.storage.parquet_writer import LocalParquetPublisher
from optionsbeta.storage.producer import TrustedSyntheticProducer
from optionsbeta.storage.replay_loader import load_committed
from optionsbeta.storage.records import (
    FrameKind,
    StoredCandle,
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredUnderlyingQuote,
)
from optionsbeta.storage.rights import Provenance, feed_for_record
from optionsbeta.storage.writer_authority import hold_writer
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.entry import entry_intent
from optionsbeta.strategy.exit import (
    exit_intent,
    forecast_exit_reasons,
    independent_exit_reasons,
    last_eligible_exit_submit_ns,
)
from optionsbeta.strategy.fills import LiquidityLedger, simulate_limit_fill
from optionsbeta.strategy.journal import ResearchOutcomeJournal
from optionsbeta.strategy.ownership import require_writer_ownership
from optionsbeta.strategy.replay import ReplayArrival, ReplayFrame, ReplayInvalid, exact_replay
from optionsbeta.strategy.score import _observational_fresh_at, score_bound_research
from optionsbeta.strategy.types import (
    ExitReason,
    FillResult,
    FillStatus,
    LimitIntent,
    ResearchBook,
    ResearchContract,
    ResearchDecision,
    UnresolvedExit,
)

LATENCY_V1_NS = 50_000_000
TIMEOUT_V1_NS = 5_000_000_000
_SESSION_PREFIX = "research_session."
_SESSION_SUFFIX = ".json"
_LEGACY_SESSION_NAME = "research_session.json"
_STARTING_EQUITY = Decimal("100")
_SAFE_RUN_ID = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-")


@dataclass(frozen=True, slots=True)
class ResearchCycleResult:
    decision: ResearchDecision
    fill: FillResult | None
    replayed: bool
    replay_ask: Decimal | None
    exit_fill: FillResult | None = None
    net_cost: Decimal | None = None
    replay_decision: ResearchDecision | None = None
    replay_fill: FillResult | None = None
    replay_exit_fill: FillResult | None = None
    replay_net_cost: Decimal | None = None
    unresolved: bool = False
    entry_intent: LimitIntent | None = None
    exit_intent: LimitIntent | None = None
    exit_reasons: tuple[ExitReason, ...] = ()
    baseline_no_change_net: Decimal | None = None
    baseline_drift_net: Decimal | None = None
    forecast_error: Decimal | None = None
    no_change_mark_error: Decimal | None = None
    current_iv_mark_error: Decimal | None = None
    current_iv_static_mark_error: Decimal | None = None
    drift_mark_error: Decimal | None = None
    structural_mark_error: Decimal | None = None
    entry_consideration: Decimal | None = None
    exit_consideration: Decimal | None = None
    forecast_exit_evidence: str | None = None


@dataclass(frozen=True, slots=True)
class _QuotePair:
    sequence: int
    option: StoredOptionQuote
    underlying: StoredUnderlyingQuote | None
    book: ResearchBook
    under_book: ResearchBook | None
    cutoff_ns: int
    run_id: str
    clock_domain_id: str


def _research_contract(contract: OptionContract, *, cutoff_ns: int) -> ResearchContract:
    terms = contract.equity_terms
    decision_end = terms.last_regular_ns if terms is not None else cutoff_ns + 1
    return ResearchContract(
        instrument_id=contract.instrument_id,
        underlying=contract.underlying,
        right=contract.right.value if hasattr(contract.right, "value") else str(contract.right),
        multiplier=int(contract.contract_multiplier or 0),
        decision_end_ns=decision_end,
        session_decision_end_ns=decision_end,
        dated_aapl_monthly=contract.underlying == "AAPL",
        terms_valid=terms is not None,
    )


def _session_date(cutoff_ns: int) -> str:
    return datetime.fromtimestamp(cutoff_ns / 1_000_000_000, tz=timezone.utc).date().isoformat()


def _safe_run_id(run_id: str) -> str:
    if not run_id or any(char not in _SAFE_RUN_ID for char in run_id):
        raise RuntimeError("research session run_id is not a safe path component")
    return run_id


def _session_path(publisher: LocalParquetPublisher, run_id: str) -> Path:
    return Path(publisher.root) / "journal" / f"{_SESSION_PREFIX}{_safe_run_id(run_id)}{_SESSION_SUFFIX}"


def _session_files(publisher: LocalParquetPublisher) -> tuple[Path, ...]:
    journal = Path(publisher.root) / "journal"
    if not journal.is_dir():
        return ()
    return tuple(
        sorted(
            path
            for path in journal.glob(f"{_SESSION_PREFIX}*{_SESSION_SUFFIX}")
            if path.name != _LEGACY_SESSION_NAME
        )
    )


def _atomic_write_json(path: Path, payload: dict[str, object], *, max_bytes: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        raise RuntimeError("durable research session inputs already exist for this run")
    data = json.dumps(payload, sort_keys=True).encode("utf-8") + b"\n"
    if len(data) > max_bytes:
        raise RuntimeError("research session preflight exceeds staging cap")
    fd, tmp_name = tempfile.mkstemp(prefix=".session.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        tmp_path.replace(path)
        dir_fd = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        if tmp_path.exists() and tmp_path != path:
            tmp_path.unlink(missing_ok=True)


def _quote_from_book(
    producer: TrustedSyntheticProducer,
    book: ResearchBook,
    *,
    sequence: int,
    contract: OptionContract,
    run_id: str,
    observed_iv: Decimal | None,
    session_date: str,
) -> StoredOptionQuote:
    return producer.option(
        sequence=sequence,
        available_ns=book.available_ns,
        run_id=run_id,
        clock_domain_id=book.clock_domain_id,
        symbol=contract.instrument_id,
        underlying=contract.underlying,
        bid=format(book.bid, "f"),
        ask=format(book.ask, "f"),
        bid_size=int(book.bid_size),
        ask_size=int(book.ask_size),
        source_ns=book.source_ns,
        request_ns=book.request_ns,
        receipt_ns=book.receipt_ns,
        cutoff_ns=book.available_ns,
        right=contract.right.value if hasattr(contract.right, "value") else str(contract.right),
        strike=format(contract.strike, "f"),
        expiration_ns=contract.expiration_timestamp_ns,
        implied_volatility=None if observed_iv is None else format(observed_iv, "f"),
        session_date=session_date,
    )


def _underlying_from_book(
    producer: TrustedSyntheticProducer,
    book: ResearchBook,
    *,
    sequence: int,
    symbol: str,
    run_id: str,
    session_date: str,
) -> StoredUnderlyingQuote:
    return producer.underlying(
        sequence=sequence,
        available_ns=book.available_ns,
        run_id=run_id,
        clock_domain_id=book.clock_domain_id,
        symbol=symbol,
        bid=format(book.bid, "f"),
        ask=format(book.ask, "f"),
        bid_size=int(book.bid_size),
        ask_size=int(book.ask_size),
        source_ns=book.source_ns,
        request_ns=book.request_ns,
        receipt_ns=book.receipt_ns,
        cutoff_ns=book.available_ns,
        session_date=session_date,
    )


def _arrival_from_quote(item: StoredOptionQuote | StoredUnderlyingQuote) -> ReplayArrival:
    return ReplayArrival(
        sequence=int(item.sequence),
        available_ns=int(item.available_ns),
        instrument_id=item.instrument_id,
        bid=None if item.bid is None else format(item.bid, "f"),
        ask=None if item.ask is None else format(item.ask, "f"),
        bid_size=0 if item.bid_size is None else int(item.bid_size),
        ask_size=0 if item.ask_size is None else int(item.ask_size),
        source_ns=int(item.source_ns),
        quote_time_ns=int(item.source_ns),
        request_ns=item.request_ns,
        receipt_ns=int(item.receipt_ns),
        clock_domain_id=item.clock_domain_id,
        observation_kind=item.observation_kind.value,
    )


def _frame_from_stored(item: StoredDecisionFrame) -> ReplayFrame:
    admitted_raw = json.loads(item.admitted_json)
    admitted: list[str] = []
    refs: list[int] = []
    if isinstance(admitted_raw, list):
        for row in admitted_raw:
            if isinstance(row, dict):
                symbol = str(row.get("option_symbol") or "")
                if symbol:
                    admitted.append(symbol)
                option_ref = row.get("option_ref") if isinstance(row.get("option_ref"), dict) else {}
                if option_ref.get("sequence") is not None:
                    refs.append(int(option_ref["sequence"]))
            elif isinstance(row, str):
                admitted.append(row)
    missing_raw = json.loads(item.missing_json)
    missing = tuple(str(row) for row in missing_raw) if isinstance(missing_raw, list) else ()
    return ReplayFrame(
        sequence=int(item.sequence),
        cutoff_ns=int(item.cutoff_ns),
        admitted=tuple(admitted),
        missing=missing,
        arrival_refs=tuple(refs),
    )


def _vwap(consideration: Decimal, quantity: int) -> Decimal | None:
    if quantity <= 0:
        return None
    return consideration / Decimal(quantity)


def _aggregate_fill(
    *,
    filled_qty: int,
    remaining_qty: int,
    consideration: Decimal,
    last: FillResult | None,
    complete: bool,
) -> FillResult | None:
    if filled_qty <= 0:
        return last
    status = FillStatus.FILLED if complete and remaining_qty == 0 else FillStatus.PARTIAL
    return FillResult(
        status=status,
        filled_qty=filled_qty,
        remaining_qty=remaining_qty,
        fill_price=_vwap(consideration, filled_qty),
        liquidity_identity=None if last is None else last.liquidity_identity,
        reason="cumulative causal fills",
    )


def _net_cost(
    *,
    entry: FillResult | None,
    exit_fill: FillResult | None,
    fees: VerifiedFeeSchedule,
    multiplier: int,
    entry_consideration: Decimal | None = None,
    exit_consideration: Decimal | None = None,
) -> Decimal | None:
    if entry is None or exit_fill is None:
        return None
    if entry.filled_qty <= 0 or exit_fill.status is not FillStatus.FILLED:
        return None
    if entry.status not in {FillStatus.FILLED, FillStatus.PARTIAL}:
        return None
    if exit_fill.filled_qty != entry.filled_qty:
        return None
    qty = Decimal(entry.filled_qty)
    entry_notional = entry_consideration
    exit_notional = exit_consideration
    if entry_notional is None:
        if entry.fill_price is None:
            return None
        entry_notional = Decimal(entry.fill_price) * qty
    if exit_notional is None:
        if exit_fill.fill_price is None:
            return None
        exit_notional = Decimal(exit_fill.fill_price) * qty
    entry_cost = entry_notional * Decimal(multiplier) + fees.per_contract_open * qty
    exit_proceeds = exit_notional * Decimal(multiplier) - fees.per_contract_close * qty
    return exit_proceeds - entry_cost


def _score(
    *,
    request: ForecastRequest,
    forecasts: tuple[Forecast, ...],
    pricing_batch: PricingBatch,
    research_contract: ResearchContract,
    book: ResearchBook,
    underlying: ResearchBook | None,
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    now_ns: int,
    now_mono_ns: int,
    open_positions: int,
    forecasting: ForecastingConfig | None,
    pricing: PricingConfig | None,
    health: ForecastHealth | ForecastHealthFence | None,
    registry: ForecastRegistry | None,
) -> ResearchDecision:
    return score_bound_research(
        cutoff_ns=request.cutoff_ns,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        request=request,
        forecasts=forecasts,
        pricing_batches=(pricing_batch,),
        contracts=(research_contract,),
        books=(book,),
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        open_positions=open_positions,
        research_mode="fixture",
        forecasting=forecasting,
        pricing=pricing,
        health=health,
        registry=registry,
        underlying_books=() if underlying is None else (underlying,),
    )


def _dump_session(
    *,
    request: ForecastRequest,
    forecasts: tuple[Forecast, ...],
    pricing_batch: PricingBatch,
    contract: OptionContract,
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    now_ns: int,
    now_mono_ns: int,
    open_positions: int,
    forecasting: ForecastingConfig,
    pricing: PricingConfig,
    health: ForecastHealth,
    emergency: bool = False,
) -> dict[str, object]:
    return {
        "request": request.model_dump(mode="json"),
        "run_id": request.run_id,
        "clock_domain_id": request.clock_domain,
        "emergency": emergency,
        "forecasts": [item.model_dump(mode="json") for item in forecasts],
        "pricing_batch": pricing_batch.model_dump(mode="json"),
        "contract": contract.model_dump(mode="json"),
        "fees": fees.model_dump(mode="json"),
        "cash": format(cash, "f"),
        "settled_cash": format(settled_cash, "f"),
        "daily_loss": format(daily_loss, "f"),
        "now_ns": now_ns,
        "now_mono_ns": now_mono_ns,
        "open_positions": open_positions,
        "forecasting": forecasting.model_dump(mode="json"),
        "pricing": pricing.model_dump(mode="json"),
        "health": {
            "epoch": health.epoch,
            "generation": health.generation,
            "stream_generation": health.stream_generation,
            "revision": health.revision,
            "clock_ok": health.clock_ok,
            "clock_domain": health.clock_domain,
            "run_id": health.run_id,
            "utc_ns": health.utc_ns,
            "mono_ns": health.mono_ns,
            "shutdown": health.shutdown,
        },
    }


def _load_session(publisher: LocalParquetPublisher) -> dict[str, object]:
    journal = Path(publisher.root) / "journal"
    legacy = journal / _LEGACY_SESSION_NAME
    files = _session_files(publisher)
    if legacy.is_file() and not files:
        raise RuntimeError("run-bound research session inputs are missing")
    if len(files) != 1:
        raise RuntimeError("durable research session inputs are missing or ambiguous")
    path = files[0]
    if path.stat().st_size > StorageBudgets(free_space_reserve_bytes=1).staging_max_bytes:
        raise RuntimeError("research session preflight exceeds staging cap")
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise RuntimeError("durable research session inputs are malformed")
    run_id = payload.get("run_id")
    if not isinstance(run_id, str) or path.name != f"{_SESSION_PREFIX}{run_id}{_SESSION_SUFFIX}":
        raise RuntimeError("durable research session run identity mismatch")
    if payload.get("clock_domain_id") is None:
        raise RuntimeError("durable research session clock identity is missing")
    if payload.get("synthetic") is True and payload.get("capture_provenance") == Provenance.REAL.value:
        raise RuntimeError("REAL session data cannot be serialized as synthetic")
    return payload


def _restore_runtime(payload: dict[str, object]) -> tuple[
    ForecastRequest,
    tuple[Forecast, ...],
    PricingBatch,
    OptionContract,
    VerifiedFeeSchedule,
    Decimal,
    Decimal,
    Decimal,
    int,
    int,
    int,
    ForecastingConfig,
    PricingConfig,
    ForecastHealthFence,
    ForecastRegistry,
]:
    request = ForecastRequest.model_validate(payload["request"])
    forecasts = tuple(Forecast.model_validate(item) for item in payload["forecasts"])  # type: ignore[index]
    batch = PricingBatch.model_validate(payload["pricing_batch"])
    contract = OptionContract.model_validate(payload["contract"])
    fees = VerifiedFeeSchedule.model_validate(payload["fees"])
    forecasting = ForecastingConfig.model_validate(payload["forecasting"])
    pricing = PricingConfig.model_validate(payload["pricing"])
    health = ForecastHealth(**payload["health"])  # type: ignore[arg-type]
    fence = ForecastHealthFence()
    fence.publish(health)
    registry = ForecastRegistry(health=fence)
    registry.publish_batch(
        forecasts,
        health=health,
        now_ns=int(payload["now_ns"]),
        now_mono_ns=int(payload["now_mono_ns"]),
        expected_digest=request.input_digest(),
        request=request,
    )
    return (
        request,
        forecasts,
        batch,
        contract,
        fees,
        Decimal(str(payload["cash"])),
        Decimal(str(payload["settled_cash"])),
        Decimal(str(payload["daily_loss"])),
        int(payload["now_ns"]),
        int(payload["now_mono_ns"]),
        int(payload["open_positions"]),
        forecasting,
        pricing,
        fence,
        registry,
    )


def _health_snapshot(health: ForecastHealth | ForecastHealthFence | None) -> ForecastHealth:
    snapshot = health.snapshot() if isinstance(health, ForecastHealthFence) else health
    if not isinstance(snapshot, ForecastHealth):
        raise RuntimeError("owner health fence unpublished")
    return snapshot


def _capture_pairs(
    *,
    publisher: LocalParquetPublisher,
    request: ForecastRequest,
    contract: OptionContract,
    observed_iv: Decimal | None,
    now_mono_ns: int,
    pairs: list[tuple[ResearchBook, ResearchBook | None]],
) -> None:
    capture = ProductionCapture(
        fence=publisher._fence,
        publisher=publisher,
        collection_enabled=False,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
        run_id=request.run_id,
        clock_domain_id=request.clock_domain,
    )
    producer = TrustedSyntheticProducer(publisher._fence)
    session_date = _session_date(request.cutoff_ns)
    sequence = 0
    for option_book, under_book in pairs:
        sequence += 1
        quote = _quote_from_book(
            producer,
            option_book,
            sequence=sequence,
            contract=contract,
            run_id=request.run_id,
            observed_iv=observed_iv,
            session_date=session_date,
        )
        under = None
        if under_book is not None:
            under = _underlying_from_book(
                producer,
                under_book,
                sequence=sequence,
                symbol=contract.underlying,
                run_id=request.run_id,
                session_date=session_date,
            )
        admitted: dict[str, object] = {
            "option_symbol": quote.instrument_id,
            "underlying_symbol": contract.underlying,
            "option_ref": {
                "dataset": "option_quotes",
                "run_id": request.run_id,
                "clock_domain_id": request.clock_domain,
                "sequence": sequence,
                "symbol": quote.instrument_id,
            },
            "option": {
                "available_ns": quote.available_ns,
                "implied_volatility": None
                if quote.implied_volatility is None
                else format(quote.implied_volatility, "f"),
            },
        }
        expected = [contract.instrument_id]
        missing: list[str] = []
        if under is not None:
            admitted["underlying_ref"] = {
                "dataset": "underlying_quotes",
                "run_id": request.run_id,
                "clock_domain_id": request.clock_domain,
                "sequence": sequence,
                "symbol": contract.underlying,
            }
            expected.append(contract.underlying)
        else:
            missing.append(contract.underlying)
        frame = producer.decision_frame(
            sequence=sequence,
            cutoff_ns=max(request.cutoff_ns, quote.available_ns),
            mono_ns=max(1, now_mono_ns),
            frame_kind=FrameKind.PAIRED if under is not None else FrameKind.NO_PAIR,
            expected_json=json.dumps(expected),
            admitted_json=json.dumps([admitted]),
            missing_json=json.dumps(missing),
            candle_refs_json="[]",
            run_id=request.run_id,
            clock_domain_id=request.clock_domain,
            session_date=session_date,
        )
        if under is not None:
            capture.enqueue_fixture(under)
        capture.enqueue_fixture(quote)
        capture.enqueue_fixture(frame)
    try:
        capture.drain_wait()
    finally:
        capture.close()


def _ref_key(ref: object) -> tuple[str, str, str, str, int]:
    if not isinstance(ref, dict):
        raise RuntimeError("stored capture ref is malformed")
    required = ("run_id", "clock_domain_id", "dataset", "symbol", "sequence")
    if any(ref.get(item) in (None, "") for item in required):
        raise RuntimeError("stored capture ref is missing composite identity")
    return (
        str(ref["run_id"]),
        str(ref["clock_domain_id"]),
        str(ref["dataset"]),
        str(ref["symbol"]),
        int(ref["sequence"]),
    )


def _quote_key(item: StoredOptionQuote | StoredUnderlyingQuote) -> tuple[str, str, str, str, int]:
    return (
        item.run_id,
        item.clock_domain_id,
        item.dataset,
        item.instrument_id,
        int(item.sequence),
    )


def _index_quotes(
    rows: list[StoredOptionQuote] | list[StoredUnderlyingQuote],
) -> dict[tuple[str, str, str, str, int], StoredOptionQuote | StoredUnderlyingQuote]:
    indexed: dict[tuple[str, str, str, str, int], StoredOptionQuote | StoredUnderlyingQuote] = {}
    for item in rows:
        key = _quote_key(item)
        if key in indexed:
            raise RuntimeError("duplicate capture identity invalidates replay")
        indexed[key] = item
    return indexed


def _load_pairs(
    publisher: LocalParquetPublisher,
    *,
    run_id: str,
    clock_domain_id: str,
) -> tuple[_QuotePair, ...]:
    loaded = load_committed(publisher.root, fence=publisher._fence)
    quotes = [
        item.record
        for item in loaded
        if isinstance(item.record, StoredOptionQuote)
        and item.record.run_id == run_id
        and item.record.clock_domain_id == clock_domain_id
    ]
    unders = [
        item.record
        for item in loaded
        if isinstance(item.record, StoredUnderlyingQuote)
        and item.record.run_id == run_id
        and item.record.clock_domain_id == clock_domain_id
    ]
    frames = [
        item.record
        for item in loaded
        if isinstance(item.record, StoredDecisionFrame)
        and item.record.run_id == run_id
        and item.record.clock_domain_id == clock_domain_id
    ]
    if not quotes or not frames:
        raise RuntimeError("cumulative cycle did not persist capture arrivals and frames")
    option_by_key = _index_quotes(quotes)
    under_by_key = _index_quotes(unders)
    arrivals = tuple(_arrival_from_quote(item) for item in sorted(quotes, key=lambda row: row.sequence))
    replay_frames = tuple(_frame_from_stored(item) for item in sorted(frames, key=lambda row: row.sequence))
    bound = exact_replay(frames=replay_frames, arrivals=arrivals)
    from optionsbeta.strategy.replay import _book_from_arrival, observational_pair_skew_ok

    pairs: list[_QuotePair] = []
    for stored, frame, bound_frame in zip(
        sorted(frames, key=lambda row: row.sequence),
        replay_frames,
        bound,
        strict=True,
    ):
        admitted_raw = json.loads(stored.admitted_json)
        if not isinstance(admitted_raw, list) or not admitted_raw:
            continue
        row = admitted_raw[0]
        if not isinstance(row, dict):
            raise RuntimeError("stored admitted membership is malformed")
        option_ref = row.get("option_ref")
        key = _ref_key(option_ref)
        if key[0] != run_id or key[1] != clock_domain_id or key[2] != "option_quotes":
            raise RuntimeError("stored option ref identity mismatch")
        option = option_by_key.get(key)
        if not isinstance(option, StoredOptionQuote):
            raise RuntimeError("stored option ref does not resolve")
        if option.available_ns > frame.cutoff_ns:
            raise RuntimeError("option availability after frame cutoff")
        if option_ref.get("available_ns") not in (None, option.available_ns) and int(option_ref["available_ns"]) != option.available_ns:
            raise RuntimeError("stored option availability mismatch")
        book = bound_frame.books[0]
        missing = set(frame.missing)
        underlying = None
        under_book = None
        skew_ok = False
        underlying_ref = row.get("underlying_ref")
        if stored.symbol in missing or (isinstance(row.get("underlying_symbol"), str) and row["underlying_symbol"] in missing):
            if underlying_ref is not None:
                raise RuntimeError("missing underlying cannot carry a stored underlying ref")
        elif underlying_ref is None:
            raise RuntimeError("complete pair is missing stored underlying ref")
        else:
            under_key = _ref_key(underlying_ref)
            if under_key[0] != run_id or under_key[1] != clock_domain_id or under_key[2] != "underlying_quotes":
                raise RuntimeError("stored underlying ref identity mismatch")
            resolved = under_by_key.get(under_key)
            if not isinstance(resolved, StoredUnderlyingQuote):
                raise RuntimeError("stored underlying ref does not resolve")
            if resolved.available_ns > frame.cutoff_ns:
                raise RuntimeError("underlying availability after frame cutoff")
            underlying = resolved
            option_arrival = _arrival_from_quote(option)
            under_arrival = _arrival_from_quote(underlying)
            skew_ok = observational_pair_skew_ok(option_arrival, under_arrival)
            under_book = _book_from_arrival(
                under_arrival,
                cutoff_ns=frame.cutoff_ns,
                skew_ok=skew_ok,
            )
            book = book.model_copy(update={"observational_skew_ok": skew_ok})
        pairs.append(
            _QuotePair(
                sequence=frame.sequence,
                option=option,
                underlying=underlying,
                book=book,
                under_book=under_book,
                cutoff_ns=frame.cutoff_ns,
                run_id=run_id,
                clock_domain_id=clock_domain_id,
            )
        )
    if not pairs:
        raise RuntimeError("durable frames have no bound quote pairs")
    return tuple(pairs)


def _load_candles(
    publisher: LocalParquetPublisher,
    *,
    run_id: str,
    clock_domain_id: str,
) -> tuple[StoredCandle, ...]:
    loaded = load_committed(publisher.root, fence=publisher._fence)
    return tuple(
        item.record
        for item in loaded
        if isinstance(item.record, StoredCandle)
        and item.record.run_id == run_id
        and item.record.clock_domain_id == clock_domain_id
    )


def _forecast_point(
    forecasts: tuple[Forecast, ...],
    *,
    model_name: str,
    target: TargetKind,
    horizon: int,
    instrument: str,
    target_timestamp_ns: int,
) -> Decimal | None:
    matches = [
        item
        for item in forecasts
        if item.model_name == model_name
        and item.target_variable is target
        and item.horizon_seconds == horizon
        and item.instrument_id == instrument
        and item.target_timestamp_ns == target_timestamp_ns
    ]
    if len(matches) != 1:
        return None
    point = matches[0].predicted_point if matches[0].predicted_point is not None else matches[0].predicted_median
    return None if point is None else Decimal(point)


def _aligned_pair(pairs: tuple[_QuotePair, ...], *, target_ns: int, instrument_id: str) -> _QuotePair | None:
    matches = [
        pair
        for pair in pairs
        if pair.book.available_ns == target_ns and pair.book.instrument_id == instrument_id
    ]
    if len(matches) != 1:
        return None
    return matches[0]


def _risk_breached(
    *,
    book: ResearchBook,
    filled_qty: int,
    consideration: Decimal,
    fees: VerifiedFeeSchedule,
    multiplier: int,
    daily_loss: Decimal,
) -> bool:
    if filled_qty <= 0:
        return False
    qty = Decimal(filled_qty)
    proceeds = Decimal(book.bid) * Decimal(multiplier) * qty - fees.per_contract_close * qty
    cost = consideration * Decimal(multiplier) + fees.per_contract_open * qty
    loss = cost - proceeds
    if loss < 0:
        loss = Decimal("0")
    daily_cap = (_STARTING_EQUITY * HARD_RISK_PCT) / Decimal("100")
    return daily_loss + loss >= daily_cap or loss >= daily_cap


def _book_fresh_at(book: ResearchBook, *, now_ns: int) -> bool:
    from optionsbeta.strategy.exit import _book_fresh

    return _book_fresh(book, now_ns=now_ns)


def _complete_pair(pair: _QuotePair) -> bool:
    return pair.under_book is not None and pair.book.observational_skew_ok


def _forecast_still_clears(
    *,
    later_request: ForecastRequest | None,
    later_forecasts: tuple[Forecast, ...] | None,
    later_pricing_batch: PricingBatch | None,
    later_health: ForecastHealth | ForecastHealthFence | None,
    later_registry: ForecastRegistry | None,
    research_contract: ResearchContract,
    pair: _QuotePair,
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    now_mono_ns: int,
    forecasting: ForecastingConfig | None,
    pricing: PricingConfig | None,
    held_horizon: int,
    research_mode: str = "fixture",
    score_now_ns: int | None = None,
) -> bool | None:
    """Re-score the held contract at the held horizon only.

    The score clock is ``score_now_ns`` when given, else the earliest causal
    clock at which the later batch is published (never the book stamp).
    Missing or unusable evidence returns None, not a forecast reversal.
    """
    if (
        later_request is None
        or later_forecasts is None
        or later_pricing_batch is None
        or later_health is None
        or pair.under_book is None
        or held_horizon <= 0
    ):
        return None
    if pair.book.instrument_id != research_contract.instrument_id:
        return None
    if pair.book.available_ns < later_request.cutoff_ns:
        return None
    stamps = [later_request.cutoff_ns, later_pricing_batch.publication_timestamp_ns]
    stamps.extend(item.publication_timestamp_ns for item in later_forecasts)
    if any(stamp is None for stamp in stamps):
        return None
    published_by = max(int(stamp) for stamp in stamps if stamp is not None)
    if score_now_ns is None:
        score_now_ns = published_by
    if score_now_ns < published_by:
        return None
    if not any(item.horizon_seconds == held_horizon for item in later_pricing_batch.comparisons):
        return None
    if not _observational_fresh_at(pair.book, now_ns=score_now_ns) or not _observational_fresh_at(
        pair.under_book, now_ns=score_now_ns
    ):
        return None
    decision = score_bound_research(
        cutoff_ns=later_request.cutoff_ns,
        now_ns=score_now_ns,
        now_mono_ns=now_mono_ns,
        request=later_request,
        forecasts=later_forecasts,
        pricing_batches=(later_pricing_batch,),
        contracts=(research_contract,),
        books=(pair.book,),
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        open_positions=0,
        research_mode=research_mode,
        forecasting=forecasting,
        pricing=pricing,
        health=later_health,
        registry=later_registry,
        underlying_books=(pair.under_book,),
        horizons=(held_horizon,),
    )
    if decision.kind.value != "RESEARCH_PAPER_CANDIDATE":
        if "complete" in " ".join(decision.reasons).lower() or decision.kind.value == "ABSTAIN":
            return None
        return False
    return (
        decision.instrument_id == research_contract.instrument_id
        and decision.horizon_seconds == held_horizon
    )


def _matching_candle_close(
    candles: tuple[StoredCandle, ...],
    *,
    symbol: str,
    target_ns: int,
    run_id: str,
    clock_domain_id: str,
) -> Decimal | None:
    matches = [
        item
        for item in candles
        if item.run_id == run_id
        and item.clock_domain_id == clock_domain_id
        and item.symbol == symbol
        and item.end_ns == target_ns
        and item.availability_ns >= item.end_ns
    ]
    if not matches:
        return None
    chosen = max(matches, key=lambda item: item.revision)
    return Decimal(chosen.close)


def _open_fill_from_ledger(
    *,
    entry: LimitIntent,
    ledger: LiquidityLedger,
    last: FillResult,
    fill_price: Decimal | None,
) -> FillResult:
    remaining = ledger.remaining_intent(entry)
    filled = entry.quantity - remaining
    if filled <= 0:
        return last
    status = FillStatus.FILLED if remaining == 0 else FillStatus.PARTIAL
    return FillResult(
        status=status,
        filled_qty=filled,
        remaining_qty=remaining,
        fill_price=fill_price if fill_price is not None else last.fill_price,
        liquidity_identity=last.liquidity_identity,
        reason="post-arrival limit fill" if remaining == 0 else "partial entry remains open after timeout",
    )


def _event_loop(
    *,
    pairs: tuple[_QuotePair, ...],
    request: ForecastRequest,
    forecasts: tuple[Forecast, ...],
    pricing_batch: PricingBatch,
    research_contract: ResearchContract,
    fees: VerifiedFeeSchedule,
    cash: Decimal,
    settled_cash: Decimal,
    daily_loss: Decimal,
    now_ns: int,
    now_mono_ns: int,
    open_positions: int,
    forecasting: ForecastingConfig | None,
    pricing: PricingConfig | None,
    health: ForecastHealth | ForecastHealthFence | None,
    registry: ForecastRegistry | None,
    emergency: bool = False,
    replayed: bool = False,
    candles: tuple[StoredCandle, ...] = (),
    later_request: ForecastRequest | None = None,
    later_forecasts: tuple[Forecast, ...] | None = None,
    later_pricing_batch: PricingBatch | None = None,
    later_health: ForecastHealth | ForecastHealthFence | None = None,
    later_registry: ForecastRegistry | None = None,
) -> ResearchCycleResult:
    decision_pair = min(pairs, key=lambda item: item.sequence)
    decision = _score(
        request=request,
        forecasts=forecasts,
        pricing_batch=pricing_batch,
        research_contract=research_contract,
        book=decision_pair.book,
        underlying=decision_pair.under_book,
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        open_positions=open_positions,
        forecasting=forecasting,
        pricing=pricing,
        health=health,
        registry=registry,
    )
    quotes = tuple(
        sorted(
            (item for item in pairs if item.sequence != decision_pair.sequence),
            key=lambda item: (item.book.available_ns, item.sequence),
        )
    )
    entry: LimitIntent | None = None
    fill: FillResult | None = None
    exit_reasons: tuple[ExitReason, ...] = ()
    exit_order: LimitIntent | None = None
    exit_fill: FillResult | None = None
    unresolved = False
    first_fill_ns: int | None = None
    entry_qty = 0
    entry_notional = Decimal("0")
    exit_qty = 0
    exit_notional = Decimal("0")
    entry_open = False
    exiting = False
    timeout_done = False
    last_complete: _QuotePair | None = None
    forecast_exit_evidence = "missing_later_complete_batch"
    horizon = int(decision.horizon_seconds or 0)
    last_submit = last_eligible_exit_submit_ns(
        session_or_contract_end_ns=research_contract.session_decision_end_ns,
        latency_ns=LATENCY_V1_NS,
        timeout_ns_span=TIMEOUT_V1_NS,
    )
    entry_ledger = LiquidityLedger()
    exit_ledger = LiquidityLedger()
    if decision.kind.value == "RESEARCH_PAPER_CANDIDATE":
        entry = entry_intent(
            decision,
            intent_id="cycle-entry",
            submit_ns=now_ns,
            latency_ns=LATENCY_V1_NS,
            timeout_ns=now_ns + TIMEOUT_V1_NS,
            decision_end_ns=research_contract.session_decision_end_ns,
        )
        entry_open = True

    def _try_exit(at_ns: int, pair: _QuotePair | None) -> None:
        nonlocal exit_reasons, exit_order, unresolved, exiting, entry, entry_open, forecast_exit_evidence
        if entry_qty <= 0 or first_fill_ns is None or exiting or unresolved:
            return
        if at_ns <= first_fill_ns:
            return
        complete = pair is not None and _complete_pair(pair) and _book_fresh_at(pair.book, now_ns=at_ns)
        book_pair = pair if complete else last_complete
        book_ok = (
            book_pair is not None
            and _complete_pair(book_pair)
            and _book_fresh_at(book_pair.book, now_ns=at_ns)
        )
        still_clears = None
        if book_ok and book_pair is not None:
            still_clears = _forecast_still_clears(
                later_request=later_request,
                later_forecasts=later_forecasts,
                later_pricing_batch=later_pricing_batch,
                later_health=later_health,
                later_registry=later_registry,
                research_contract=research_contract,
                pair=book_pair,
                fees=fees,
                cash=cash,
                settled_cash=settled_cash,
                daily_loss=daily_loss,
                now_mono_ns=now_mono_ns,
                forecasting=forecasting,
                pricing=pricing,
                held_horizon=horizon,
                score_now_ns=at_ns,
            )
            if still_clears is not None:
                forecast_exit_evidence = "evaluated_later_complete_batch"
        independent = independent_exit_reasons(
            now_ns=at_ns,
            entry_ns=first_fill_ns,
            horizon_seconds=horizon,
            session_decision_end_ns=research_contract.session_decision_end_ns,
            risk_breached=False
            if not book_ok or book_pair is None
            else _risk_breached(
                book=book_pair.book,
                filled_qty=entry_qty,
                consideration=entry_notional,
                fees=fees,
                multiplier=research_contract.multiplier,
                daily_loss=daily_loss,
            ),
            emergency=emergency,
            latency_ns=LATENCY_V1_NS,
            timeout_ns_span=TIMEOUT_V1_NS,
        )
        exit_reasons = independent + forecast_exit_reasons(still_clears=still_clears)
        if not exit_reasons:
            return
        if not book_ok or book_pair is None:
            unresolved = True
            return
        if entry is not None and entry_open:
            entry = entry.model_copy(update={"cancelled": True})
            simulate_limit_fill(
                entry,
                None,
                entry_ledger,
                now_ns=at_ns,
                session_or_contract_eligible=True,
            )
            entry_open = False
        try:
            exited = exit_intent(
                intent_id="cycle-exit",
                instrument_id=research_contract.instrument_id,
                quantity=entry_qty,
                book=book_pair.book,
                submit_ns=at_ns,
                latency_ns=LATENCY_V1_NS,
                timeout_ns=at_ns + TIMEOUT_V1_NS,
                decision_end_ns=research_contract.session_decision_end_ns,
                now_ns=at_ns,
            )
        except ValueError:
            unresolved = True
            return
        if isinstance(exited, UnresolvedExit):
            unresolved = True
            return
        exit_order = exited
        exiting = True

    qi = 0
    safety = 0
    while safety < 10_000:
        safety += 1
        next_quote_ns = quotes[qi].book.available_ns if qi < len(quotes) else None
        deadlines: list[tuple[str, int]] = []
        if entry is not None and entry_open and not timeout_done:
            deadlines.append(("timeout", entry.timeout_ns))
        if entry_qty > 0 and first_fill_ns is not None and not exiting and not unresolved:
            deadlines.append(("time", first_fill_ns + min(horizon, 900) * 1_000_000_000))
            deadlines.append(("session", last_submit))
        if exiting and exit_order is not None and exit_qty < entry_qty:
            deadlines.append(("exit_timeout", exit_order.timeout_ns))
        next_deadline = min(deadlines, key=lambda item: item[1]) if deadlines else None
        if next_quote_ns is None and next_deadline is None:
            break
        use_deadline = next_deadline is not None and (
            next_quote_ns is None or next_deadline[1] < next_quote_ns
        )
        if use_deadline and next_deadline is not None:
            kind, at_ns = next_deadline
            if kind == "timeout" and entry is not None:
                timeout_done = True
                timed = simulate_limit_fill(
                    entry,
                    None,
                    entry_ledger,
                    now_ns=entry.timeout_ns,
                    session_or_contract_eligible=True,
                )
                fill = _aggregate_fill(
                    filled_qty=entry_qty,
                    remaining_qty=entry.quantity - entry_qty,
                    consideration=entry_notional,
                    last=fill or timed,
                    complete=entry.quantity == entry_qty,
                )
                entry_open = False
                continue
            if kind == "exit_timeout" and exit_order is not None:
                simulate_limit_fill(
                    exit_order,
                    None,
                    exit_ledger,
                    now_ns=exit_order.timeout_ns,
                    session_or_contract_eligible=True,
                )
                if exit_qty < entry_qty:
                    unresolved = True
                    exit_fill = _aggregate_fill(
                        filled_qty=exit_qty,
                        remaining_qty=entry_qty - exit_qty,
                        consideration=exit_notional,
                        last=exit_fill,
                        complete=False,
                    )
                break
            _try_exit(at_ns, None)
            if unresolved or exiting:
                if unresolved:
                    break
                continue
            continue
        pair = quotes[qi]
        qi += 1
        now = pair.book.available_ns
        if _complete_pair(pair):
            last_complete = pair
        if entry is not None and entry_open and now < entry.timeout_ns and _complete_pair(pair):
            result = simulate_limit_fill(
                entry,
                pair.book,
                entry_ledger,
                now_ns=now,
                session_or_contract_eligible=True,
            )
            if result.status in {FillStatus.FILLED, FillStatus.PARTIAL} and result.filled_qty > 0:
                if first_fill_ns is None:
                    first_fill_ns = now
                if result.fill_price is None:
                    raise RuntimeError("causal fill is missing a fill price")
                entry_qty += result.filled_qty
                entry_notional += Decimal(result.fill_price) * Decimal(result.filled_qty)
                remaining = entry.quantity - entry_qty
                fill = _aggregate_fill(
                    filled_qty=entry_qty,
                    remaining_qty=remaining,
                    consideration=entry_notional,
                    last=result,
                    complete=remaining == 0,
                )
                if remaining == 0:
                    entry_open = False
            elif fill is None:
                fill = result
        if exiting and exit_order is not None and _complete_pair(pair):
            if pair.book.request_ns is None or pair.book.request_ns >= exit_order.arrival_ns:
                result = simulate_limit_fill(
                    exit_order,
                    pair.book,
                    exit_ledger,
                    now_ns=now,
                    session_or_contract_eligible=True,
                )
                if result.status in {FillStatus.FILLED, FillStatus.PARTIAL} and result.filled_qty > 0:
                    if result.fill_price is None:
                        raise RuntimeError("causal exit fill is missing a fill price")
                    exit_qty += result.filled_qty
                    exit_notional += Decimal(result.fill_price) * Decimal(result.filled_qty)
                    remaining = entry_qty - exit_qty
                    exit_fill = _aggregate_fill(
                        filled_qty=exit_qty,
                        remaining_qty=remaining,
                        consideration=exit_notional,
                        last=result,
                        complete=remaining == 0,
                    )
                    if remaining == 0:
                        break
        if next_deadline is not None and next_deadline[1] == now and next_deadline[0] in {"time", "session"}:
            _try_exit(now, pair)
            if unresolved:
                break
        elif entry_qty > 0 and not exiting and not unresolved and _complete_pair(pair):
            _try_exit(now, pair)
            if unresolved:
                break
    if entry is not None and entry_open and not timeout_done:
        timed = simulate_limit_fill(
            entry,
            None,
            entry_ledger,
            now_ns=entry.timeout_ns,
            session_or_contract_eligible=True,
        )
        fill = _aggregate_fill(
            filled_qty=entry_qty,
            remaining_qty=entry.quantity - entry_qty,
            consideration=entry_notional,
            last=fill or timed,
            complete=entry.quantity == entry_qty,
        )
        entry_open = False
        timeout_done = True
    if entry_qty > 0 and exit_qty < entry_qty:
        unresolved = True
    net = _net_cost(
        entry=fill,
        exit_fill=exit_fill,
        fees=fees,
        multiplier=research_contract.multiplier,
        entry_consideration=None if entry_qty <= 0 else entry_notional,
        exit_consideration=None if exit_qty <= 0 else exit_notional,
    )
    forecast_error = None
    no_change_mark_error = None
    current_iv_static_mark_error = None
    drift_mark_error = None
    structural_mark_error = None
    if fill is not None and fill.filled_qty > 0:
        marks = next((item for item in pricing_batch.comparisons if item.horizon_seconds == horizon), None)
        if marks is not None and marks.target_timestamp_ns is not None:
            target_ns = int(marks.target_timestamp_ns)
            aligned = _aligned_pair(pairs, target_ns=target_ns, instrument_id=research_contract.instrument_id)
            if aligned is not None:
                later_mid = (aligned.book.bid + aligned.book.ask) / Decimal(2)
                chronos_model = "chronos-2" if forecasting is None else forecasting.chronos_model
                chronos_point = _forecast_point(
                    forecasts,
                    model_name=chronos_model,
                    target=TargetKind.OBSERVED_MID,
                    horizon=horizon,
                    instrument=research_contract.instrument_id,
                    target_timestamp_ns=target_ns,
                )
                no_change_point = _forecast_point(
                    forecasts,
                    model_name="baseline-no-change",
                    target=TargetKind.OBSERVED_MID,
                    horizon=horizon,
                    instrument=research_contract.instrument_id,
                    target_timestamp_ns=target_ns,
                )
                if chronos_point is not None:
                    forecast_error = later_mid - chronos_point
                if no_change_point is not None:
                    no_change_mark_error = later_mid - no_change_point
                current_iv = pricing_batch.base.theoretical_price
                if current_iv is not None:
                    current_iv_static_mark_error = later_mid - Decimal(current_iv)
                if marks.structural_theoretical is not None:
                    structural_mark_error = later_mid - Decimal(marks.structural_theoretical)
            drift_forecast = next(
                (
                    item
                    for item in forecasts
                    if item.model_name == "baseline-drift"
                    and item.target_variable is TargetKind.UNDERLYING_CLOSE
                    and item.horizon_seconds == horizon
                    and item.instrument_id == request.symbol
                ),
                None,
            )
            if drift_forecast is not None:
                close = _matching_candle_close(
                    candles,
                    symbol=request.symbol,
                    target_ns=int(drift_forecast.target_timestamp_ns),
                    run_id=request.run_id,
                    clock_domain_id=request.clock_domain,
                )
                point = (
                    Decimal(drift_forecast.predicted_point)
                    if drift_forecast.predicted_point is not None
                    else (
                        None
                        if drift_forecast.predicted_median is None
                        else Decimal(drift_forecast.predicted_median)
                    )
                )
                if close is not None and point is not None:
                    drift_mark_error = close - point
    return ResearchCycleResult(
        decision=decision,
        fill=fill,
        replayed=replayed,
        replay_ask=decision_pair.book.ask if replayed else None,
        exit_fill=exit_fill,
        net_cost=net,
        replay_decision=decision if replayed else None,
        replay_fill=fill if replayed else None,
        replay_exit_fill=exit_fill if replayed else None,
        replay_net_cost=net if replayed else None,
        unresolved=unresolved,
        entry_intent=entry,
        exit_intent=exit_order,
        exit_reasons=exit_reasons,
        baseline_no_change_net=None,
        baseline_drift_net=None,
        forecast_error=forecast_error,
        no_change_mark_error=no_change_mark_error,
        current_iv_mark_error=None,
        current_iv_static_mark_error=current_iv_static_mark_error,
        drift_mark_error=drift_mark_error,
        structural_mark_error=structural_mark_error,
        entry_consideration=None if entry_qty <= 0 else entry_notional,
        exit_consideration=None if exit_qty <= 0 else exit_notional,
        forecast_exit_evidence=forecast_exit_evidence,
    )


def _journal_outcomes(
    publisher: LocalParquetPublisher,
    *,
    result: ResearchCycleResult,
    instrument_id: str,
    provenance: str,
    session_date: str,
    dataset: str,
    feed: str,
) -> None:
    journal = ResearchOutcomeJournal(publisher)
    extra = {"session_date": session_date, "dataset": dataset, "feed": feed}
    if result.decision.kind.value == "RESEARCH_PAPER_CANDIDATE":
        journal.record(
            kind="candidate",
            instrument_id=instrument_id,
            reason="frozen research candidate",
            provenance=provenance,
            **extra,
        )
    else:
        journal.record(
            kind="reject",
            instrument_id=instrument_id,
            reason=";".join(result.decision.reasons) or result.decision.kind.value,
            provenance=provenance,
            **extra,
        )
    if result.fill is None:
        journal.record(
            kind="no_fill",
            instrument_id=instrument_id,
            reason="no candidate entry",
            provenance=provenance,
            **extra,
        )
    elif result.fill.status in {FillStatus.FILLED, FillStatus.PARTIAL} and result.fill.filled_qty > 0:
        journal.record(
            kind="fill",
            instrument_id=instrument_id,
            reason="entry",
            provenance=provenance,
            filled_qty=str(result.fill.filled_qty),
            fill_price=format(result.fill.fill_price, "f") if result.fill.fill_price is not None else "",
            **extra,
        )
    else:
        journal.record(
            kind="no_fill",
            instrument_id=instrument_id,
            reason=result.fill.reason,
            provenance=provenance,
            **extra,
        )
    if result.exit_intent is not None:
        journal.record(
            kind="candidate",
            instrument_id=instrument_id,
            reason="exit:" + ",".join(item.value for item in result.exit_reasons),
            provenance=provenance,
            **extra,
        )
    if result.exit_fill is not None and result.exit_fill.status is FillStatus.FILLED:
        journal.record(
            kind="fill",
            instrument_id=instrument_id,
            reason="exit",
            provenance=provenance,
            filled_qty=str(result.exit_fill.filled_qty),
            fill_price=format(result.exit_fill.fill_price, "f") if result.exit_fill.fill_price is not None else "",
            **extra,
        )
    if result.net_cost is not None:
        journal.record(
            kind="cost",
            instrument_id=instrument_id,
            reason="round_trip_net",
            provenance=provenance,
            net_cost=format(result.net_cost, "f"),
            **extra,
        )
    if result.unresolved:
        journal.record_unresolved(
            instrument_id=instrument_id,
            reason="unresolved_exit",
            provenance=provenance,
            **extra,
        )


def run_research_cycle(
    *,
    publisher: LocalParquetPublisher,
    request: ForecastRequest | None = None,
    forecasts: tuple[Forecast, ...] | None = None,
    pricing_batch: PricingBatch | None = None,
    contract: OptionContract | None = None,
    book: ResearchBook | None = None,
    fees: VerifiedFeeSchedule | None = None,
    cash: Decimal | None = None,
    settled_cash: Decimal | None = None,
    daily_loss: Decimal | None = None,
    now_ns: int | None = None,
    now_mono_ns: int | None = None,
    open_positions: int = 0,
    forecasting: ForecastingConfig | None = None,
    pricing: PricingConfig | None = None,
    health: ForecastHealth | ForecastHealthFence | None = None,
    registry: ForecastRegistry | None = None,
    entry_book: ResearchBook | None = None,
    exit_book: ResearchBook | None = None,
    underlying_book: ResearchBook | None = None,
    entry_underlying: ResearchBook | None = None,
    exit_decision_book: ResearchBook | None = None,
    exit_decision_underlying: ResearchBook | None = None,
    exit_underlying: ResearchBook | None = None,
    extra_entry_book: ResearchBook | None = None,
    extra_entry_underlying: ResearchBook | None = None,
    extra_label_book: ResearchBook | None = None,
    extra_label_underlying: ResearchBook | None = None,
    extra_exit_book: ResearchBook | None = None,
    extra_exit_underlying: ResearchBook | None = None,
    publish_label_candle: bool = False,
    later_request: ForecastRequest | None = None,
    later_forecasts: tuple[Forecast, ...] | None = None,
    later_pricing_batch: PricingBatch | None = None,
    later_health: ForecastHealth | ForecastHealthFence | None = None,
    later_registry: ForecastRegistry | None = None,
    emergency: bool = False,
    replay_only: bool = False,
) -> ResearchCycleResult:
    require_writer_ownership(publisher)
    budgets = publisher.budgets or StorageBudgets(free_space_reserve_bytes=1)
    payload: dict[str, object] | None = None
    if replay_only:
        payload = _load_session(publisher)
        (
            request,
            forecasts,
            pricing_batch,
            contract,
            fees,
            cash,
            settled_cash,
            daily_loss,
            now_ns,
            now_mono_ns,
            open_positions,
            forecasting,
            pricing,
            health,
            registry,
        ) = _restore_runtime(payload)
        emergency = bool(payload.get("emergency"))
    else:
        if None in (
            request,
            forecasts,
            pricing_batch,
            contract,
            book,
            fees,
            cash,
            settled_cash,
            daily_loss,
            now_ns,
            now_mono_ns,
            forecasting,
            pricing,
        ):
            raise RuntimeError("original research cycle requires durable decision inputs")
        pairs_in: list[tuple[ResearchBook, ResearchBook | None]] = [(book, underlying_book)]
        if entry_book is not None:
            pairs_in.append((entry_book, entry_underlying))
        if extra_entry_book is not None:
            pairs_in.append((extra_entry_book, extra_entry_underlying))
        if exit_decision_book is not None:
            pairs_in.append((exit_decision_book, exit_decision_underlying))
        if exit_book is not None:
            pairs_in.append((exit_book, exit_underlying))
        if extra_exit_book is not None:
            pairs_in.append((extra_exit_book, extra_exit_underlying))
        if extra_label_book is not None:
            pairs_in.append((extra_label_book, extra_label_underlying))
        _capture_pairs(
            publisher=publisher,
            request=request,
            contract=contract,
            observed_iv=pricing_batch.observed.iv,
            now_mono_ns=now_mono_ns,
            pairs=pairs_in,
        )
        if publish_label_candle:
            target_ns = int(pricing_batch.comparisons[0].target_timestamp_ns)
            producer = TrustedSyntheticProducer(publisher._fence)
            candle = producer.candle(
                sequence=1,
                available_ns=target_ns,
                start_ns=target_ns - 60_000_000_000,
                end_ns=target_ns,
                run_id=request.run_id,
                clock_domain_id=request.clock_domain,
                symbol=request.symbol,
            )
            publisher.publish([candle])
    assert request is not None
    assert forecasts is not None
    assert pricing_batch is not None
    assert contract is not None
    assert fees is not None
    assert cash is not None
    assert settled_cash is not None
    assert daily_loss is not None
    assert now_ns is not None
    assert now_mono_ns is not None
    research_contract = _research_contract(contract, cutoff_ns=request.cutoff_ns)
    pairs = _load_pairs(
        publisher,
        run_id=request.run_id,
        clock_domain_id=request.clock_domain,
    )
    provenance = pairs[0].option.provenance
    feed = feed_for_record(pairs[0].option)
    if replay_only:
        assert payload is not None
        if str(payload.get("capture_provenance")) != provenance.value:
            raise RuntimeError("durable research session provenance mismatch")
        if payload.get("synthetic") is True and provenance is Provenance.REAL:
            raise RuntimeError("REAL session data cannot be serialized as synthetic")
        if str(payload.get("clock_domain_id")) != request.clock_domain:
            raise RuntimeError("durable research session clock identity mismatch")
    else:
        snapshot = _health_snapshot(health)
        dumped = _dump_session(
            request=request,
            forecasts=forecasts,
            pricing_batch=pricing_batch,
            contract=contract,
            fees=fees,
            cash=cash,
            settled_cash=settled_cash,
            daily_loss=daily_loss,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            open_positions=open_positions,
            forecasting=forecasting,
            pricing=pricing,
            health=snapshot,
            emergency=emergency,
        )
        dumped["capture_provenance"] = provenance.value
        dumped["dataset"] = pairs[0].option.dataset
        dumped["feed"] = feed
        dumped["synthetic"] = provenance is not Provenance.REAL
        if dumped["synthetic"] is True and provenance is Provenance.REAL:
            raise RuntimeError("REAL session data cannot be serialized as synthetic")
        if later_request is not None and later_forecasts is not None and later_pricing_batch is not None:
            later_snapshot = _health_snapshot(later_health)
            dumped["later_request"] = later_request.model_dump(mode="json")
            dumped["later_forecasts"] = [item.model_dump(mode="json") for item in later_forecasts]
            dumped["later_pricing_batch"] = later_pricing_batch.model_dump(mode="json")
            dumped["later_health"] = {
                "epoch": later_snapshot.epoch,
                "generation": later_snapshot.generation,
                "stream_generation": later_snapshot.stream_generation,
                "revision": later_snapshot.revision,
                "clock_ok": later_snapshot.clock_ok,
                "clock_domain": later_snapshot.clock_domain,
                "run_id": later_snapshot.run_id,
                "utc_ns": later_snapshot.utc_ns,
                "mono_ns": later_snapshot.mono_ns,
                "shutdown": later_snapshot.shutdown,
            }
            dumped["later_now_ns"] = later_request.cutoff_ns
            dumped["later_now_mono_ns"] = later_request.mono_ns
        with hold_writer(publisher.root):
            require_writer_ownership(publisher)
            _atomic_write_json(
                _session_path(publisher, request.run_id),
                dumped,
                max_bytes=budgets.staging_max_bytes,
            )
    if replay_only and payload is not None and payload.get("later_request") is not None:
        later_request = ForecastRequest.model_validate(payload["later_request"])
        later_forecasts = tuple(Forecast.model_validate(item) for item in payload.get("later_forecasts") or ())
        later_pricing_batch = PricingBatch.model_validate(payload["later_pricing_batch"])
        later_health = ForecastHealth(**payload["later_health"])  # type: ignore[arg-type]
        later_fence = ForecastHealthFence()
        later_fence.publish(later_health)
        later_health = later_fence
        later_registry = ForecastRegistry(health=later_fence)
        later_registry.publish_batch(
            later_forecasts,
            health=later_health.snapshot(),
            now_ns=int(payload.get("later_now_ns") or later_request.cutoff_ns),
            now_mono_ns=int(payload.get("later_now_mono_ns") or later_request.mono_ns),
            expected_digest=later_request.input_digest(),
            request=later_request,
        )
    candles = _load_candles(
        publisher,
        run_id=request.run_id,
        clock_domain_id=request.clock_domain,
    )
    result = _event_loop(
        pairs=pairs,
        request=request,
        forecasts=forecasts,
        pricing_batch=pricing_batch,
        research_contract=research_contract,
        fees=fees,
        cash=cash,
        settled_cash=settled_cash,
        daily_loss=daily_loss,
        now_ns=now_ns,
        now_mono_ns=now_mono_ns,
        open_positions=open_positions,
        forecasting=forecasting,
        pricing=pricing,
        health=health,
        registry=registry,
        emergency=emergency,
        replayed=replay_only,
        candles=candles,
        later_request=later_request,
        later_forecasts=later_forecasts,
        later_pricing_batch=later_pricing_batch,
        later_health=later_health,
        later_registry=later_registry,
    )
    if not replay_only:
        provenance = pairs[0].option.provenance.value
        feed = "OpenAPI REST" if pairs[0].option.request_ns is not None else "OpenAPI stream"
        _journal_outcomes(
            publisher,
            result=result,
            instrument_id=research_contract.instrument_id,
            provenance=provenance,
            session_date=pairs[0].option.session_date,
            dataset=pairs[0].option.dataset,
            feed=feed,
        )
    return result


_ = ReplayInvalid
