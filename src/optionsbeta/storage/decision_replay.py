"""Independent reconstruction of decision frames from committed storage.

Replay order is recorded ``frame_seq`` (``StoredDecisionFrame.sequence``) within
``run_id`` / ``clock_domain_id`` — never UTC cutoff alone. Missing referenced
observation rows invalidate the affected frame evaluation; no silent fill-in.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

from optionsbeta.storage.records import (
    FrameKind,
    StoredCandle,
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredRecord,
    StoredUnderlyingQuote,
)
from optionsbeta.storage.replay_loader import ReplayObservation, load_committed
from optionsbeta.storage.rights import RightsFence


@dataclass(frozen=True, slots=True)
class LiveDecisionView:
    """Oracle view captured from a live ``MarketRuntime.measure()`` sample."""

    frame_seq: int
    run_id: str
    clock_domain_id: str
    cutoff_ns: int
    mono_ns: int
    clock_ok: bool
    frame_kind: FrameKind
    expected_symbols: tuple[str, ...]
    admitted: tuple[dict[str, Any], ...]
    missing_symbols: tuple[str, ...]
    candle_refs: tuple[dict[str, Any], ...]
    gap_id: str | None = None
    stream_generation: int | None = None
    state_generation: int | None = None


@dataclass(frozen=True, slots=True)
class ReconstructedDecisionView:
    """Decision inputs/outputs reconstructed solely from committed storage."""

    frame_seq: int
    run_id: str
    clock_domain_id: str
    cutoff_ns: int
    mono_ns: int
    clock_ok: bool
    frame_kind: FrameKind
    expected_symbols: tuple[str, ...]
    admitted: tuple[dict[str, Any], ...]
    missing_symbols: tuple[str, ...]
    candle_refs: tuple[dict[str, Any], ...]
    evaluation_valid: bool
    invalidate_reason: str | None = None
    gap_id: str | None = None
    stream_generation: int | None = None
    state_generation: int | None = None


def load_decision_frames(
    root: Path,
    *,
    fence: RightsFence,
) -> list[StoredDecisionFrame]:
    """Load committed decision frames ordered by recorded frame sequence."""
    observations = load_committed(root, fence=fence)
    frames = [
        item.record
        for item in observations
        if isinstance(item.record, StoredDecisionFrame)
    ]
    frames.sort(
        key=lambda frame: (
            frame.run_id,
            frame.clock_domain_id,
            frame.sequence,
            frame.cutoff_ns,
        )
    )
    return frames


def observation_index(
    observations: Sequence[ReplayObservation],
) -> dict[tuple[str, str, str, int], StoredRecord]:
    """Index non-frame observations by (dataset, run_id, symbol, sequence)."""
    index: dict[tuple[str, str, str, int], StoredRecord] = {}
    for item in observations:
        record = item.record
        if isinstance(record, StoredDecisionFrame):
            continue
        key = (record.dataset, record.run_id, record.symbol, int(record.sequence))
        if key in index:
            raise ValueError(f"duplicate observation identity: {key}")
        index[key] = record
    return index


def reconstruct_frame(
    frame: StoredDecisionFrame,
    *,
    observations: Mapping[tuple[str, str, str, int], StoredRecord],
) -> ReconstructedDecisionView:
    """Independently rebuild one frame's decision view from stored rows."""
    expected = _parse_list(frame.expected_json)
    admitted_raw = _parse_list(frame.admitted_json)
    missing = _parse_list(frame.missing_json)
    candle_refs = _parse_list(frame.candle_refs_json)

    expected_symbols = tuple(sorted(str(item["symbol"]) for item in expected))
    missing_symbols = tuple(sorted(str(item["symbol"]) for item in missing))

    reconstructed_admitted: list[dict[str, Any]] = []
    for entry in admitted_raw:
        under_ref = entry.get("underlying_ref")
        opt_ref = entry.get("option_ref")
        if not isinstance(under_ref, dict) or not isinstance(opt_ref, dict):
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                "admitted entry missing row refs",
            )
        under = observations.get(_ref_key(under_ref))
        option = observations.get(_ref_key(opt_ref))
        if under is None or option is None:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                "missing referenced observation row",
            )
        if not isinstance(under, StoredUnderlyingQuote) or not isinstance(
            option, StoredOptionQuote
        ):
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                "referenced row type mismatch",
            )
        if under.cutoff_ns > frame.cutoff_ns or option.cutoff_ns > frame.cutoff_ns:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                "lookahead past frame cutoff",
            )
        reconstructed_admitted.append(
            {
                "option_symbol": option.symbol,
                "underlying_symbol": under.symbol,
                "stock": {
                    "source_ns": under.source_ns,
                    "request_ns": under.request_ns,
                    "receipt_ns": under.receipt_ns,
                    "available_ns": under.available_ns,
                    "bid": _dec_str(under.bid),
                    "ask": _dec_str(under.ask),
                    "bid_size": under.bid_size,
                    "ask_size": under.ask_size,
                    "observation_kind": under.observation_kind.value,
                },
                "option": {
                    "source_ns": option.source_ns,
                    "request_ns": option.request_ns,
                    "receipt_ns": option.receipt_ns,
                    "available_ns": option.available_ns,
                    "bid": _dec_str(option.bid),
                    "ask": _dec_str(option.ask),
                    "bid_size": option.bid_size,
                    "ask_size": option.ask_size,
                    "observation_kind": option.observation_kind.value,
                },
                "stream_generation": under.stream_generation,
                "state_generation": under.state_generation,
                "polling_revision": under.polling_revision,
            }
        )

    reconstructed_candles: list[dict[str, Any]] = []
    for ref in candle_refs:
        if ref.get("unchanged"):
            reconstructed_candles.append(dict(ref))
            continue
        sequence = ref.get("sequence")
        if sequence is None:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                "candle ref missing sequence",
            )
        key = (
            "candles",
            frame.run_id,
            str(ref["instrument_id"]),
            int(sequence),
        )
        candle = observations.get(key)
        if candle is None:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                "missing referenced candle row",
            )
        if not isinstance(candle, StoredCandle):
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                "candle ref type mismatch",
            )
        if candle.cutoff_ns > frame.cutoff_ns:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                "candle lookahead past frame cutoff",
            )
        if int(candle.revision) != int(ref["revision"]):
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                "candle revision mismatch vs frame ref",
            )
        reconstructed_candles.append(
            {
                "instrument_id": candle.instrument_id,
                "start_ns": candle.start_ns,
                "end_ns": candle.end_ns,
                "revision": candle.revision,
                "content_digest": ref.get("content_digest"),
                "sequence": candle.sequence,
                "unchanged": False,
                "receipt_ns": candle.receipt_ns,
                "available_ns": candle.available_ns,
            }
        )

    return ReconstructedDecisionView(
        frame_seq=int(frame.sequence),
        run_id=frame.run_id,
        clock_domain_id=frame.clock_domain_id,
        cutoff_ns=int(frame.cutoff_ns),
        mono_ns=int(frame.mono_ns),
        clock_ok=bool(frame.clock_ok),
        frame_kind=frame.frame_kind,
        expected_symbols=expected_symbols,
        admitted=tuple(reconstructed_admitted),
        missing_symbols=missing_symbols,
        candle_refs=tuple(reconstructed_candles),
        evaluation_valid=True,
        invalidate_reason=None,
        gap_id=frame.gap_id,
        stream_generation=frame.stream_generation,
        state_generation=frame.state_generation,
    )


def reconstruct_all(
    root: Path,
    *,
    fence: RightsFence,
) -> list[ReconstructedDecisionView]:
    observations = load_committed(root, fence=fence)
    index = observation_index(observations)
    frames = [
        item.record
        for item in observations
        if isinstance(item.record, StoredDecisionFrame)
    ]
    frames.sort(
        key=lambda frame: (
            frame.run_id,
            frame.clock_domain_id,
            frame.sequence,
            frame.cutoff_ns,
        )
    )
    return [reconstruct_frame(frame, observations=index) for frame in frames]


def views_equivalent(live: LiveDecisionView, reconstructed: ReconstructedDecisionView) -> bool:
    """Compare live oracle vs independently reconstructed decision view."""
    if not reconstructed.evaluation_valid:
        return False
    if (
        live.frame_seq != reconstructed.frame_seq
        or live.run_id != reconstructed.run_id
        or live.clock_domain_id != reconstructed.clock_domain_id
        or live.cutoff_ns != reconstructed.cutoff_ns
        or live.mono_ns != reconstructed.mono_ns
        or live.clock_ok != reconstructed.clock_ok
        or live.frame_kind != reconstructed.frame_kind
        or live.expected_symbols != reconstructed.expected_symbols
        or live.missing_symbols != reconstructed.missing_symbols
        or live.stream_generation != reconstructed.stream_generation
        or live.state_generation != reconstructed.state_generation
    ):
        return False
    if len(live.admitted) != len(reconstructed.admitted):
        return False
    live_by_symbol = {item["option_symbol"]: item for item in live.admitted}
    recon_by_symbol = {item["option_symbol"]: item for item in reconstructed.admitted}
    if set(live_by_symbol) != set(recon_by_symbol):
        return False
    quote_keys = (
        "source_ns",
        "request_ns",
        "receipt_ns",
        "available_ns",
        "bid",
        "ask",
        "bid_size",
        "ask_size",
    )
    for symbol, live_pair in live_by_symbol.items():
        recon_pair = recon_by_symbol[symbol]
        for side in ("stock", "option"):
            for key in quote_keys:
                if live_pair[side].get(key) != recon_pair[side].get(key):
                    return False
    # Candle refs are asserted when the live oracle supplied them (changed-content cases).
    if not live.candle_refs:
        return True
    live_candles = {
        (c["instrument_id"], c["start_ns"], c["end_ns"], c["revision"], c.get("content_digest"))
        for c in live.candle_refs
        if not c.get("unchanged")
    }
    recon_candles = {
        (c["instrument_id"], c["start_ns"], c["end_ns"], c["revision"], c.get("content_digest"))
        for c in reconstructed.candle_refs
        if not c.get("unchanged")
    }
    return live_candles == recon_candles


def live_view_from_coverage(
    coverage: Any,
    *,
    frame_seq: int,
    run_id: str,
    clock_domain_id: str,
    frame_kind: FrameKind,
    expected_symbols: Sequence[str],
    candle_refs: Sequence[Mapping[str, Any]] = (),
    gap_id: str | None = None,
) -> LiveDecisionView:
    """Build a live oracle directly from ``DualCoverage`` (not from stored JSON)."""
    from optionsbeta.core.schemas import OptionQuote, UnderlyingQuote

    admitted: list[dict[str, Any]] = []
    stream_generation: int | None = None
    state_generation: int | None = None
    for snap in coverage.observational:
        stock = snap.stock
        option = snap.option
        if not isinstance(stock.quote, UnderlyingQuote) or not isinstance(
            option.quote, OptionQuote
        ):
            continue
        stream_generation = snap.stream_generation
        state_generation = snap.generation
        admitted.append(
            {
                "option_symbol": option.quote.symbol,
                "underlying_symbol": stock.quote.symbol,
                "stock": {
                    "source_ns": stock.quote.timestamp_ns,
                    "request_ns": stock.requested_ns,
                    "receipt_ns": stock.received_ns,
                    "available_ns": int(stock.available_ns or stock.received_ns),
                    "bid": _dec_str(stock.quote.bid),
                    "ask": _dec_str(stock.quote.ask),
                    "bid_size": stock.quote.bid_size,
                    "ask_size": stock.quote.ask_size,
                },
                "option": {
                    "source_ns": option.quote.timestamp_ns,
                    "request_ns": option.requested_ns,
                    "receipt_ns": option.received_ns,
                    "available_ns": int(option.available_ns or option.received_ns),
                    "bid": _dec_str(option.quote.bid),
                    "ask": _dec_str(option.quote.ask),
                    "bid_size": option.quote.bid_size,
                    "ask_size": option.quote.ask_size,
                },
                "stream_generation": snap.stream_generation,
                "state_generation": snap.generation,
                "polling_revision": snap.revision,
            }
        )
    admitted_symbols = {item["option_symbol"] for item in admitted}
    missing = tuple(sorted(symbol for symbol in expected_symbols if symbol not in admitted_symbols))
    return LiveDecisionView(
        frame_seq=frame_seq,
        run_id=run_id,
        clock_domain_id=clock_domain_id,
        cutoff_ns=int(coverage.cutoff_ns),
        mono_ns=int(coverage.mono_ns),
        clock_ok=bool(coverage.clock_ok),
        frame_kind=frame_kind,
        expected_symbols=tuple(sorted(expected_symbols)),
        admitted=tuple(admitted),
        missing_symbols=missing,
        candle_refs=tuple(dict(item) for item in candle_refs),
        gap_id=gap_id,
        stream_generation=stream_generation,
        state_generation=state_generation,
    )


def _invalid(
    frame: StoredDecisionFrame,
    expected_symbols: tuple[str, ...],
    missing_symbols: tuple[str, ...],
    candle_refs: list[dict[str, Any]],
    reason: str,
) -> ReconstructedDecisionView:
    return ReconstructedDecisionView(
        frame_seq=int(frame.sequence),
        run_id=frame.run_id,
        clock_domain_id=frame.clock_domain_id,
        cutoff_ns=int(frame.cutoff_ns),
        mono_ns=int(frame.mono_ns),
        clock_ok=bool(frame.clock_ok),
        frame_kind=frame.frame_kind,
        expected_symbols=expected_symbols,
        admitted=(),
        missing_symbols=missing_symbols,
        candle_refs=tuple(candle_refs),
        evaluation_valid=False,
        invalidate_reason=reason,
        gap_id=frame.gap_id,
        stream_generation=frame.stream_generation,
        state_generation=frame.state_generation,
    )


def _parse_list(raw: str) -> list[dict[str, Any]]:
    value = json.loads(raw)
    if not isinstance(value, list):
        raise ValueError("decision frame JSON payload must be a list")
    out: list[dict[str, Any]] = []
    for item in value:
        if not isinstance(item, dict):
            raise ValueError("decision frame JSON list items must be objects")
        out.append(item)
    return out


def _ref_key(ref: Mapping[str, Any]) -> tuple[str, str, str, int]:
    return (
        str(ref["dataset"]),
        str(ref["run_id"]),
        str(ref["symbol"]),
        int(ref["sequence"]),
    )


def _dec_str(value: object) -> str | None:
    if value is None:
        return None
    from decimal import Decimal

    return format(Decimal(str(value)), "f")
