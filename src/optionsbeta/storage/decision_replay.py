"""Independent reconstruction of decision frames from committed storage.

Replay order is recorded ``frame_seq`` (``StoredDecisionFrame.sequence``) within
``run_id`` / ``clock_domain_id`` — never UTC cutoff alone. Missing referenced
observation rows or missing frame sequences invalidate evaluation; no silent fill-in.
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
    decimal_to_str,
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
    lost_before: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class ReconstructionReport:
    """Full reconstruction plus integrity of the frame sequence continuum."""

    views: tuple[ReconstructedDecisionView, ...]
    missing_frame_sequences: tuple[int, ...]
    lost_intervals: tuple[tuple[int, int], ...]
    frames_attempted: int | None = None
    termination: str = "unknown"  # closed | unknown | incomplete

    @property
    def sequence_complete(self) -> bool:
        return self.termination == "closed" and not self.missing_frame_sequences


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


def missing_sequences(
    present: Sequence[int],
    *,
    attempted: int | None = None,
) -> tuple[int, ...]:
    """Detect missing frame sequences including leading/trailing losses."""
    if not present and attempted is None:
        return ()
    present_set = set(int(x) for x in present)
    if attempted is not None:
        upper = max(attempted, max(present_set) if present_set else 0)
        expected = range(1, upper + 1)
    elif present_set:
        expected = range(1, max(present_set) + 1)
    else:
        return ()
    return tuple(seq for seq in expected if seq not in present_set)


def lost_intervals(missing: Sequence[int]) -> tuple[tuple[int, int], ...]:
    if not missing:
        return ()
    ordered = sorted(missing)
    start = ordered[0]
    prev = ordered[0]
    out: list[tuple[int, int]] = []
    for seq in ordered[1:]:
        if seq == prev + 1:
            prev = seq
            continue
        out.append((start, prev))
        start = prev = seq
    out.append((start, prev))
    return tuple(out)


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
    lost_before = _parse_lost_before(frame.lost_before_json)
    storage_losses = _parse_list(frame.storage_loss_json)

    expected_symbols = tuple(sorted(str(item["symbol"]) for item in expected))
    missing_symbols = tuple(sorted(str(item["symbol"]) for item in missing))

    if storage_losses:
        return _invalid(
            frame,
            expected_symbols,
            missing_symbols,
            candle_refs,
            lost_before,
            "storage dependency loss",
        )

    reconstructed_admitted: list[dict[str, Any]] = []
    for entry in admitted_raw:
        if entry.get("enqueue_status") == "dropped":
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "storage dependency loss",
            )
        under_ref = entry.get("underlying_ref")
        opt_ref = entry.get("option_ref")
        if not isinstance(under_ref, dict) or not isinstance(opt_ref, dict):
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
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
                lost_before,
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
                lost_before,
                "referenced row type mismatch",
            )
        if under.cutoff_ns > frame.cutoff_ns or option.cutoff_ns > frame.cutoff_ns:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "lookahead past frame cutoff",
            )
        if under.clock_domain_id != frame.clock_domain_id or option.clock_domain_id != frame.clock_domain_id:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "clock domain mismatch vs frame",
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
        if ref.get("enqueue_status") == "dropped":
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "candle enqueue dropped; frame evaluation invalid",
            )
        sequence = ref.get("sequence")
        if sequence is None:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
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
                lost_before,
                "missing referenced candle row",
            )
        if not isinstance(candle, StoredCandle):
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "candle ref type mismatch",
            )
        if candle.cutoff_ns > frame.cutoff_ns:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "candle lookahead past frame cutoff",
            )
        if candle.clock_domain_id != frame.clock_domain_id:
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "candle clock domain mismatch",
            )
        if int(candle.revision) != int(ref["revision"]):
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "candle revision mismatch vs frame ref",
            )
        if int(candle.start_ns) != int(ref["start_ns"]) or int(candle.end_ns) != int(ref["end_ns"]):
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "candle interval mismatch vs frame ref",
            )
        computed = candle_row_content_digest(candle)
        if computed != str(ref.get("content_digest")):
            return _invalid(
                frame,
                expected_symbols,
                missing_symbols,
                candle_refs,
                lost_before,
                "candle content digest mismatch vs stored row",
            )
        reconstructed_candles.append(
            {
                "instrument_id": candle.instrument_id,
                "start_ns": candle.start_ns,
                "end_ns": candle.end_ns,
                "revision": candle.revision,
                "content_digest": computed,
                "sequence": candle.sequence,
                "unchanged": bool(ref.get("unchanged")),
                "receipt_ns": candle.receipt_ns,
                "available_ns": candle.available_ns,
                "clock_domain_id": candle.clock_domain_id,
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
        lost_before=lost_before,
    )


def reconstruct_from_observations(
    observations: Sequence[ReplayObservation],
    *,
    frames_attempted: int | None = None,
    run_id: str | None = None,
    clock_domain_id: str | None = None,
) -> ReconstructionReport:
    """Reconstruct one run/domain continuum from already-loaded observations.

    Multi-run/domain stores are rejected unless ``run_id`` and
    ``clock_domain_id`` select a single group — a later closed group must not
    mask an earlier unclosed one via a flat termination flag.
    """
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
    by_group: dict[tuple[str, str], list[StoredDecisionFrame]] = {}
    for frame in frames:
        by_group.setdefault((frame.run_id, frame.clock_domain_id), []).append(frame)

    if (run_id is None) ^ (clock_domain_id is None):
        raise ValueError("run_id and clock_domain_id must be provided together")
    if run_id is not None and clock_domain_id is not None:
        key = (run_id, clock_domain_id)
        if key not in by_group:
            if by_group:
                raise ValueError(
                    f"no decision frames for run_id={run_id!r} clock_domain_id={clock_domain_id!r}"
                )
            # Empty store: allow selection while polling for first commit.
            if frames_attempted and frames_attempted > 0:
                missing = tuple(range(1, frames_attempted + 1))
                return ReconstructionReport(
                    views=(),
                    missing_frame_sequences=missing,
                    lost_intervals=lost_intervals(missing),
                    frames_attempted=frames_attempted,
                    termination="incomplete",
                )
            return ReconstructionReport(
                views=(),
                missing_frame_sequences=(),
                lost_intervals=(),
                frames_attempted=frames_attempted,
                termination="unknown",
            )
        selected_groups = {key: by_group[key]}
    elif len(by_group) > 1:
        raise ValueError(
            "ambiguous multi-run/domain reconstruction; pass run_id and clock_domain_id"
        )
    else:
        selected_groups = by_group

    group_frames = next(iter(selected_groups.values()), [])
    measure_frames = [frame for frame in group_frames if not frame.run_closed]
    views = tuple(reconstruct_frame(frame, observations=index) for frame in measure_frames)

    missing: list[int] = []
    termination = "unknown"
    attempted_resolved = frames_attempted

    if not group_frames:
        if frames_attempted and frames_attempted > 0:
            missing = list(range(1, frames_attempted + 1))
            termination = "incomplete"
            attempted_resolved = frames_attempted
        return ReconstructionReport(
            views=(),
            missing_frame_sequences=tuple(missing),
            lost_intervals=lost_intervals(tuple(missing)),
            frames_attempted=attempted_resolved,
            termination=termination,
        )

    watermarks = [frame for frame in group_frames if frame.run_closed]
    measures = measure_frames
    present = [int(frame.sequence) for frame in measures]
    if watermarks:
        attempted = max(int(frame.attempted_so_far) for frame in watermarks)
        termination = "closed"
        # Watermark lost_before covers trailing/all-dropped measure sequences.
        for frame in watermarks:
            for start, end in _parse_lost_before_intervals(frame.lost_before_json):
                for seq in range(start, end + 1):
                    if seq not in present and seq not in missing:
                        missing.append(seq)
    else:
        attempted = max(
            (int(frame.attempted_so_far) for frame in measures),
            default=frames_attempted,
        )
        if attempted is not None and (not measures or max(present, default=0) < attempted):
            termination = "incomplete"
        else:
            termination = "unknown"
    if frames_attempted is not None:
        attempted = max(attempted or 0, frames_attempted)
    attempted_resolved = attempted
    group_missing = list(missing_sequences(present, attempted=attempted))
    for frame in measures:
        for start, end in _parse_lost_before_intervals(frame.lost_before_json):
            for seq in range(start, end + 1):
                if seq not in present and seq not in group_missing:
                    group_missing.append(seq)
    for seq in missing:
        if seq not in group_missing:
            group_missing.append(seq)
    missing = group_missing

    missing_sorted = tuple(sorted(set(missing)))
    if termination == "closed" and missing_sorted:
        termination = "incomplete"
    return ReconstructionReport(
        views=views,
        missing_frame_sequences=missing_sorted,
        lost_intervals=lost_intervals(missing_sorted),
        frames_attempted=attempted_resolved,
        termination=termination,
    )


def reconstruct_all(
    root: Path,
    *,
    fence: RightsFence,
    frames_attempted: int | None = None,
    run_id: str | None = None,
    clock_domain_id: str | None = None,
) -> ReconstructionReport:
    """Reconstruct one run/domain continuum from a local committed store."""
    observations = load_committed(root, fence=fence)
    return reconstruct_from_observations(
        observations,
        frames_attempted=frames_attempted,
        run_id=run_id,
        clock_domain_id=clock_domain_id,
    )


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
        or live.gap_id != reconstructed.gap_id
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
            live_kind = live_pair[side].get("observation_kind")
            if live_kind is not None and live_kind != recon_pair[side].get("observation_kind"):
                return False
        if live_pair.get("stream_generation") != recon_pair.get("stream_generation"):
            return False
        if live_pair.get("state_generation") != recon_pair.get("state_generation"):
            return False
        if live_pair.get("polling_revision") != recon_pair.get("polling_revision"):
            return False
    # Candle content identity from runtime OHLC digests; durable sequence is
    # validated in reconstruct_frame against stored rows.
    def _content_key(c: Mapping[str, Any]) -> tuple:
        return (
            str(c["instrument_id"]),
            int(c["start_ns"]),
            int(c["end_ns"]),
            c.get("content_digest"),
        )

    live_candles = {
        _content_key(c)
        for c in live.candle_refs
        if c.get("enqueue_status") != "dropped"
    }
    recon_candles = {_content_key(c) for c in reconstructed.candle_refs}
    if not live_candles:
        return not recon_candles
    if live_candles != recon_candles:
        return False
    for c in live.candle_refs:
        if c.get("sequence") is None:
            continue
        match = next(
            (
                r
                for r in reconstructed.candle_refs
                if _content_key(r) == _content_key(c)
            ),
            None,
        )
        if match is None or int(match["sequence"]) != int(c["sequence"]):
            return False
    return True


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
                    "observation_kind": None,  # filled by bridge path; compare when present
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
                    "observation_kind": None,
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
    lost_before: tuple[int, ...],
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
        lost_before=lost_before,
    )


def _parse_list(raw: str) -> list[dict[str, Any]]:
    value = json.loads(raw or "[]")
    if not isinstance(value, list):
        raise ValueError("decision frame JSON payload must be a list")
    out: list[dict[str, Any]] = []
    for item in value:
        if not isinstance(item, dict):
            raise ValueError("decision frame JSON list items must be objects")
        out.append(item)
    return out


def _parse_lost_before(raw: str) -> tuple[int, ...]:
    """Flatten lost-before intervals or legacy int lists into sequence numbers."""
    seqs: list[int] = []
    for start, end in _parse_lost_before_intervals(raw):
        seqs.extend(range(start, end + 1))
    return tuple(seqs)


def _parse_lost_before_intervals(raw: str) -> list[tuple[int, int]]:
    value = json.loads(raw or "[]")
    if not isinstance(value, list):
        return []
    out: list[tuple[int, int]] = []
    for item in value:
        if isinstance(item, (list, tuple)) and len(item) == 2:
            out.append((int(item[0]), int(item[1])))
        elif isinstance(item, int):
            out.append((item, item))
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


def candle_row_content_digest(candle: StoredCandle) -> str:
    import hashlib

    payload = {
        "open": decimal_to_str(candle.open),
        "high": decimal_to_str(candle.high),
        "low": decimal_to_str(candle.low),
        "close": decimal_to_str(candle.close),
        "volume": decimal_to_str(candle.volume),
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()
