"""Routing-disabled read-only capacity diagnostic.

Uses the production Webull read-only source and the production full-load
preflight computation. It never writes a preflight success report, never starts
a paper owner, and never submits orders. Output contains aggregate counts,
latencies, identities, and rejection reasons. It does not contain quote prices.

Failed or slow batches are recorded and sampling continues until the sample
bound, a source fault, or the session deadline. A diagnostic result is not a
preflight GO.
"""

from __future__ import annotations

import resource
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from optionsbeta.activation.full_preflight import filter_frame_to_ready, run_full_load_preflight

CANDIDATE_COUNTS = (1, 2, 3, 4, 5)


def deterministic_subset(ready_ids: tuple[str, ...], count: int) -> tuple[str, ...] | None:
    """First ``count`` ready contracts in ready-set order, chosen before compute."""
    if count < 1 or len(ready_ids) < count:
        return None
    return tuple(ready_ids[:count])


def series_identity(frame: Any) -> list[dict[str, object]]:
    """Check that each candidate's request and series carry that candidate's identity."""
    rows: list[dict[str, object]] = []
    for item in (frame, *frame.cycle_candidates):
        contract_id = item.contract.instrument_id
        points = tuple(item.request.iv_series) + tuple(item.request.premium_series)
        rows.append(
            {
                "contract_id": contract_id,
                "request_contract_matches": item.request.contract_id == contract_id,
                "option_book_matches": item.option_book.instrument_id == contract_id,
                "series_points": len(points),
                "series_identity_matches": all(
                    point.contract_id == contract_id and point.instrument_id == contract_id
                    for point in points
                ),
                "request_mono_ns": item.request.mono_ns,
            }
        )
    return rows


def percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(q * (len(ordered) - 1)))))
    return round(ordered[index], 3)


def _stage_ms(measurements: dict[str, object]) -> dict[str, float]:
    stages: dict[str, float] = {}
    raw = measurements.get("stages_ns")
    if isinstance(raw, dict):
        for name, span in raw.items():
            if isinstance(span, (list, tuple)) and len(span) == 2:
                stages[str(name)] = round((int(span[1]) - int(span[0])) / 1_000_000, 3)
    return stages


def _book_age_ms(book: Any, now_ns: int) -> float | None:
    stamp = book.request_ns if book.request_ns is not None else book.receipt_ns
    if stamp is None:
        return None
    return round((now_ns - int(stamp)) / 1_000_000, 3)


def _age_ms(stamp: Any, now_ns: int) -> float | None:
    if stamp is None:
        return None
    return round((now_ns - int(stamp)) / 1_000_000, 3)


def _diagnostic_refresh(
    source,
    subset: tuple[str, ...],
    min_option_points: int,
    *,
    admitted_epoch: tuple[object, ...] | None = None,
):
    """New post-compute capture. The measured subset must still be ready."""
    from optionsbeta.activation.full_preflight import frame_capture_epoch

    source.require_authorized_session()
    sample = source.sample(now_ns=time.time_ns(), now_mono_ns=time.monotonic_ns())
    if sample is None:
        return None
    if admitted_epoch is not None and frame_capture_epoch(source, sample) != admitted_epoch:
        return None
    health = source.membership_health(
        now_ns=time.time_ns(),
        min_option_points=min_option_points,
        view=getattr(source, "last_view", None),
    )
    if not set(subset) <= set(health.ready_ids):
        return None
    admitted = filter_frame_to_ready(sample, subset)
    capture_fn = getattr(source, "capture_postcompute_books", None)
    if not callable(capture_fn):
        return admitted
    from optionsbeta.execution.postcompute_capture import wait_for_fresh_capture
    from optionsbeta.core.clock import SystemClock

    clock = SystemClock()
    capture = wait_for_fresh_capture(
        source,
        admitted,
        ready=subset,
        min_option_points=min_option_points,
        admitted_epoch=admitted_epoch,
        admission_mono_ns=clock.monotonic_ns(),
        admission_utc_ns=clock.utc_now_ns(),
        clock_utc_ns=clock.utc_now_ns,
        clock_mono_ns=clock.monotonic_ns,
    )
    return capture.frame


def summarize(rows: list[dict[str, object]]) -> dict[str, object]:
    by_count: dict[str, object] = {}
    for count in CANDIDATE_COUNTS:
        selected = [row for row in rows if row.get("candidate_count") == count and row.get("measured")]
        walls = [float(row["wall_ms"]) for row in selected if isinstance(row.get("wall_ms"), (int, float))]
        ages = [
            float(row["request_age_at_end_ms"])
            for row in selected
            if isinstance(row.get("request_age_at_end_ms"), (int, float))
        ]
        by_count[str(count)] = {
            "n": len(selected),
            "pipeline_ok": sum(1 for row in selected if row.get("pipeline_ok")),
            "unavailable": sum(
                1 for row in rows if row.get("candidate_count") == count and not row.get("measured")
            ),
            "wall_latency_ms": {
                "p50": percentile(walls, 0.50),
                "p95": percentile(walls, 0.95),
                "p99": percentile(walls, 0.99),
                "max": max(walls) if walls else None,
            },
            "request_age_at_end_ms": {
                "p50": percentile(ages, 0.50),
                "p95": percentile(ages, 0.95),
                "p99": percentile(ages, 0.99),
                "max": max(ages) if ages else None,
            },
            "request_age_within_2000ms": sum(1 for age in ages if 0 <= age <= 2000),
        }
    return by_count


def run_capacity_diagnostic(
    source: Any,
    *,
    forecasting: Any,
    pricing: Any,
    fees: Any,
    config: Any,
    clock: Any,
    shortlist: tuple[str, ...],
    kronos: Any,
    chronos: Any,
    git_head: str,
    inputs_path: str,
    attestation_path: str | None,
    deadline_ns: int,
    rounds: int,
    emit: Callable[..., None],
    risk_diagnostic: Any = None,
    models_root: Path | None = None,
    progress_interval_s: float = 30.0,
    poll_s: float = 0.5,
) -> dict[str, object]:
    """Warm up, then measure full-load batches for deterministic subsets of 1–5 contracts."""
    started = time.monotonic()
    last_progress: float | None = None
    warmup = None
    ready_for_measure = False
    stop_reason = "sample bound reached"
    while True:
        if time.time_ns() >= deadline_ns:
            stop_reason = "session deadline reached during warmup"
            break
        source.require_authorized_session()
        if getattr(source, "_runtime_error", None):
            stop_reason = f"source fault: {source._runtime_error}"
            break
        source.sample(now_ns=time.time_ns(), now_mono_ns=time.monotonic_ns())
        warmup = source.warmup_status(now_ns=time.time_ns(), min_option_points=forecasting.min_context_bars)
        now = time.monotonic()
        if last_progress is None or now - last_progress >= progress_interval_s:
            last_progress = now
            emit(
                "diagnostic_warmup",
                elapsed_s=round(now - started, 1),
                warmup=warmup.dump(),
                entries_enabled=False,
            )
        if warmup.state.value == "SESSION_INSUFFICIENT" and warmup.underlying_known:
            stop_reason = "SESSION_INSUFFICIENT during warmup"
            break
        health = source.membership_health(
            now_ns=time.time_ns(),
            min_option_points=forecasting.min_context_bars,
            view=getattr(source, "last_view", None),
        )
        if tuple(health.ready_ids):
            ready_for_measure = True
            break
        time.sleep(poll_s)

    rows: list[dict[str, object]] = []
    if not ready_for_measure:
        return {
            "status": "diagnostic_incomplete",
            "go": False,
            "reason": stop_reason,
            "warmup": None if warmup is None else warmup.dump(),
            "warmup_elapsed_s": round(time.monotonic() - started, 1),
            "measurements": [],
            "summary": summarize([]),
            "entries_enabled": False,
            "live_routing": False,
            "preflight_report_written": False,
        }

    for round_index in range(rounds):
        if time.time_ns() >= deadline_ns:
            stop_reason = "session deadline reached during diagnostic sampling"
            break
        if getattr(source, "_runtime_error", None):
            stop_reason = f"source fault: {source._runtime_error}"
            break
        for count in CANDIDATE_COUNTS:
            if time.time_ns() >= deadline_ns:
                stop_reason = "session deadline reached during diagnostic sampling"
                break
            source.require_authorized_session()
            frame = source.sample(now_ns=time.time_ns(), now_mono_ns=time.monotonic_ns())
            view = getattr(source, "last_view", None)
            health = source.membership_health(
                now_ns=time.time_ns(),
                min_option_points=forecasting.min_context_bars,
                view=view,
            )
            ready = tuple(health.ready_ids)
            subset = deterministic_subset(ready, count)
            base = {
                "round": round_index + 1,
                "candidate_count": count,
                "ready_count": len(ready),
                "entries_enabled": False,
            }
            if frame is None or subset is None:
                row = {
                    **base,
                    "measured": False,
                    "reason": "no sampled frame" if frame is None else f"fewer than {count} ready eligible contracts",
                    "subset": [] if subset is None else list(subset),
                }
                rows.append(row)
                emit("diagnostic_batch", **row)
                continue
            try:
                cycle = filter_frame_to_ready(frame, subset)
                from optionsbeta.activation.full_preflight import frame_capture_epoch, remember_filtered_epoch

                remember_filtered_epoch(source, frame, cycle)
                admitted_epoch = frame_capture_epoch(source, cycle)
            except ValueError as exc:
                row = {**base, "measured": False, "reason": str(exc), "subset": list(subset)}
                rows.append(row)
                emit("diagnostic_batch", **row)
                continue
            identity = series_identity(cycle)
            sample_mono = time.monotonic_ns()
            sample_utc = time.time_ns()
            request_age_before_ms = round((sample_mono - cycle.request.mono_ns) / 1_000_000, 3)
            book_ages = [
                {
                    "contract_id": item.contract.instrument_id,
                    "option_request_age_ms": _book_age_ms(item.option_book, sample_utc),
                    "underlying_request_age_ms": _book_age_ms(item.underlying_book, sample_utc),
                    "option_receipt_age_ms": _age_ms(getattr(item.option_book, "receipt_ns", None), sample_utc),
                    "underlying_receipt_age_ms": _age_ms(
                        getattr(item.underlying_book, "receipt_ns", None), sample_utc
                    ),
                    "option_quote_change_age_ms": _age_ms(
                        getattr(item.option_book, "quote_time_ns", None), sample_utc
                    ),
                    "request_mono_ns": item.request.mono_ns,
                    "request_cutoff_ns": getattr(item.request, "cutoff_ns", None),
                }
                for item in (cycle, *cycle.cycle_candidates)
            ]
            wall_started = time.perf_counter_ns()
            result = run_full_load_preflight(
                cycle,
                forecasting=forecasting,
                pricing=pricing,
                fees=fees,
                clock=clock,
                config=config,
                shortlist=subset,
                membership_shortlist=tuple(getattr(source, "shortlist", ()) or shortlist),
                models_root=models_root if models_root is not None else Path.cwd(),
                load_models=True,
                attestation_path=attestation_path,
                inputs_path=inputs_path,
                git_head=git_head,
                kronos=kronos,
                chronos=chronos,
                models_already_warm=True,
                risk_diagnostic=risk_diagnostic,
                refresh_frame=lambda subset=subset, admitted_epoch=admitted_epoch: _diagnostic_refresh(
                    source,
                    subset,
                    forecasting.min_context_bars,
                    admitted_epoch=admitted_epoch,
                ),
            )
            wall_ms = round((time.perf_counter_ns() - wall_started) / 1_000_000, 3)
            measurements = result.measurements
            end_mono = measurements.get("end_mono_ns")
            request_age_end = (
                round((int(end_mono) - cycle.request.mono_ns) / 1_000_000, 3)
                if isinstance(end_mono, int)
                else None
            )
            row = {
                **base,
                "measured": True,
                "subset": list(subset),
                "pipeline_ok": result.pipeline_ok,
                "success": result.success,
                "completed_contracts": result.completed_contracts,
                "decision_kind": result.decision_kind,
                "abstention_class": result.abstention_class,
                "reasons": list(result.reasons),
                "wall_ms": wall_ms,
                "stages_ms": _stage_ms(measurements),
                "request_age_before_compute_ms": request_age_before_ms,
                "request_age_at_end_ms": request_age_end,
                "book_request_ages": book_ages,
                "sample_utc_ns": sample_utc,
                "sample_mono_ns": sample_mono,
                "compute_end_mono_ns": end_mono,
                "quote_change_age_is_diagnostic_only": True,
                "identity": identity,
                "identity_ok": all(
                    item["request_contract_matches"]
                    and item["option_book_matches"]
                    and item["series_identity_matches"]
                    for item in identity
                ),
                "underlying_reuses": measurements.get("underlying_reuses"),
                "input_age_at_admission_ms": measurements.get("input_age_at_admission_ms"),
                "compute_and_queue_ms": measurements.get("compute_and_queue_ms"),
                "admission_to_validation_mono_ms": measurements.get("admission_to_validation_mono_ms"),
                "postcompute_refresh_revalidation_ms": measurements.get("postcompute_refresh_revalidation_ms"),
                "postcompute_quote_age_ms": measurements.get("postcompute_quote_age_ms"),
                "submit_time_quote_age_ms": measurements.get("submit_time_quote_age_ms"),
                "decision_compute_budget_ms": measurements.get("decision_compute_budget_ms"),
                "observation_freshness_ms": measurements.get("observation_freshness_ms"),
                "postcompute_refresh_reasons": measurements.get("postcompute_refresh_reasons"),
                "arrival_digest": result.digests.get("arrival_digest"),
                "ready_set_digest": result.digests.get("ready_set_digest"),
                "config_digest": result.digests.get("config_digest"),
            }
            rows.append(row)
            emit("diagnostic_batch", **row)
            time.sleep(poll_s)
        if stop_reason.startswith("session deadline") or stop_reason.startswith("source fault"):
            break

    usage = resource.getrusage(resource.RUSAGE_SELF)
    resources: dict[str, object] = {
        "max_rss_mb": round(usage.ru_maxrss / (1024 * 1024), 1),
        "user_cpu_s": round(usage.ru_utime, 3),
        "system_cpu_s": round(usage.ru_stime, 3),
    }
    try:
        import torch

        if torch.backends.mps.is_available():
            resources["mps_current_allocated_mb"] = round(torch.mps.current_allocated_memory() / (1024 * 1024), 1)
            resources["mps_driver_allocated_mb"] = round(torch.mps.driver_allocated_memory() / (1024 * 1024), 1)
    except Exception as exc:
        resources["mps_status"] = type(exc).__name__

    return {
        "status": "diagnostic_complete",
        "go": False,
        "note": "routing-disabled diagnostic evidence; not a preflight GO and not paper authorization",
        "reason": stop_reason,
        "rounds_requested": rounds,
        "warmup": None if warmup is None else warmup.dump(),
        "measurements": rows,
        "summary": summarize(rows),
        "resources": resources,
        "freshness_budget_ms": forecasting.request_max_age_ms,
        "observation_freshness_ms": 2000,
        "decision_compute_budget_ms": (
            None if config is None else config.session.decision_compute_budget_ms
        ),
        "backlog": "not exposed by the production read-only source",
        "clock": {
            "request_age": "monotonic clock; request.mono_ns compared with time.monotonic_ns()",
            "book_request_age": "UTC clock; book request or receipt timestamp compared with time.time_ns()",
            "restamped": False,
        },
        "entries_enabled": False,
        "live_routing": False,
        "preflight_report_written": False,
    }
