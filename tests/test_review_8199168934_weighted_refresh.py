"""Genuine model inference with causal quote arrivals during compute.

Requires OPTIONSBETA_FORECAST_WEIGHTS=1. Controlled fixtures only; not paper GO.
Quote stamps follow an in-session clock that advances with actual wall time.
"""

from __future__ import annotations

import os
import threading
import time
from datetime import date
from pathlib import Path

import pytest

from test_review_7876059189_evidence import _attestation, _fees, _inputs, _pricing
from test_review_8040517915_discovery_search import _contract
from test_review_8162370313_membership_stabilization import _context_bars
from test_review_8164622963_integration import _option_obs, _runtime_sample

from optionsbeta.activation.full_preflight import frame_capture_epoch, run_full_load_preflight, warm_models
from optionsbeta.activation.review import current_git_head
from optionsbeta.config import load_config
from optionsbeta.execution.real_source import WebullReadOnlySource
from optionsbeta.market_data.sessions import MINUTE, instant
from optionsbeta.operator.__main__ import _postcompute_refresh

WEIGHTS = os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") == "1"


class _SessionClock:
    """In-session UTC that advances with real monotonic/wall elapsed time."""

    def __init__(self, start_utc_ns: int) -> None:
        self._start_utc_ns = start_utc_ns
        self._start_wall_ns = time.time_ns()
        self._start_mono_ns = time.monotonic_ns()

    def utc_now_ns(self) -> int:
        return self._start_utc_ns + (time.time_ns() - self._start_wall_ns)

    def monotonic_ns(self) -> int:
        return time.monotonic_ns() - self._start_mono_ns


@pytest.mark.skipif(not WEIGHTS, reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 after explicit pinned download")
def test_weighted_postcompute_refresh_uses_causal_arrivals_during_inference(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPTIONSBETA_OWNER_ATTESTATION_PATH", str(_attestation(tmp_path / "attestation.txt")))
    contract = _contract("AAPL261231C00100000", "100", expiry=date(2026, 12, 31))
    # Context-bar helper is pinned to the December 24 session used by neighboring fixtures.
    source = WebullReadOnlySource(shortlist=(contract.instrument_id,))
    source._connected = True
    clock = _SessionClock(instant(date(2026, 12, 24), 11, 0))
    config = load_config("config/system.yaml")
    forecasting = config.forecasting.model_copy(update={"enabled": True})
    kronos, chronos, reasons = warm_models(forecasting, models_root=Path(__file__).resolve().parents[1])
    assert not reasons and kronos is not None and chronos is not None
    cutoff = clock.utc_now_ns()
    for index in range(33):
        now = cutoff - (32 - index) * MINUTE
        source._ingest_snapshot(
            type(
                "S",
                (),
                {
                    "contract": contract,
                    "option": _option_obs(contract, now_ns=now, bid="0.20", ask="0.22"),
                    "cutoff_ns": now,
                },
            )()
        )
        source._series_admission[contract.instrument_id] = 1
    runtime, _ = _runtime_sample(
        contract,
        cutoff=cutoff,
        bars=_context_bars(cutoff),
        bid="0.20",
        ask="0.22",
        generation=2,
        mono_ns=clock.monotonic_ns(),
    )
    source._runtime = runtime
    frame = source.sample(now_ns=clock.utc_now_ns(), now_mono_ns=clock.monotonic_ns())
    assert frame is not None
    forecasting = forecasting.model_copy(update={"context_bars": len(frame.request.candles)})
    admitted_request = frame.request
    arrivals = {"n": 0}
    stop_arrivals = threading.Event()

    def _advance() -> None:
        generation = 3
        while not stop_arrivals.wait(0.5):
            now = clock.utc_now_ns()
            updated, _ = _runtime_sample(
                contract,
                cutoff=now,
                bars=_context_bars(now),
                bid="0.21",
                ask="0.23",
                generation=generation,
                mono_ns=clock.monotonic_ns(),
            )
            source._runtime = updated
            arrivals["n"] += 1
            generation += 1

    worker = threading.Thread(target=_advance, name="causal-arrival", daemon=True)
    worker.start()
    admitted_epoch = frame_capture_epoch(source, frame)
    started = time.perf_counter()

    def _refresh_after_observed_compute(kwargs):
        # Age admitted books past 2 s while remaining inside the original 5 s budget.
        admission_mono = kwargs.get("admission_mono_ns") or clock.monotonic_ns()
        target = admission_mono + 2_200_000_000
        while clock.monotonic_ns() < target:
            time.sleep(0.01)
        return _postcompute_refresh(
            source,
            frame,
            (contract.instrument_id,),
            forecasting.min_context_bars,
            admitted_epoch=admitted_epoch,
            admission_mono_ns=kwargs.get("admission_mono_ns"),
            admission_utc_ns=kwargs.get("admission_utc_ns"),
            clock=kwargs.get("clock"),
        )

    result = run_full_load_preflight(
        frame,
        forecasting=forecasting,
        pricing=_pricing(),
        fees=_fees(),
        clock=clock,
        config=config,
        shortlist=(contract.instrument_id,),
        membership_shortlist=(contract.instrument_id,),
        inputs_path=str(_inputs(tmp_path / "inputs.txt")),
        git_head=current_git_head(),
        kronos=kronos,
        chronos=chronos,
        models_already_warm=True,
        refresh_frame=lambda **kwargs: _refresh_after_observed_compute(kwargs),
    )
    stop_arrivals.set()
    worker.join(timeout=2)
    elapsed_ms = (time.perf_counter() - started) * 1000
    measurements = result.measurements
    metrics = {
        "elapsed_ms": round(elapsed_ms, 3),
        "compute_and_queue_ms": measurements.get("compute_and_queue_ms"),
        "refresh_wait_ms": measurements.get("postcompute_capture_wait_ms"),
        "refresh_attempts": measurements.get("postcompute_capture_attempts"),
        "refreshed_book_age_ms": measurements.get("refreshed_book_age_ms"),
        "admission_book_age_ms": measurements.get("admission_book_age_ms"),
        "admission_to_publication_mono_ms": measurements.get("admission_to_publication_mono_ms"),
        "completed_contracts": result.completed_contracts,
        "success": result.success,
        "reasons": list(result.reasons)[:8],
        "refresh_reasons": measurements.get("postcompute_refresh_reasons"),
    }
    (tmp_path / "weighted_refresh_metrics.json").write_text(
        __import__("json").dumps(metrics, indent=2) + "\n", encoding="utf-8"
    )
    print(metrics)
    admitted_age_at_refresh_ms = (
        clock.utc_now_ns()
        - (frame.option_book.request_ns if frame.option_book.request_ns is not None else frame.option_book.receipt_ns)
    ) / 1_000_000
    assert arrivals["n"] >= 1
    assert frame.request is admitted_request
    assert measurements["kronos_loaded"] is True and measurements["chronos_loaded"] is True
    assert measurements["compute_and_queue_ms"] > 200
    assert measurements["admission_to_publication_mono_ms"] <= 5000
    assert admitted_age_at_refresh_ms > 2000
    captured = measurements["postcompute_contract_results"]
    assert captured and all(item["captured"] for item in captured), metrics
    assert measurements["refreshed_book_age_ms"] is not None
    assert all(
        item["option_ms"] is not None and item["option_ms"] <= 2000 for item in measurements["refreshed_book_age_ms"]
    )
    assert result.live_routing is False
