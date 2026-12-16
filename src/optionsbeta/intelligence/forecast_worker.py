"""Single forecast worker. Inference never runs on the owner loop."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeout
from dataclasses import dataclass, field
from decimal import Decimal

from optionsbeta.config import ForecastingConfig
from optionsbeta.core.clock import Clock, SystemClock
from optionsbeta.intelligence.baselines import baseline_forecasts, underlying_closes
from optionsbeta.intelligence.chronos_engine import ChronosEngine
from optionsbeta.intelligence.errors import ForecastError, ForecastRejected
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap
from optionsbeta.intelligence.forecast_types import Forecast, ForecastRequest, TargetKind
from optionsbeta.intelligence.horizons import build_horizon_grid
from optionsbeta.intelligence.kronos_engine import KronosEngine
from optionsbeta.intelligence.leakage import reject_leaky_request


@dataclass(slots=True)
class WorkerStats:
    completed: int = 0
    rejected: int = 0
    timed_out: int = 0
    failed: int = 0
    stale_fenced: int = 0
    queue_wait_ms: list[float] = field(default_factory=list)
    inference_ms: list[float] = field(default_factory=list)


class ForecastWorker:
    def __init__(
        self,
        *,
        config: ForecastingConfig,
        tap: ForecastTap,
        registry: ForecastRegistry,
        kronos: KronosEngine | None,
        chronos: ChronosEngine | None,
        clock: Clock | None = None,
        generation_probe: Callable[[], tuple[int, int, bool]] | None = None,
    ) -> None:
        self._config = config
        self._tap = tap
        self._registry = registry
        self._kronos = kronos
        self._chronos = chronos
        self._clock = clock or SystemClock()
        self._generation_probe = generation_probe
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.stats = WorkerStats()
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="forecast-infer")

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="forecast-worker", daemon=True)
        self._thread.start()

    def close(self, *, wait: bool = True) -> None:
        self._stop.set()
        self._tap.close()
        if wait and self._thread is not None:
            self._thread.join(timeout=self._config.inference_timeout_ms / 1000 + 1)
        self._pool.shutdown(wait=False, cancel_futures=True)

    def process_request(self, request: ForecastRequest) -> tuple[Forecast, ...]:
        if len(request.candles) > self._config.context_bars:
            raise ForecastRejected("context exceeds configured context_bars")
        reject_leaky_request(request, min_context_bars=self._config.min_context_bars)
        generated_ns = self._clock.utc_now_ns()
        outputs: list[Forecast] = []
        closes = underlying_closes(request)
        for horizon in self._config.horizons_seconds:
            grid = build_horizon_grid(
                cutoff_ns=request.cutoff_ns,
                candles=request.candles,
                horizon_seconds=horizon,
                interval_seconds=self._config.candle_interval_seconds,
            )
            outputs.extend(
                baseline_forecasts(
                    request,
                    grid,
                    target=TargetKind.UNDERLYING_CLOSE,
                    values=closes,
                    generated_ns=generated_ns,
                    instrument_id=request.symbol,
                )
            )
            if self._kronos is not None:
                outputs.append(self._kronos.forecast(request, grid, generated_ns=generated_ns))
            if request.iv_series:
                option_grid = build_horizon_grid(
                    cutoff_ns=request.cutoff_ns,
                    candles=request.candles,
                    horizon_seconds=horizon,
                    interval_seconds=self._config.candle_interval_seconds,
                    expiration_ns=request.option_expiration_ns,
                )
                iv_values = tuple(point.value for point in request.iv_series)
                outputs.extend(
                    baseline_forecasts(
                        request,
                        option_grid,
                        target=TargetKind.IMPLIED_VOLATILITY,
                        values=iv_values,
                        generated_ns=generated_ns,
                        instrument_id=request.contract_id or request.symbol,
                    )
                )
                if self._chronos is not None:
                    outputs.append(
                        self._chronos.forecast_iv(request, option_grid, generated_ns=generated_ns)
                    )
            if request.premium_series:
                option_grid = build_horizon_grid(
                    cutoff_ns=request.cutoff_ns,
                    candles=request.candles,
                    horizon_seconds=horizon,
                    interval_seconds=self._config.candle_interval_seconds,
                    expiration_ns=request.option_expiration_ns,
                )
                premium_values = tuple(point.value for point in request.premium_series)
                outputs.extend(
                    baseline_forecasts(
                        request,
                        option_grid,
                        target=TargetKind.OBSERVED_MID,
                        values=premium_values,
                        generated_ns=generated_ns,
                        instrument_id=request.contract_id or request.symbol,
                    )
                )
                if self._chronos is not None:
                    outputs.append(
                        self._chronos.forecast_premium(
                            request, option_grid, generated_ns=generated_ns
                        )
                    )
        return tuple(outputs)

    def _publish(self, request: ForecastRequest, forecasts: tuple[Forecast, ...]) -> None:
        generation, stream_generation, clock_ok = (
            self._generation_probe()
            if self._generation_probe is not None
            else (request.generation, request.stream_generation, True)
        )
        self._registry.observe_runtime(
            generation=generation, stream_generation=stream_generation, clock_ok=clock_ok
        )
        if (
            generation != request.generation
            or stream_generation != request.stream_generation
            or not clock_ok
        ):
            self.stats.stale_fenced += 1
            return
        now_ns = self._clock.utc_now_ns()
        digest = request.input_digest()
        for forecast in forecasts:
            self._registry.publish(
                forecast,
                generation=generation,
                stream_generation=stream_generation,
                now_ns=now_ns,
                expected_digest=digest,
            )

    def _run(self) -> None:
        while not self._stop.is_set():
            queued_at = time.perf_counter()
            request = self._tap.take(timeout=0.05)
            if request is None:
                continue
            wait_ms = (time.perf_counter() - queued_at) * 1000
            self.stats.queue_wait_ms.append(wait_ms)
            started = time.perf_counter()
            future = self._pool.submit(self.process_request, request)
            try:
                forecasts = future.result(timeout=self._config.inference_timeout_ms / 1000)
            except FuturesTimeout:
                self.stats.timed_out += 1
                future.cancel()
                continue
            except ForecastRejected:
                self.stats.rejected += 1
                continue
            except ForecastError:
                self.stats.failed += 1
                continue
            except Exception:
                self.stats.failed += 1
                continue
            self.stats.inference_ms.append((time.perf_counter() - started) * 1000)
            try:
                self._publish(request, forecasts)
            except ForecastRejected:
                self.stats.stale_fenced += 1
                continue
            self.stats.completed += 1


def percentile(samples: list[float], pct: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, int(round((pct / 100) * (len(ordered) - 1)))))
    return ordered[index]


def summarize_ms(samples: list[float]) -> dict[str, float]:
    return {
        "p50": percentile(samples, 50),
        "p95": percentile(samples, 95),
        "p99": percentile(samples, 99),
        "n": float(len(samples)),
        "mean": float(sum(samples) / len(samples)) if samples else 0.0,
    }


# Keep Decimal imported for typed latency aggregation in benchmarks.
_ = Decimal
