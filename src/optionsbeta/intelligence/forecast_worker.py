"""Single forecast worker. Inference never runs on the owner loop."""

from __future__ import annotations

import threading
import time
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeout
from dataclasses import dataclass, field
from decimal import Decimal

from optionsbeta.config import ForecastingConfig
from optionsbeta.core.clock import Clock, SystemClock
from optionsbeta.core.decision_timing import computation_age_limit_ms
from optionsbeta.intelligence.baselines import baseline_forecasts, underlying_closes
from optionsbeta.intelligence.chronos_engine import ChronosEngine
from optionsbeta.intelligence.errors import ForecastError, ForecastRejected, ForecastUnavailable
from optionsbeta.intelligence.forecast_batch import require_complete_operational_batch
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_tap import ForecastTap
from optionsbeta.intelligence.forecast_types import (
    Forecast,
    ForecastRequest,
    TargetKind,
    apply_operational_policy,
    operational_max_path_length,
    require_admitted_request,
)
from optionsbeta.intelligence.health import ForecastHealth, ForecastHealthFence
from optionsbeta.intelligence.horizons import build_horizon_grid
from optionsbeta.intelligence.kronos_engine import KronosEngine
from optionsbeta.intelligence.leakage import reject_leaky_request
from optionsbeta.intelligence.reuse import (
    UnderlyingForecastCache,
    rebind_underlying_forecasts,
    underlying_cache_key,
)


@dataclass(slots=True)
class WorkerStats:
    completed: int = 0
    rejected: int = 0
    timed_out: int = 0
    failed: int = 0
    stale_fenced: int = 0
    unavailable: int = 0
    queue_wait_ms: deque[float] = field(default_factory=lambda: deque(maxlen=256))
    inference_ms: deque[float] = field(default_factory=lambda: deque(maxlen=256))


class ForecastWorker:
    def __init__(
        self,
        *,
        config: ForecastingConfig,
        tap: ForecastTap,
        registry: ForecastRegistry,
        health: ForecastHealthFence,
        kronos: KronosEngine | None,
        chronos: ChronosEngine | None,
        clock: Clock | None = None,
    ) -> None:
        self._config = config
        self._tap = tap
        self._registry = registry
        self._health = health
        self._kronos = kronos
        self._chronos = chronos
        self._clock = clock or SystemClock()
        if getattr(registry, "_fence", None) is None:
            health.bind_registry(registry)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.stats = WorkerStats()
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="forecast-infer")
        self._inflight: Future[tuple[Forecast, ...]] | None = None
        self._closed = False
        self._underlying = UnderlyingForecastCache()
        self.underlying_inferences = 0
        self.underlying_reuses = 0

    def start(self) -> None:
        if self._thread is not None:
            return
        self._closed = False
        self._thread = threading.Thread(target=self._run, name="forecast-worker", daemon=True)
        self._thread.start()

    def close(self, *, wait: bool = True) -> None:
        self._closed = True
        self._stop.set()
        self._tap.close()
        bound = self._config.inference_timeout_ms / 1000 + 1
        if wait and self._thread is not None:
            self._thread.join(timeout=bound)
        if self._inflight is not None and wait:
            try:
                self._inflight.result(timeout=bound)
            except Exception:
                pass
        self._pool.shutdown(wait=False, cancel_futures=False)

    def process_request(self, request: ForecastRequest) -> tuple[Forecast, ...]:
        try:
            request = require_admitted_request(request)
        except ValueError as exc:
            raise ForecastRejected(str(exc)) from exc
        if len(request.candles) > self._config.context_bars:
            raise ForecastRejected("context exceeds configured context_bars")
        reject_leaky_request(request, min_context_bars=self._config.min_context_bars)
        outputs: list[Forecast] = []
        closes = underlying_closes(request)
        underlying_grids = tuple(
            build_horizon_grid(
                cutoff_ns=request.cutoff_ns,
                candles=request.candles,
                horizon_seconds=horizon,
                interval_seconds=self._config.candle_interval_seconds,
            )
            for horizon in self._config.horizons_seconds
        )
        generated_ns = self._clock.utc_now_ns()
        generated_mono_ns = self._clock.monotonic_ns()
        cached = None
        cache_key = underlying_cache_key(request)
        if self._kronos is not None:
            cached = self._underlying.get(cache_key)
        underlying_outputs: list[Forecast] = []
        for grid in underlying_grids:
            underlying_outputs.extend(
                baseline_forecasts(
                    request,
                    grid,
                    target=TargetKind.UNDERLYING_CLOSE,
                    values=closes,
                    generated_ns=generated_ns,
                    generated_mono_ns=generated_mono_ns,
                    instrument_id=request.symbol,
                )
            )
        if self._kronos is not None:
            if cached is not None:
                self.underlying_reuses += 1
                generated_ns = self._clock.utc_now_ns()
                generated_mono_ns = self._clock.monotonic_ns()
                underlying_outputs.extend(
                    item.model_copy(
                        update={
                            "generated_timestamp_ns": generated_ns,
                            "generated_mono_ns": generated_mono_ns,
                            "reuse_timestamp_ns": generated_ns,
                            "reuse_mono_ns": generated_mono_ns,
                        }
                    )
                    for item in rebind_underlying_forecasts(cached, request)
                )
            else:
                generated_ns = self._clock.utc_now_ns()
                generated_mono_ns = self._clock.monotonic_ns()
                kronos_outputs = self._kronos_horizons(
                    request,
                    underlying_grids,
                    generated_ns=generated_ns,
                    generated_mono_ns=generated_mono_ns,
                )
                generated_ns = self._clock.utc_now_ns()
                generated_mono_ns = self._clock.monotonic_ns()
                kronos_outputs = tuple(
                    item.model_copy(
                        update={
                            "generated_timestamp_ns": generated_ns,
                            "generated_mono_ns": generated_mono_ns,
                        }
                    )
                    for item in kronos_outputs
                )
                self._underlying.put(cache_key, kronos_outputs)
                self.underlying_inferences += 1
                underlying_outputs.extend(rebind_underlying_forecasts(kronos_outputs, request))
        outputs.extend(underlying_outputs)
        if request.iv_series:
            option_grids = tuple(
                build_horizon_grid(
                    cutoff_ns=request.cutoff_ns,
                    candles=request.candles,
                    horizon_seconds=horizon,
                    interval_seconds=self._config.candle_interval_seconds,
                    expiration_ns=request.option_expiration_ns,
                )
                for horizon in self._config.horizons_seconds
            )
            iv_values = tuple(point.value for point in request.iv_series)
            generated_ns = self._clock.utc_now_ns()
            generated_mono_ns = self._clock.monotonic_ns()
            for option_grid in option_grids:
                outputs.extend(
                    baseline_forecasts(
                        request,
                        option_grid,
                        target=TargetKind.IMPLIED_VOLATILITY,
                        values=iv_values,
                        generated_ns=generated_ns,
                        generated_mono_ns=generated_mono_ns,
                        instrument_id=request.contract_id or request.symbol,
                    )
                )
            if self._chronos is not None:
                iv_outputs = self._chronos_horizons(
                    request,
                    option_grids,
                    target="iv",
                    generated_ns=self._clock.utc_now_ns(),
                    generated_mono_ns=self._clock.monotonic_ns(),
                )
                generated_ns = self._clock.utc_now_ns()
                generated_mono_ns = self._clock.monotonic_ns()
                outputs.extend(
                    item.model_copy(
                        update={
                            "generated_timestamp_ns": generated_ns,
                            "generated_mono_ns": generated_mono_ns,
                        }
                    )
                    for item in iv_outputs
                )
        if request.premium_series:
            option_grids = tuple(
                build_horizon_grid(
                    cutoff_ns=request.cutoff_ns,
                    candles=request.candles,
                    horizon_seconds=horizon,
                    interval_seconds=self._config.candle_interval_seconds,
                    expiration_ns=request.option_expiration_ns,
                )
                for horizon in self._config.horizons_seconds
            )
            premium_values = tuple(point.value for point in request.premium_series)
            generated_ns = self._clock.utc_now_ns()
            generated_mono_ns = self._clock.monotonic_ns()
            for option_grid in option_grids:
                outputs.extend(
                    baseline_forecasts(
                        request,
                        option_grid,
                        target=TargetKind.OBSERVED_MID,
                        values=premium_values,
                        generated_ns=generated_ns,
                        generated_mono_ns=generated_mono_ns,
                        instrument_id=request.contract_id or request.symbol,
                    )
                )
            if self._chronos is not None:
                premium_outputs = self._chronos_horizons(
                    request,
                    option_grids,
                    target="premium",
                    generated_ns=self._clock.utc_now_ns(),
                    generated_mono_ns=self._clock.monotonic_ns(),
                )
                generated_ns = self._clock.utc_now_ns()
                generated_mono_ns = self._clock.monotonic_ns()
                outputs.extend(
                    item.model_copy(
                        update={
                            "generated_timestamp_ns": generated_ns,
                            "generated_mono_ns": generated_mono_ns,
                        }
                    )
                    for item in premium_outputs
                )
        max_path = operational_max_path_length(
            self._config.horizons_seconds, self._config.candle_interval_seconds
        )
        stamped = tuple(
            apply_operational_policy(item, request, max_path_length=max_path) for item in outputs
        )
        return require_complete_operational_batch(
            stamped,
            request,
            self._config,
            kronos=self._kronos is not None,
            chronos=self._chronos is not None,
        )

    def _kronos_horizons(
        self,
        request: ForecastRequest,
        grids: tuple,
        *,
        generated_ns: int,
        generated_mono_ns: int,
    ) -> tuple[Forecast, ...]:
        if self._kronos is None:
            return ()
        multi = getattr(self._kronos, "forecast_horizons", None)
        if callable(multi):
            return tuple(
                multi(
                    request,
                    grids,
                    generated_ns=generated_ns,
                    generated_mono_ns=generated_mono_ns,
                )
            )
        return tuple(
            self._kronos.forecast(
                request,
                grid,
                generated_ns=generated_ns,
                generated_mono_ns=generated_mono_ns,
            )
            for grid in grids
        )

    def _chronos_horizons(
        self,
        request: ForecastRequest,
        grids: tuple,
        *,
        target: str,
        generated_ns: int,
        generated_mono_ns: int,
    ) -> tuple[Forecast, ...]:
        if self._chronos is None:
            return ()
        method_name = "forecast_iv_horizons" if target == "iv" else "forecast_premium_horizons"
        fallback_name = "forecast_iv" if target == "iv" else "forecast_premium"
        multi = getattr(self._chronos, method_name, None)
        if callable(multi):
            return tuple(
                multi(
                    request,
                    grids,
                    generated_ns=generated_ns,
                    generated_mono_ns=generated_mono_ns,
                )
            )
        fallback = getattr(self._chronos, fallback_name)
        return tuple(
            fallback(
                request,
                grid,
                generated_ns=generated_ns,
                generated_mono_ns=generated_mono_ns,
            )
            for grid in grids
        )

    def _current_health(self) -> ForecastHealth:
        health = self._health.snapshot()
        if health is None:
            raise ForecastUnavailable("owner health fence unpublished")
        return health

    def _obsolete(self, request: ForecastRequest, health: ForecastHealth) -> bool:
        age_ns = self._clock.monotonic_ns() - request.mono_ns
        return (
            health.shutdown
            or not health.clock_ok
            or health.generation != request.generation
            or health.stream_generation != request.stream_generation
            or health.revision != request.revision
            or             health.run_id != request.run_id
            or health.clock_domain != request.clock_domain
            or health.epoch != request.health_epoch
            or age_ns < 0
            or age_ns > computation_age_limit_ms(self._config) * 1_000_000
            or self._closed
        )

    def _publish(self, request: ForecastRequest, forecasts: tuple[Forecast, ...]) -> None:
        health = self._current_health()
        if self._obsolete(request, health):
            self.stats.stale_fenced += 1
            return
        now_ns = self._clock.utc_now_ns()
        now_mono_ns = self._clock.monotonic_ns()
        digest = request.input_digest()
        self._registry.publish_batch(
            forecasts,
            health=health,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            expected_digest=digest,
            request=request,
        )

    def _run(self) -> None:
        while not self._stop.is_set():
            if self._inflight is not None:
                if not self._inflight.done():
                    self.stats.unavailable += 1
                    time.sleep(0.01)
                    continue
                self._inflight = None
            queued = self._tap.take(timeout=0.05)
            if queued is None:
                continue
            self.stats.queue_wait_ms.append(queued.wait_ms)
            try:
                health = self._current_health()
            except ForecastUnavailable:
                self.stats.failed += 1
                continue
            if self._obsolete(queued.request, health):
                self.stats.stale_fenced += 1
                continue
            started = time.perf_counter()
            future = self._pool.submit(self.process_request, queued.request)
            self._inflight = future
            try:
                forecasts = future.result(timeout=self._config.inference_timeout_ms / 1000)
            except FuturesTimeout:
                self.stats.timed_out += 1
                continue
            except ForecastRejected:
                self._inflight = None
                self.stats.rejected += 1
                continue
            except ForecastError:
                self._inflight = None
                self.stats.failed += 1
                continue
            except Exception:
                self._inflight = None
                self.stats.failed += 1
                continue
            self._inflight = None
            self.stats.inference_ms.append((time.perf_counter() - started) * 1000)
            if self._closed or self._stop.is_set():
                self.stats.stale_fenced += 1
                continue
            try:
                self._publish(queued.request, forecasts)
            except ForecastRejected:
                self.stats.stale_fenced += 1
                continue
            except ForecastUnavailable:
                self.stats.failed += 1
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


_ = Decimal
