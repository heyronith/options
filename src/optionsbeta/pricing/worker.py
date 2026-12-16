"""Bounded pricing worker. Never runs on the owner quote/order loop."""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.core.clock import Clock, SystemClock
from optionsbeta.core.schemas import OptionContract
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_types import ForecastRequest
from optionsbeta.pricing.convert import money
from optionsbeta.pricing.dividends import remaining_dividend_schedule
from optionsbeta.pricing.errors import PricingRejected
from optionsbeta.pricing.handoff import take_complete_forecast_batch
from optionsbeta.pricing.opengreeks_engine import price_european
from optionsbeta.pricing.quantlib_engine import american_price
from optionsbeta.pricing.router import build_pricing_input, price_contract
from optionsbeta.pricing.scenarios import direct_comparison, generate_joint_scenarios
from optionsbeta.pricing.types import (
    DividendEvent,
    PricingResult,
    ScenarioPrice,
    StructuralDirectComparison,
)


@dataclass(slots=True)
class PricingStats:
    completed: int = 0
    rejected: int = 0
    stale: int = 0
    latency_ms: deque[float] = field(default_factory=lambda: deque(maxlen=256))


class PricingWorker:
    def __init__(
        self,
        *,
        pricing: PricingConfig,
        forecasting: ForecastingConfig,
        registry: ForecastRegistry,
        clock: Clock | None = None,
    ) -> None:
        if pricing.queue_max_items < 1 or pricing.queue_max_bytes < 1:
            raise ValueError("pricing queue bound must be positive")
        if pricing.cache_max_items < 0:
            raise ValueError("pricing cache bound cannot be negative")
        self._pricing = pricing
        self._forecasting = forecasting
        self._registry = registry
        self._clock = clock or SystemClock()
        self._queue: deque[tuple[ForecastRequest, OptionContract, Decimal, Decimal]] = deque()
        self._queued_bytes = 0
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.stats = PricingStats()
        self.results: deque[PricingResult] = deque(maxlen=max(pricing.cache_max_items, 1))

    def try_enqueue(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        *,
        spot: Decimal,
        iv: Decimal,
    ) -> bool:
        payload_bytes = len(request.model_dump_json().encode("utf-8"))
        with self._lock:
            if len(self._queue) >= self._pricing.queue_max_items:
                return False
            if self._queued_bytes + payload_bytes > self._pricing.queue_max_bytes:
                return False
            self._queue.append((request, contract, spot, iv))
            self._queued_bytes += payload_bytes
            return True

    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="pricing-worker", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)

    def _require_fresh_handoff(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        *,
        kronos: bool,
        chronos: bool,
    ) -> tuple:
        now_ns = self._clock.utc_now_ns()
        now_mono = self._clock.monotonic_ns()
        if now_ns >= contract.decision_end_ns:
            raise PricingRejected("no price at or after decision_end")
        if request.contract_id is not None and request.contract_id != contract.instrument_id:
            raise PricingRejected("priced contract identity mismatch")
        if (
            request.option_expiration_ns is not None
            and request.option_expiration_ns != contract.decision_end_ns
        ):
            raise PricingRejected("forecast horizon admission does not match contract decision_end")
        return take_complete_forecast_batch(
            self._registry,
            request,
            forecasting=self._forecasting,
            pricing=self._pricing,
            kronos=kronos,
            chronos=chronos,
            now_ns=now_ns,
            now_mono_ns=now_mono,
        )

    def price_request(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        *,
        spot: Decimal,
        iv: Decimal,
        kronos: bool,
        chronos: bool,
        dividend_schedule: tuple[DividendEvent, ...] = (),
    ) -> tuple[
        PricingResult,
        PricingResult | None,
        tuple[ScenarioPrice, ...],
        tuple[StructuralDirectComparison, ...],
    ]:
        batch = self._require_fresh_handoff(request, contract, kronos=kronos, chronos=chronos)
        remaining = remaining_dividend_schedule(dividend_schedule, as_of_ns=request.cutoff_ns)
        inp = build_pricing_input(
            contract=contract,
            spot=spot,
            iv=iv,
            valuation_timestamp_ns=request.cutoff_ns,
            config=self._pricing,
            dividend_schedule=remaining,
            forecast_ids=tuple(item.forecast_id for item in batch),
            inference_policy_id=batch[0].inference_policy,
            max_path_length=batch[0].max_path_length,
        )
        structural, comparison = price_contract(inp)
        scenario_prices: list[ScenarioPrice] = []
        comparisons: list[StructuralDirectComparison] = []
        if kronos and chronos and request.contract_id:
            for horizon in self._forecasting.horizons_seconds:
                scenarios = generate_joint_scenarios(
                    batch,
                    symbol=request.symbol,
                    contract_id=request.contract_id,
                    kronos_model=self._forecasting.kronos_model,
                    chronos_model=self._forecasting.chronos_model,
                    horizon_seconds=horizon,
                    max_scenarios=self._pricing.max_scenarios_per_contract_horizon,
                )
                for scenario in scenarios:
                    try:
                        future = build_pricing_input(
                            contract=contract,
                            spot=scenario.future_spot,
                            iv=scenario.future_iv,
                            valuation_timestamp_ns=scenario.target_timestamp_ns,
                            config=self._pricing,
                            dividend_schedule=remaining_dividend_schedule(
                                dividend_schedule, as_of_ns=scenario.target_timestamp_ns
                            ),
                            forecast_ids=scenario.forecast_ids,
                            inference_policy_id=batch[0].inference_policy,
                            max_path_length=batch[0].max_path_length,
                        )
                        if contract.exercise_style and contract.exercise_style.value == "AMERICAN":
                            premium = money(american_price(future))
                        else:
                            premium = price_european(future, role="european_structural").theoretical_price
                        scenario_prices.append(
                            ScenarioPrice(
                                scenario_id=scenario.scenario_id,
                                instrument_id=contract.instrument_id,
                                theoretical_premium=premium,
                                assumptions_version=scenario.assumptions_version,
                                valid=premium is not None,
                            )
                        )
                    except PricingRejected as exc:
                        scenario_prices.append(
                            ScenarioPrice(
                                scenario_id=scenario.scenario_id,
                                instrument_id=contract.instrument_id,
                                assumptions_version=scenario.assumptions_version,
                                valid=False,
                                rejection_reasons=(str(exc),),
                            )
                        )
                comparisons.append(
                    direct_comparison(
                        batch,
                        contract_id=request.contract_id,
                        chronos_model=self._forecasting.chronos_model,
                        horizon_seconds=horizon,
                        structural=structural.theoretical_price,
                    )
                )
        published = self._require_fresh_handoff(request, contract, kronos=kronos, chronos=chronos)
        if tuple(item.forecast_id for item in published) != tuple(item.forecast_id for item in batch):
            raise PricingRejected("forecast batch changed before pricing publication")
        if self._pricing.cache_max_items > 0:
            self.results.append(structural)
        return structural, comparison, tuple(scenario_prices), tuple(comparisons)

    def _run(self) -> None:
        while not self._stop.is_set():
            item = None
            payload_bytes = 0
            with self._lock:
                if self._queue:
                    item = self._queue.popleft()
                    payload_bytes = len(item[0].model_dump_json().encode("utf-8"))
                    self._queued_bytes = max(0, self._queued_bytes - payload_bytes)
            if item is None:
                time.sleep(0.01)
                continue
            request, contract, spot, iv = item
            started = time.perf_counter()
            try:
                self.price_request(
                    request, contract, spot=spot, iv=iv, kronos=True, chronos=True
                )
                self.stats.completed += 1
            except PricingRejected as exc:
                if "stale" in str(exc):
                    self.stats.stale += 1
                else:
                    self.stats.rejected += 1
            self.stats.latency_ms.append((time.perf_counter() - started) * 1000)
