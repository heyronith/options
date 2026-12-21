"""Bounded pricing worker. Never runs on the owner quote/order loop."""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal

from optionsbeta.config import ForecastingConfig, PricingConfig
from optionsbeta.core.clock import Clock, SystemClock
from optionsbeta.core.decision_timing import computation_age_limit_ms
from optionsbeta.core.schemas import OptionContract
from optionsbeta.intelligence.forecast_registry import ForecastRegistry
from optionsbeta.intelligence.forecast_types import Forecast, ForecastRequest
from optionsbeta.intelligence.health import ForecastHealthFence
from optionsbeta.pricing.crr_engine import crr_american_price
from optionsbeta.pricing.dividends import remaining_cash_ex_dates, remaining_dividend_schedule
from optionsbeta.pricing.publication import require_publication_request_binding
from optionsbeta.pricing.errors import PricingError, PricingRejected, PricingUnavailable
from optionsbeta.pricing.handoff import take_complete_forecast_batch
from optionsbeta.pricing.identity import contract_terms_digest, pricing_batch_id, pricing_input_identity
from optionsbeta.pricing.opengreeks_engine import price_european
from optionsbeta.pricing.registry import PricingRegistry
from optionsbeta.pricing.router import build_pricing_input, price_contract
from optionsbeta.pricing.scenarios import direct_comparison, generate_joint_scenarios, median_scenario
from optionsbeta.pricing.types import DividendEvent, ObservedPricingInputs, PricingBatch, ScenarioPrice

CONTEXT_256_CONSERVATIVE_CAP = 2
SERVICE_FLOOR_MS_32 = 250.0
SERVICE_FLOOR_MS_256 = 700.0


@dataclass(slots=True)
class PricingStats:
    completed: int = 0
    rejected: int = 0
    stale: int = 0
    failed: int = 0
    admission_rejected: int = 0
    latency_ms: deque[float] = field(default_factory=lambda: deque(maxlen=256))
    queue_wait_ms: deque[float] = field(default_factory=lambda: deque(maxlen=256))
    rejection_reasons: deque[str] = field(default_factory=lambda: deque(maxlen=64))


@dataclass(frozen=True, slots=True)
class QueuedPricing:
    request: ForecastRequest
    contract: OptionContract
    observed: ObservedPricingInputs
    dividend_schedule: tuple[DividendEvent, ...]
    enqueued_mono_ns: int
    payload_bytes: int


class PricingWorker:
    def __init__(
        self,
        *,
        pricing: PricingConfig,
        forecasting: ForecastingConfig,
        registry: ForecastRegistry,
        published: PricingRegistry,
        health: ForecastHealthFence,
        clock: Clock | None = None,
    ) -> None:
        if pricing.queue_max_items < 1 or pricing.queue_max_bytes < 1:
            raise ValueError("pricing queue bound must be positive")
        self._pricing = pricing
        self._forecasting = forecasting
        self._registry = registry
        self._published = published
        self._health = health
        self._clock = clock or SystemClock()
        self._queue: deque[QueuedPricing] = deque()
        self._queued_bytes = 0
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._closed = False
        self._failed_closed = False
        self._consecutive_failures = 0
        self._inflight = 0
        self.stats = PricingStats()

    def _payload_bytes(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        observed: ObservedPricingInputs,
        dividend_schedule: tuple[DividendEvent, ...],
    ) -> int:
        payload = (
            request.model_dump_json()
            + contract.model_dump_json()
            + observed.model_dump_json()
            + "".join(item.model_dump_json() for item in dividend_schedule)
        )
        return len(payload.encode("utf-8"))

    def _terminal(self) -> bool:
        return self._closed or self._failed_closed or self._stop.is_set()

    def _discard_pending_locked(self, reason: str) -> None:
        while self._queue:
            item = self._queue.popleft()
            self._queued_bytes = max(0, self._queued_bytes - item.payload_bytes)
            self.stats.rejected += 1
            self.stats.rejection_reasons.append(reason)

    def _invalidate_publications(self) -> None:
        self._published.invalidate()

    def _effective_admission_cap(self) -> int:
        cap = min(self._pricing.queue_max_items, self._pricing.admission_max_contracts)
        if self._forecasting.context_bars >= 256:
            cap = min(cap, CONTEXT_256_CONSERVATIVE_CAP)
        return cap

    def _service_estimate_ms(self) -> float:
        floor = SERVICE_FLOOR_MS_256 if self._forecasting.context_bars >= 256 else SERVICE_FLOOR_MS_32
        if not self.stats.latency_ms:
            return floor
        samples = sorted(self.stats.latency_ms)
        p95 = samples[min(len(samples) - 1, int(0.95 * (len(samples) - 1)))]
        return max(floor, p95)

    def _next_queued_locked(self) -> QueuedPricing:
        now_mono = self._clock.monotonic_ns()

        def sort_key(item: QueuedPricing) -> tuple[int, str]:
            remaining = computation_age_limit_ms(self._pricing) * 1_000_000 - (now_mono - item.request.mono_ns)
            return (remaining, item.request.request_id)

        chosen = min(self._queue, key=sort_key)
        self._queue.remove(chosen)
        return chosen

    def try_enqueue(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        *,
        observed: ObservedPricingInputs,
        dividend_schedule: tuple[DividendEvent, ...] = (),
    ) -> bool:
        now_mono = self._clock.monotonic_ns()
        age_ns = now_mono - request.mono_ns
        payload_bytes = self._payload_bytes(request, contract, observed, dividend_schedule)
        with self._lock:
            if self._terminal():
                self.stats.admission_rejected += 1
                self.stats.rejection_reasons.append(
                    "pricing worker failed closed" if self._failed_closed else "pricing worker is closed"
                )
                return False
            if age_ns < 0 or age_ns > computation_age_limit_ms(self._pricing) * 1_000_000:
                self.stats.admission_rejected += 1
                self.stats.stale += 1
                self.stats.rejection_reasons.append("forecast batch is stale")
                return False
            occupied = len(self._queue) + self._inflight
            if occupied >= self._effective_admission_cap():
                self.stats.admission_rejected += 1
                self.stats.rejection_reasons.append("pricing admission capacity exceeded")
                return False
            remaining_ms = (computation_age_limit_ms(self._pricing) * 1_000_000 - age_ns) / 1_000_000
            needed_ms = self._service_estimate_ms() * (occupied + 1)
            if remaining_ms < needed_ms:
                self.stats.admission_rejected += 1
                self.stats.rejection_reasons.append("pricing deadline cannot cover remaining work")
                return False
            if self._queued_bytes + payload_bytes > self._pricing.queue_max_bytes:
                self.stats.admission_rejected += 1
                self.stats.rejection_reasons.append("pricing queue byte bound exceeded")
                return False
            self._queue.append(
                QueuedPricing(
                    request=request,
                    contract=contract,
                    observed=observed,
                    dividend_schedule=dividend_schedule,
                    enqueued_mono_ns=now_mono,
                    payload_bytes=payload_bytes,
                )
            )
            self._queued_bytes += payload_bytes
            return True

    def start(self) -> None:
        if self._thread is not None:
            return
        with self._lock:
            if self._thread is not None:
                return
            self._closed = False
            self._failed_closed = False
            self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="pricing-worker", daemon=True)
        self._thread.start()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._stop.set()
            self._discard_pending_locked("pricing worker is closed")
            self._invalidate_publications()
        if self._thread is not None:
            self._thread.join(timeout=30)
            if self._thread.is_alive():
                self.stats.failed += 1
                self.stats.rejection_reasons.append("pricing worker close timed out")

    def _bind_observed(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        observed: ObservedPricingInputs,
    ) -> None:
        if observed.cutoff_ns != request.cutoff_ns:
            raise PricingRejected("observed inputs cutoff does not match the forecast request")
        if observed.underlying_id != request.symbol or observed.underlying_id != contract.underlying:
            raise PricingRejected("observed spot is not bound to the request underlying")
        if request.contract_id is not None and observed.contract_id != request.contract_id:
            raise PricingRejected("observed IV is not bound to the request contract")
        if observed.contract_id != contract.instrument_id:
            raise PricingRejected("observed IV is not bound to the priced contract")

    def _require_fresh_handoff(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        *,
        kronos: bool,
        chronos: bool,
        now_ns: int | None = None,
        now_mono_ns: int | None = None,
    ) -> tuple[Forecast, ...]:
        sampled_ns = self._clock.utc_now_ns() if now_ns is None else now_ns
        sampled_mono = self._clock.monotonic_ns() if now_mono_ns is None else now_mono_ns
        if sampled_ns >= contract.decision_end_ns:
            raise PricingRejected("no price at or after decision_end")
        if sampled_ns >= (
            contract.equity_terms.expiration_ns
            if contract.equity_terms is not None
            else contract.expiration_timestamp_ns
        ):
            raise PricingRejected("contract is expired")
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
            now_ns=sampled_ns,
            now_mono_ns=sampled_mono,
        )

    def _revalidate_forecasts(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        *,
        kronos: bool,
        chronos: bool,
        expected_ids: tuple[str, ...],
        batch: PricingBatch | None = None,
    ):
        def _check(now_ns: int, now_mono_ns: int) -> tuple[Forecast, ...]:
            complete = self._require_fresh_handoff(
                request,
                contract,
                kronos=kronos,
                chronos=chronos,
                now_ns=now_ns,
                now_mono_ns=now_mono_ns,
            )
            if tuple(item.forecast_id for item in complete) != expected_ids:
                raise PricingRejected("forecast batch changed before pricing publication")
            if batch is not None:
                require_publication_request_binding(
                    batch,
                    request,
                    complete,
                    kronos_model=self._forecasting.kronos_model,
                    chronos_model=self._forecasting.chronos_model,
                    horizons_seconds=tuple(self._forecasting.horizons_seconds),
                    candle_interval_seconds=self._forecasting.candle_interval_seconds,
                )
            return complete

        return _check

    def compute_batch(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        *,
        observed: ObservedPricingInputs,
        kronos: bool,
        chronos: bool,
        dividend_schedule: tuple[DividendEvent, ...] = (),
    ) -> PricingBatch:
        with self._lock:
            if self._terminal():
                raise PricingRejected("pricing worker is closed" if self._closed else "pricing worker failed closed")
        self._bind_observed(request, contract, observed)
        batch = self._require_fresh_handoff(request, contract, kronos=kronos, chronos=chronos)
        compute_ns = self._clock.utc_now_ns()
        compute_mono = self._clock.monotonic_ns()
        inp = build_pricing_input(
            contract=contract,
            spot=observed.spot,
            iv=observed.iv,
            valuation_timestamp_ns=request.cutoff_ns,
            config=self._pricing,
            dividend_schedule=dividend_schedule,
            forecast_ids=tuple(item.forecast_id for item in batch),
            inference_policy_id=batch[0].inference_policy,
            max_path_length=batch[0].max_path_length,
            synthetic=request.synthetic,
        )
        structural, comparison, date_level, date_level_rejection = price_contract(
            inp, crr_steps=self._pricing.american_crr_steps
        )
        scenario_records = []
        scenario_prices = []
        comparisons = []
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
                scenario_records.extend(scenarios)
                horizon_prices = {}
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
                            )
                            if self._pricing.dividend_schedule_kind == "discrete_schedule"
                            else dividend_schedule,
                            forecast_ids=scenario.forecast_ids,
                            inference_policy_id=batch[0].inference_policy,
                            max_path_length=batch[0].max_path_length,
                            synthetic=request.synthetic,
                        )
                        if contract.exercise_style and contract.exercise_style.value == "AMERICAN":
                            premium = Decimal(str(crr_american_price(future, steps=self._pricing.american_crr_steps)))
                        else:
                            premium = price_european(future, role="european_structural").theoretical_price
                        horizon_prices[scenario.scenario_id] = premium
                        scenario_prices.append(
                            {
                                "scenario": scenario,
                                "premium": premium,
                                "valid": premium is not None,
                                "reasons": (),
                            }
                        )
                    except PricingRejected as exc:
                        scenario_prices.append(
                            {
                                "scenario": scenario,
                                "premium": None,
                                "valid": False,
                                "reasons": (str(exc),),
                            }
                        )
                median = median_scenario(scenarios)
                comparisons.append(
                    direct_comparison(
                        batch,
                        contract_id=request.contract_id,
                        chronos_model=self._forecasting.chronos_model,
                        horizon_seconds=horizon,
                        scenario=median,
                        structural=horizon_prices.get(median.scenario_id),
                    )
                )
        priced = tuple(
            ScenarioPrice(
                scenario_id=item["scenario"].scenario_id,
                instrument_id=contract.instrument_id,
                theoretical_premium=item["premium"],
                assumptions_version=item["scenario"].assumptions_version,
                valid=item["valid"],
                rejection_reasons=item["reasons"],
            )
            for item in scenario_prices
        )
        published_check = self._require_fresh_handoff(request, contract, kronos=kronos, chronos=chronos)
        if tuple(item.forecast_id for item in published_check) != tuple(item.forecast_id for item in batch):
            raise PricingRejected("forecast batch changed before pricing publication")
        health = self._health.snapshot()
        if health is None:
            raise PricingRejected("owner health fence unpublished")
        input_identity = pricing_input_identity(
            request_id=request.request_id,
            request_digest=request.input_digest(),
            contract=contract,
            observed=observed,
            risk_free_rate=self._pricing.risk_free_rate if self._pricing.risk_free_rate is not None else inp.risk_free_rate,
            rate_assumption_version=self._pricing.rate_assumption_version or inp.rate_assumption_version,
            dividend_assumption=self._pricing.dividend_assumption,
            dividend_schedule_kind=self._pricing.dividend_schedule_kind,
            dividend_yield=inp.dividend_yield,
            dividend_schedule=tuple(inp.dividend_schedule),
            dividend_assumption_version=self._pricing.dividend_assumption_version or "",
            engine_steps=self._pricing.american_crr_steps,
            inference_policy=batch[0].inference_policy,
            max_path_length=batch[0].max_path_length,
            engine_preference=self._pricing.engine_preference,
        )
        reasons: list[str] = []
        batch_valid = structural.valid and all(item.valid and item.theoretical_premium is not None for item in priced)
        if not structural.valid:
            reasons.extend(structural.rejection_reasons or ("base mark invalid",))
        if any(not item.valid or item.theoretical_premium is None for item in priced):
            batch_valid = False
            reasons.append("required scenario mark invalid")
        if any(item.structural_theoretical is None for item in comparisons):
            batch_valid = False
            reasons.append("required structural comparison mark invalid")
        if any(item.direct_chronos_premium is None for item in comparisons):
            batch_valid = False
            reasons.append("required direct comparison mark invalid")
        if kronos and chronos and request.contract_id:
            if not scenario_records or not priced or not comparisons:
                batch_valid = False
                reasons.append("scenario batch incomplete")
            expected_horizons = set(self._forecasting.horizons_seconds)
            actual_horizons = {item.horizon_seconds for item in scenario_records}
            if actual_horizons != expected_horizons or len(scenario_records) != len(expected_horizons) * 9:
                batch_valid = False
                reasons.append("scenario horizon set incomplete")
        if priced and len(priced) != len(scenario_records):
            batch_valid = False
            reasons.append("scenario price set incomplete")
        if remaining_cash_ex_dates(
            tuple(inp.dividend_schedule),
            as_of_ns=request.cutoff_ns,
            contractual_expiration_ns=inp.contractual_expiration_ns,
        ):
            batch_valid = False
            reasons.append(
                "scheduled cash ex-date during remaining contractual life is not V1 trade-eligible"
            )
        return PricingBatch(
            batch_id=pricing_batch_id(input_identity),
            request_id=request.request_id,
            request_digest=request.input_digest(),
            contract_id=contract.instrument_id,
            underlying_id=contract.underlying,
            contract_terms_digest=contract_terms_digest(contract),
            forecast_ids=tuple(item.forecast_id for item in batch),
            kronos_model=self._forecasting.kronos_model,
            chronos_model=self._forecasting.chronos_model,
            expected_horizons=tuple(self._forecasting.horizons_seconds) if kronos and chronos and request.contract_id else (),
            inference_policy=batch[0].inference_policy,
            max_path_length=batch[0].max_path_length,
            cutoff_ns=request.cutoff_ns,
            request_mono_ns=request.mono_ns,
            health_epoch=request.health_epoch,
            run_id=request.run_id,
            clock_domain=request.clock_domain,
            generation=request.generation,
            stream_generation=request.stream_generation,
            revision=request.revision,
            observed=observed,
            rate_assumption_version=self._pricing.rate_assumption_version or "",
            dividend_assumption=self._pricing.dividend_assumption,
            dividend_schedule_kind=self._pricing.dividend_schedule_kind,
            dividend_assumption_version=self._pricing.dividend_assumption_version or "",
            input_identity=input_identity,
            decision_end_ns=contract.decision_end_ns,
            contractual_expiration_ns=(
                contract.equity_terms.expiration_ns
                if contract.equity_terms is not None
                else contract.expiration_timestamp_ns
            ),
            earliest_forecast_valid_until_ns=min(item.valid_until_ns for item in batch),
            earliest_forecast_valid_until_mono_ns=min(item.valid_until_mono_ns for item in batch),
            engine_steps=self._pricing.american_crr_steps,
            risk_free_rate=inp.risk_free_rate,
            dividend_yield=inp.dividend_yield,
            dividend_schedule=tuple(inp.dividend_schedule),
            base=structural,
            european_comparison=comparison,
            date_level_reference=date_level,
            date_level_reference_rejection=date_level_rejection,
            scenarios=tuple(scenario_records),
            scenario_prices=priced,
            comparisons=tuple(comparisons),
            compute_timestamp_ns=compute_ns,
            compute_mono_ns=compute_mono,
            valid=batch_valid,
            rejection_reasons=tuple(reasons),
            synthetic=request.synthetic,
        )

    def publish_batch(
        self,
        request: ForecastRequest,
        batch: PricingBatch,
        *,
        contract: OptionContract,
        kronos: bool,
        chronos: bool,
    ) -> PricingBatch:
        with self._lock:
            if self._terminal():
                raise PricingRejected("pricing worker is closed" if self._closed else "pricing worker failed closed")
            health = self._health.snapshot()
            if health is None:
                raise PricingRejected("owner health fence unpublished")
            published = self._published.publish(
                batch,
                health=health,
                request_mono_ns=request.mono_ns,
                revalidate=self._revalidate_forecasts(
                    request,
                    contract,
                    kronos=kronos,
                    chronos=chronos,
                    expected_ids=batch.forecast_ids,
                    batch=batch,
                ),
            )
            if not published.valid:
                raise PricingRejected("pricing batch is diagnostic-only")
            return published

    def price_request(
        self,
        request: ForecastRequest,
        contract: OptionContract,
        *,
        observed: ObservedPricingInputs,
        kronos: bool,
        chronos: bool,
        dividend_schedule: tuple[DividendEvent, ...] = (),
    ) -> PricingBatch:
        batch = self.compute_batch(
            request,
            contract,
            observed=observed,
            kronos=kronos,
            chronos=chronos,
            dividend_schedule=dividend_schedule,
        )
        return self.publish_batch(request, batch, contract=contract, kronos=kronos, chronos=chronos)

    def _run(self) -> None:
        while not self._stop.is_set():
            item = None
            with self._lock:
                if self._terminal():
                    self._discard_pending_locked(
                        "pricing worker failed closed" if self._failed_closed else "pricing worker is closed"
                    )
                    if self._closed:
                        break
                if self._queue:
                    item = self._next_queued_locked()
                    self._inflight += 1
            if item is None:
                time.sleep(0.01)
                continue
            self.stats.queue_wait_ms.append((self._clock.monotonic_ns() - item.enqueued_mono_ns) / 1_000_000)
            started = time.perf_counter()
            try:
                with self._lock:
                    if self._terminal():
                        raise PricingRejected(
                            "pricing worker is closed" if self._closed else "pricing worker failed closed"
                        )
                batch = self.compute_batch(
                    item.request,
                    item.contract,
                    observed=item.observed,
                    kronos=True,
                    chronos=True,
                    dividend_schedule=item.dividend_schedule,
                )
                self.publish_batch(
                    item.request,
                    batch,
                    contract=item.contract,
                    kronos=True,
                    chronos=True,
                )
                self.stats.completed += 1
                self._consecutive_failures = 0
            except PricingRejected as exc:
                reason = str(exc)
                self.stats.rejection_reasons.append(reason)
                if "stale" in reason:
                    self.stats.stale += 1
                else:
                    self.stats.rejected += 1
            except (PricingUnavailable, PricingError) as exc:
                self.stats.failed += 1
                self.stats.rejection_reasons.append(str(exc))
                self._consecutive_failures += 1
            except Exception as exc:
                self.stats.failed += 1
                self.stats.rejection_reasons.append(type(exc).__name__)
                self._consecutive_failures += 1
            finally:
                with self._lock:
                    self._queued_bytes = max(0, self._queued_bytes - item.payload_bytes)
                    self._inflight = max(0, self._inflight - 1)
                    if self._consecutive_failures >= self._pricing.max_consecutive_failures:
                        self._failed_closed = True
                        self._stop.set()
                        self._discard_pending_locked("pricing worker failed closed after bounded failures")
                        self._invalidate_publications()
                        self.stats.rejection_reasons.append("pricing worker failed closed after bounded failures")
                self.stats.latency_ms.append((time.perf_counter() - started) * 1000)
            if self._failed_closed:
                break
        with self._lock:
            if self._closed:
                self._discard_pending_locked("pricing worker is closed")
                self._invalidate_publications()
            elif self._failed_closed:
                self._invalidate_publications()
