"""Reuse one underlying Kronos pass across option contracts that share candles."""

from __future__ import annotations

import hashlib
import json
from collections import OrderedDict

from optionsbeta.intelligence.forecast_types import Forecast, ForecastRequest, TargetKind, forecast_identity


def underlying_cache_key(request: ForecastRequest) -> str:
    payload = {
        "cutoff_ns": request.cutoff_ns,
        "mono_ns": request.mono_ns,
        "generation": request.generation,
        "stream_generation": request.stream_generation,
        "revision": request.revision,
        "run_id": request.run_id,
        "clock_domain": request.clock_domain,
        "health_epoch": request.health_epoch,
        "symbol": request.symbol,
        "candles": [
            {
                "instrument_id": item.candle.instrument_id,
                "start_ns": item.candle.start_ns,
                "end_ns": item.candle.end_ns,
                "open": str(item.candle.open),
                "high": str(item.candle.high),
                "low": str(item.candle.low),
                "close": str(item.candle.close),
                "volume": str(item.candle.volume),
                "amount": None if item.candle.amount is None else str(item.candle.amount),
                "data_quality": item.candle.data_quality.value,
                "received_ns": item.received_ns,
                "available_ns": item.available_ns,
                "generation": item.generation,
            }
            for item in request.candles
        ],
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def rebind_underlying_forecasts(
    forecasts: tuple[Forecast, ...], request: ForecastRequest
) -> tuple[Forecast, ...]:
    digest = request.input_digest()
    rebound = []
    for forecast in forecasts:
        if forecast.target_variable is not TargetKind.UNDERLYING_CLOSE:
            raise ValueError("underlying reuse accepts Kronos/baseline underlying forecasts only")
        forecast_id = forecast_identity(
            model_name=forecast.model_name,
            model_revision=forecast.model_revision,
            instrument_id=forecast.instrument_id,
            target=forecast.target_variable,
            cutoff_ns=forecast.input_cutoff_timestamp_ns,
            horizon_seconds=forecast.horizon_seconds,
            input_digest=digest,
            seed=forecast.seed,
            sample_count=forecast.sample_count,
            temperature=forecast.sampling_temperature,
            top_p=forecast.sampling_top_p,
            tokenizer_revision=forecast.tokenizer_revision,
            model_hash=forecast.model_weight_sha256,
            tokenizer_hash=forecast.tokenizer_weight_sha256,
            device=forecast.device,
            target_timestamp_ns=forecast.target_timestamp_ns,
            option_expiration_ns=request.option_expiration_ns,
            iv_unit=None if request.iv_unit is None else request.iv_unit.value,
            contract_id=request.contract_id,
            clock_domain=request.clock_domain,
            revision=request.revision,
            inference_policy=forecast.inference_policy,
            max_path_length=forecast.max_path_length,
        )
        rebound.append(
            forecast.model_copy(
                update={
                    "forecast_id": forecast_id,
                    "input_digest": digest,
                    "contract_id": request.contract_id,
                    "option_expiration_ns": request.option_expiration_ns,
                    "iv_unit": request.iv_unit,
                }
            )
        )
    return tuple(rebound)


class UnderlyingForecastCache:
    def __init__(self, *, max_items: int = 8) -> None:
        if max_items < 1:
            raise ValueError("underlying cache bound must be positive")
        self._max_items = max_items
        self._items: OrderedDict[str, tuple[Forecast, ...]] = OrderedDict()

    def get(self, key: str) -> tuple[Forecast, ...] | None:
        item = self._items.get(key)
        if item is None:
            return None
        self._items.move_to_end(key)
        return item

    def put(self, key: str, forecasts: tuple[Forecast, ...]) -> None:
        self._items[key] = forecasts
        self._items.move_to_end(key)
        while len(self._items) > self._max_items:
            self._items.popitem(last=False)
