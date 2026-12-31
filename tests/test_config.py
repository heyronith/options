from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from pydantic import ValidationError

from optionsbeta.config import (
    ConfigurationError,
    ForecastingConfig,
    InferenceDevice,
    OperatingMode,
    UniverseConfig,
    load_config,
)

ROOT = Path(__file__).resolve().parents[1]


def test_default_config_is_offline_and_never_submits_orders() -> None:
    config = load_config(ROOT / "config" / "system.yaml")

    assert config.system.mode is OperatingMode.OFFLINE_REPLAY
    assert config.broker.provider.value == "mock"
    assert config.execution.paper_submission_enabled is False
    assert config.execution.order_submission_enabled is False
    assert config.execution.live_trading_enabled is False
    assert config.session.allocated_capital == 100
    assert config.session.max_risk_per_trade == 50
    assert config.session.max_daily_loss == 50
    assert config.session.daily_net_realized_profit_target is None
    assert config.risk.max_trade_risk_pct == 50
    assert config.forecasting.enabled is False
    assert config.forecasting.kronos_model == "Kronos-mini"
    assert config.forecasting.chronos_model == "chronos-2"
    assert config.pricing.enabled is False
    assert config.pricing.risk_free_rate is None
    assert config.pricing.engine_preference == "crr_american_remaining_calendar"
    assert config.pricing.date_level_reference == "quantlib_american"
    assert config.pricing.dividend_assumption == "fail_closed"
    assert config.pricing.dividend_schedule_kind == "unknown"
    assert config.membership.policy_version == "monitoring_retention_v1_20261228"
    assert config.membership.initial_retention_minutes == 32
    assert config.pricing.request_max_age_ms == 2000
    assert config.pricing.admission_max_contracts == 8
    assert config.storage.collection.enabled is False
    assert config.storage.collection.sink == "local_parquet"
    assert config.storage.collection.session_max_seconds == 0
    assert config.storage.rights_evidence_path == ""
    assert config.strategy.enabled is False
    assert config.strategy.policy == "research_paper_v1"
    assert config.strategy.fill_model == "conservative_limit_v1"
    assert config.strategy.cost_assumption_version is None
    assert config.strategy.request_max_age_ms == 2000
    assert config.dashboard.enabled is False
    assert config.dashboard.bind_host == "127.0.0.1"


@pytest.mark.parametrize(
    "unsafe_fragment",
    [
        "  mode: live\n",
        "  allow_short_options: true\n",
        "  allow_overnight: true\n",
        "  allow_leverage: true\n",
        "  max_trade_risk_pct: '50.01'\n",
        "  max_daily_loss_pct: '51.00'\n",
        "  order_submission_enabled: true\n",
        "  live_trading_enabled: true\n",
        "dashboard:\n  enabled: true\n",
        "dashboard:\n  bind_host: 0.0.0.0\n",
        "  chronos_model: chronos-3\n",
        "  kronos_model: Kronos-large\n",
        "  chronos_model: chronos-3-tiny\n",
    ],
)
def test_unsafe_configuration_is_rejected(tmp_path: Path, unsafe_fragment: str) -> None:
    valid = (ROOT / "config" / "system.yaml").read_text(encoding="utf-8")
    if unsafe_fragment.startswith("  mode:"):
        valid = valid.replace("  mode: offline_replay", unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("  allow_short_options"):
        valid = valid.replace("  allow_short_options: false", unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("  allow_overnight"):
        valid = valid.replace("  allow_overnight: false", unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("  allow_leverage"):
        valid = valid.replace("  allow_leverage: false", unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("  max_trade"):
        valid = valid.replace('  max_trade_risk_pct: "50.00"', unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("  max_daily"):
        valid = valid.replace('  max_daily_loss_pct: "50.00"', unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("  order_submission"):
        valid = valid.replace("  order_submission_enabled: false", unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("  live_trading"):
        valid = valid.replace("  live_trading_enabled: false", unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("  chronos_model"):
        valid = valid.replace("  chronos_model: chronos-2", unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("  kronos_model"):
        valid = valid.replace("  kronos_model: Kronos-mini", unsafe_fragment.rstrip())
    elif unsafe_fragment.startswith("dashboard:"):
        if "enabled: true" in unsafe_fragment:
            valid = valid.replace("  enabled: false\n  bind_host:", "  enabled: true\n  bind_host:")
        else:
            valid = valid.replace('  bind_host: "127.0.0.1"', "  bind_host: 0.0.0.0")

    path = tmp_path / "unsafe.yaml"
    path.write_text(valid, encoding="utf-8")
    with pytest.raises(ConfigurationError):
        load_config(path)


def test_yaml_python_object_tags_are_rejected(tmp_path: Path) -> None:
    path = tmp_path / "unsafe.yaml"
    path.write_text("!!python/object/apply:os.system ['true']\n", encoding="utf-8")

    with pytest.raises(ConfigurationError):
        load_config(path)


def test_unknown_configuration_fields_are_rejected(tmp_path: Path) -> None:
    path = tmp_path / "unknown.yaml"
    path.write_text("system:\n  mode: offline_replay\n  secret: should-not-be-accepted\n", encoding="utf-8")

    with pytest.raises(ConfigurationError, match="failed schema validation") as error:
        load_config(path)
    assert "should-not-be-accepted" not in str(error.value)


def test_tickers_are_normalized_before_duplicate_validation() -> None:
    with pytest.raises(ValidationError, match="must not contain duplicates"):
        UniverseConfig(tickers=("SPY", "spy"))


def test_forecast_horizons_must_align_to_candle_interval() -> None:
    with pytest.raises(ValidationError, match="align to candle_interval_seconds"):
        ForecastingConfig(horizons_seconds=(30, 60), candle_interval_seconds=60)


def test_per_engine_devices_inherit_and_allow_mixed_pairing() -> None:
    config = load_config(ROOT / "config" / "system.yaml").forecasting
    assert config.kronos_device is None
    assert config.chronos_device is None
    assert config.kronos_inference_device() is config.inference_device
    mixed = config.model_copy(
        update={"kronos_device": InferenceDevice.MPS, "chronos_device": InferenceDevice.CPU}
    )
    assert mixed.kronos_inference_device() is InferenceDevice.MPS
    assert mixed.chronos_inference_device() is InferenceDevice.CPU


def test_duplicate_yaml_mapping_keys_are_rejected(tmp_path: Path) -> None:
    path = tmp_path / "duplicate.yaml"
    path.write_text(
        "system:\n  mode: offline_replay\n  mode: paper\n",
        encoding="utf-8",
    )

    with pytest.raises(ConfigurationError, match="not valid safe YAML"):
        load_config(path)
