"""Strict, fail-closed system configuration loading."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from yaml.constructor import ConstructorError
from yaml.nodes import MappingNode
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from decimal import Decimal

from optionsbeta.core.schemas import NonNegativeDecimal
from optionsbeta.risk.session_config import HARD_RISK_PCT, STARTING_EQUITY

_HARD_SESSION_CAP = (STARTING_EQUITY * HARD_RISK_PCT) / Decimal("100")


class ConfigurationError(ValueError):
    """Configuration could not be loaded safely or validated."""


class _UniqueKeySafeLoader(yaml.SafeLoader):
    """Safe YAML loader that rejects duplicate keys at every mapping level."""


def _construct_unique_mapping(
    loader: _UniqueKeySafeLoader, node: MappingNode, deep: bool = False
) -> dict[object, object]:
    loader.flatten_mapping(node)
    mapping: dict[object, object] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        try:
            duplicate = key in mapping
        except TypeError:
            raise ConstructorError(
                "while constructing configuration mapping",
                node.start_mark,
                "mapping keys must be hashable",
                key_node.start_mark,
            ) from None
        if duplicate:
            raise ConstructorError(
                "while constructing configuration mapping",
                node.start_mark,
                "duplicate YAML mapping key",
                key_node.start_mark,
            )
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeySafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_unique_mapping
)


class OperatingMode(StrEnum):
    OFFLINE_REPLAY = "offline_replay"
    PAPER = "paper"
    SHADOW = "shadow"


class BrokerProvider(StrEnum):
    MOCK = "mock"
    WEBULL_READ_ONLY = "webull_read_only"


class InferenceDevice(StrEnum):
    AUTO = "auto"
    CPU = "cpu"
    MPS = "mps"


class OrderType(StrEnum):
    LIMIT = "LIMIT"


class StrictConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, validate_default=True)


class SystemConfig(StrictConfig):
    mode: OperatingMode = OperatingMode.OFFLINE_REPLAY
    timezone: str = "America/New_York"
    currency: str = "USD"
    starting_capital: NonNegativeDecimal = "100.00"

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except ZoneInfoNotFoundError as exc:
            raise ValueError("timezone must name an installed IANA timezone") from exc
        return value

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        if value != "USD":
            raise ValueError("V1 currently supports USD only")
        return value

    @field_validator("starting_capital")
    @classmethod
    def positive_starting_capital(cls, value):
        if value <= 0:
            raise ValueError("starting_capital must be positive")
        return value


class BrokerConfig(StrictConfig):
    provider: BrokerProvider = BrokerProvider.MOCK
    environment: str = "sandbox"

    @field_validator("environment")
    @classmethod
    def validate_environment(cls, value: str) -> str:
        if value not in {"sandbox", "production"}:
            raise ValueError("environment must be sandbox or production")
        return value


class UniverseConfig(StrictConfig):
    tickers: tuple[str, ...] = ("SPY", "QQQ", "NVDA", "AAPL", "TSLA")
    directions: tuple[str, ...] = ("CALL", "PUT")
    min_dte: int = Field(default=0, ge=0)
    max_dte: int = Field(default=30, ge=0)
    allow_short_options: bool = False
    allow_overnight: bool = False

    @field_validator("tickers")
    @classmethod
    def validate_tickers(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value or any(not ticker or ticker != ticker.strip() for ticker in value):
            raise ValueError("tickers must be non-empty symbols without surrounding whitespace")
        normalized = tuple(ticker.upper() for ticker in value)
        if len(set(normalized)) != len(normalized):
            raise ValueError("tickers must not contain duplicates")
        return normalized

    @field_validator("directions")
    @classmethod
    def long_calls_and_puts_only(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        normalized = tuple(direction.upper() for direction in value)
        if not normalized or set(normalized) - {"CALL", "PUT"}:
            raise ValueError("directions may contain CALL and/or PUT only")
        return normalized

    @model_validator(mode="after")
    def validate_dte_range(self) -> UniverseConfig:
        if self.max_dte < self.min_dte:
            raise ValueError("max_dte must be greater than or equal to min_dte")
        if self.allow_short_options or self.allow_overnight:
            raise ValueError("short options and overnight exposure are disabled in V1")
        return self


class ForecastingConfig(StrictConfig):
    enabled: bool = False
    horizons_seconds: tuple[int, ...] = (60, 180, 300, 600, 900)
    candle_interval_seconds: int = Field(default=60, gt=0)
    context_bars: int = Field(default=256, gt=0)
    min_context_bars: int = Field(default=32, gt=0)
    kronos_model: str = "Kronos-mini"
    chronos_model: str = "chronos-2"
    inference_device: InferenceDevice = InferenceDevice.AUTO
    kronos_device: InferenceDevice | None = None
    chronos_device: InferenceDevice | None = None
    sample_count: int = Field(default=8, ge=1, le=16)
    kronos_temperature: float = Field(default=1.0, gt=0)
    kronos_top_p: float = Field(default=0.9, gt=0, le=1)
    seed: int = Field(default=7, ge=0)
    inference_timeout_ms: int = Field(default=120_000, gt=0)
    request_max_age_ms: int = Field(default=2_000, gt=0)
    # End-to-end decision computation budget. None keeps the earlier behavior in
    # which request age and computation time share request_max_age_ms.
    decision_compute_budget_ms: int | None = Field(default=None, gt=0)
    queue_max_items: int = Field(default=32, gt=0)
    queue_max_bytes: int = Field(default=8_388_608, gt=0)
    max_request_bytes: int = Field(default=1_048_576, gt=0)
    models_root: str = "models"
    allow_amount_proxy: bool = False

    @field_validator("horizons_seconds")
    @classmethod
    def positive_horizons(cls, value: tuple[int, ...]) -> tuple[int, ...]:
        if not value or any(horizon <= 0 for horizon in value):
            raise ValueError("horizons_seconds must contain positive values")
        if tuple(sorted(set(value))) != value:
            raise ValueError("horizons_seconds must be strictly increasing")
        return value

    @model_validator(mode="after")
    def horizons_align_to_candle_interval(self) -> ForecastingConfig:
        if any(horizon % self.candle_interval_seconds for horizon in self.horizons_seconds):
            raise ValueError("forecast horizons must align to candle_interval_seconds")
        if self.min_context_bars > self.context_bars:
            raise ValueError("min_context_bars cannot exceed context_bars")
        from optionsbeta.intelligence.candidates import ALLOWED_CHRONOS_MODELS, ALLOWED_KRONOS_MODELS

        if self.kronos_model not in ALLOWED_KRONOS_MODELS:
            raise ValueError("unsupported Kronos candidate")
        if self.chronos_model not in ALLOWED_CHRONOS_MODELS:
            raise ValueError("unsupported Chronos candidate")
        if self.request_max_age_ms != 2000:
            raise ValueError("forecasting request_max_age_ms remains the 2000 ms observation freshness limit")
        if self.decision_compute_budget_ms not in {None, 5000}:
            raise ValueError("decision_compute_budget_ms is either unset or the approved 5000 ms")
        return self

    def kronos_inference_device(self) -> InferenceDevice:
        return self.inference_device if self.kronos_device is None else self.kronos_device

    def chronos_inference_device(self) -> InferenceDevice:
        return self.inference_device if self.chronos_device is None else self.chronos_device


class PricingConfig(StrictConfig):
    enabled: bool = False
    engine_preference: str = "crr_american_remaining_calendar"
    date_level_reference: str = "quantlib_american"
    european_comparison: str = "opengreeks_bsm"
    day_count: str = "Actual365Fixed"
    year_fraction_basis: str = "actual365fixed_remaining_calendar_ns"
    risk_free_rate: NonNegativeDecimal | None = None
    rate_assumption_version: str | None = None
    dividend_assumption: str = "fail_closed"
    dividend_schedule_kind: str = "unknown"
    dividend_yield: NonNegativeDecimal | None = None
    dividend_assumption_version: str | None = None
    american_crr_steps: int = Field(default=200, ge=50, le=800)
    queue_max_items: int = Field(default=32, gt=0)
    queue_max_bytes: int = Field(default=8_388_608, gt=0)
    cache_max_items: int = Field(default=32, ge=0)
    max_scenarios_per_contract_horizon: int = Field(default=9, ge=1, le=9)
    request_max_age_ms: int = Field(default=2_000, gt=0)
    decision_compute_budget_ms: int | None = Field(default=None, gt=0)
    max_consecutive_failures: int = Field(default=3, ge=1, le=16)
    admission_max_contracts: int = Field(default=8, ge=1, le=32)

    @model_validator(mode="after")
    def fail_closed_assumptions(self) -> PricingConfig:
        if self.engine_preference != "crr_american_remaining_calendar":
            raise ValueError("unsupported pricing engine preference")
        if self.date_level_reference != "quantlib_american":
            raise ValueError("unsupported date-level American reference")
        if self.european_comparison != "opengreeks_bsm":
            raise ValueError("unsupported European comparison engine")
        if self.day_count != "Actual365Fixed":
            raise ValueError("unsupported day count")
        if self.year_fraction_basis != "actual365fixed_remaining_calendar_ns":
            raise ValueError("unsupported year-fraction basis")
        if self.dividend_assumption not in {"fail_closed", "explicit_synthetic", "explicit_verified"}:
            raise ValueError("unsupported dividend assumption")
        if self.dividend_schedule_kind not in {"unknown", "continuous_yield", "discrete_schedule"}:
            raise ValueError("unsupported dividend schedule kind")
        if self.risk_free_rate is not None and not self.rate_assumption_version:
            raise ValueError("rate assumption version required when a rate is supplied")
        if self.dividend_yield is not None and not self.dividend_assumption_version:
            raise ValueError("dividend assumption version required when a yield is supplied")
        if self.dividend_schedule_kind != "unknown" and not self.dividend_assumption_version:
            raise ValueError("dividend assumption version required when a schedule kind is known")
        if self.request_max_age_ms != 2000:
            raise ValueError("pricing request_max_age_ms remains the 2000 ms observation freshness limit")
        if self.decision_compute_budget_ms not in {None, 5000}:
            raise ValueError("decision_compute_budget_ms is either unset or the approved 5000 ms")
        return self


class RiskConfig(StrictConfig):
    max_trade_risk_pct: NonNegativeDecimal = "50.00"
    max_daily_loss_pct: NonNegativeDecimal = "50.00"
    max_open_positions: int = Field(default=1, ge=1, le=1)
    require_settled_cash: bool = True
    allow_leverage: bool = False

    @model_validator(mode="after")
    def validate_risk_limits(self) -> RiskConfig:
        if self.max_trade_risk_pct > HARD_RISK_PCT or self.max_daily_loss_pct > HARD_RISK_PCT:
            raise ValueError("V1 trade and daily risk limits may not exceed 50 percent")
        if not self.require_settled_cash or self.allow_leverage:
            raise ValueError("V1 requires settled cash and disallows leverage")
        return self


class ExecutionConfig(StrictConfig):
    max_holding_seconds: int = Field(default=900, gt=0)
    order_timeout_seconds: int = Field(default=5, gt=0)
    entry_order_type: OrderType = OrderType.LIMIT
    paper_submission_enabled: bool = False
    order_submission_enabled: bool = False
    live_trading_enabled: bool = False

    @model_validator(mode="after")
    def submission_must_remain_disabled(self) -> ExecutionConfig:
        if self.order_submission_enabled or self.live_trading_enabled or self.paper_submission_enabled:
            raise ValueError("order submission, paper submission, and live trading are disabled")
        return self


class SessionConfig(StrictConfig):
    config_version: int = Field(default=1, ge=1)
    allocated_capital: NonNegativeDecimal = STARTING_EQUITY
    max_risk_per_trade: NonNegativeDecimal = _HARD_SESSION_CAP
    max_daily_loss: NonNegativeDecimal = _HARD_SESSION_CAP
    daily_net_realized_profit_target: NonNegativeDecimal | None = None
    trading_start_ns: int | None = Field(default=None, strict=True, gt=0)
    graceful_stop: bool = False
    emergency_stop: bool = False
    decision_compute_budget_ms: int | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def session_limits_cannot_weaken_hard_caps(self) -> SessionConfig:
        if self.config_version >= 3 and self.decision_compute_budget_ms != 5000:
            raise ValueError("configuration version 3 requires the 5000 ms decision compute budget")
        if self.config_version < 3 and self.decision_compute_budget_ms is not None:
            raise ValueError("decision_compute_budget_ms requires configuration version 3")
        if self.decision_compute_budget_ms not in {None, 5000}:
            raise ValueError("decision_compute_budget_ms is either unset or the approved 5000 ms")
        if self.allocated_capital <= 0 or self.allocated_capital > STARTING_EQUITY:
            raise ValueError("allocated capital must be positive and at most simulated starting equity")
        alloc_cap = (self.allocated_capital * HARD_RISK_PCT) / Decimal("100")
        if self.max_risk_per_trade <= 0 or self.max_risk_per_trade > _HARD_SESSION_CAP:
            raise ValueError("max risk per trade cannot exceed the binding 50 dollar / 50 percent cap")
        if self.max_daily_loss <= 0 or self.max_daily_loss > _HARD_SESSION_CAP:
            raise ValueError("max daily loss cannot exceed the binding 50 dollar / 50 percent cap")
        if self.max_risk_per_trade > alloc_cap or self.max_daily_loss > alloc_cap:
            raise ValueError("session risk cannot exceed 50 percent of allocated capital")
        if self.max_risk_per_trade > self.allocated_capital or self.max_daily_loss > self.allocated_capital:
            raise ValueError("session risk cannot exceed allocated capital")
        if self.daily_net_realized_profit_target is not None and self.daily_net_realized_profit_target <= 0:
            raise ValueError("profit target must be omitted or positive")
        return self


class StorageBudgetsConfig(StrictConfig):
    analytics_queue_max_items: int = Field(default=1024, gt=0)
    analytics_queue_max_bytes: int = Field(default=33_554_432, gt=0)
    staging_max_bytes: int = Field(default=268_435_456, gt=0)
    sqlite_max_bytes: int = Field(default=67_108_864, gt=0)
    duckdb_spill_max_bytes: int = Field(default=268_435_456, gt=0)
    free_space_reserve_bytes: int = Field(default=1_073_741_824, gt=0)
    shutdown_drain_timeout_ms: int = Field(default=5000, gt=0)
    batch_max_rows: int = Field(default=2048, gt=0)
    batch_max_bytes: int = Field(default=8_388_608, gt=0)


class StorageR2Config(StrictConfig):
    """Committed YAML stays off. G2-synth live client is constructed explicitly from env."""

    enabled: bool = False
    allow_synthetic_connectivity_test: bool = False
    bucket: str = ""
    endpoint_url: str = ""

    @model_validator(mode="after")
    def r2_disabled_by_default(self) -> StorageR2Config:
        # General R2 enablement and YAML-embedded bucket/endpoint remain denied.
        # Synthetic connectivity uses build_live_r2_client(..., owner_authorized=True)
        # with local .env — not this committed config surface.
        if self.enabled:
            raise ValueError(
                "storage.r2.enabled remains false (G1 pending; real cloud path closed)"
            )
        if self.allow_synthetic_connectivity_test:
            raise ValueError(
                "allow_synthetic_connectivity_test must stay false in committed YAML; "
                "use explicit G2 synthetic client construction after owner authorization"
            )
        if self.bucket or self.endpoint_url:
            raise ValueError("R2 bucket/endpoint must stay empty in committed YAML")
        return self


class StorageDuckDBConfig(StrictConfig):
    threads: int = Field(default=2, gt=0)
    memory_limit: str = "2GB"


class CollectionConfig(StrictConfig):
    enabled: bool = False
    sink: str = "local_parquet"
    session_max_seconds: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def collection_stays_off(self) -> CollectionConfig:
        if self.enabled:
            raise ValueError("storage.collection.enabled remains false until activation ACCEPT")
        if self.sink != "local_parquet":
            raise ValueError("collection sink must remain local_parquet")
        if self.session_max_seconds != 0:
            raise ValueError("collection session_max_seconds must remain 0 until a session is authorized")
        return self


class StorageConfig(StrictConfig):
    enabled: bool = False
    allow_real_market_persistence: bool = False
    rights_evidence_path: str = ""
    sqlite_path: str = "data/operational.sqlite"
    parquet_local_root: str = "data/parquet"
    budgets: StorageBudgetsConfig = StorageBudgetsConfig()
    r2: StorageR2Config = StorageR2Config()
    duckdb: StorageDuckDBConfig = StorageDuckDBConfig()
    collection: CollectionConfig = CollectionConfig()

    @model_validator(mode="after")
    def real_persistence_stays_off(self) -> StorageConfig:
        if self.allow_real_market_persistence:
            raise ValueError(
                "allow_real_market_persistence requires recorded G1 evidence and owner unlock"
            )
        if self.rights_evidence_path:
            raise ValueError("rights_evidence_path stays empty in committed YAML")
        return self


class DashboardConfig(StrictConfig):
    enabled: bool = False
    bind_host: str = "127.0.0.1"
    bind_port: int = Field(default=8787, ge=1, le=65535)

    @model_validator(mode="after")
    def dashboard_stays_local_and_off(self) -> DashboardConfig:
        if self.enabled:
            raise ValueError("dashboard.enabled remains false in committed YAML")
        if self.bind_host not in {"127.0.0.1", "localhost", "::1"}:
            raise ValueError("dashboard bind host must be loopback")
        return self


class MembershipConfig(StrictConfig):
    """Versioned monitoring-retention defaults. Entry screening remains separate."""

    policy_version: str = "monitoring_retention_v1_20261228"
    initial_retention_minutes: int = Field(default=32, gt=0)
    missing_pair_minutes: int = Field(default=5, gt=0)
    persistent_screen_fail_minutes: int = Field(default=5, gt=0)
    spread_improvement: NonNegativeDecimal = "0.05"
    spread_improvement_minutes: int = Field(default=5, gt=0)

    @model_validator(mode="after")
    def frozen_trial_defaults(self) -> MembershipConfig:
        if self.policy_version != "monitoring_retention_v1_20261228":
            raise ValueError("membership policy_version must be monitoring_retention_v1_20261228")
        if self.initial_retention_minutes != 32:
            raise ValueError("initial monitoring retention remains 32 minutes")
        if self.missing_pair_minutes != 5 or self.persistent_screen_fail_minutes != 5:
            raise ValueError("replacement persistence remains 5 minutes")
        if self.spread_improvement != Decimal("0.05") or self.spread_improvement_minutes != 5:
            raise ValueError("spread-improvement hysteresis remains 0.05 for 5 minutes")
        return self


class StrategyConfig(StrictConfig):
    enabled: bool = False
    policy: str = "research_paper_v1"
    fill_model: str = "conservative_limit_v1"
    cost_assumption_version: str | None = None
    request_max_age_ms: int = Field(default=2_000, gt=0)

    @model_validator(mode="after")
    def strategy_stays_off(self) -> StrategyConfig:
        if self.enabled:
            raise ValueError("strategy.enabled remains false until later activation gates")
        if self.policy != "research_paper_v1":
            raise ValueError("unsupported research policy")
        if self.fill_model != "conservative_limit_v1":
            raise ValueError("unsupported fill model")
        if self.cost_assumption_version is not None:
            raise ValueError("cost_assumption_version stays null in committed YAML")
        if self.request_max_age_ms != 2000:
            raise ValueError("strategy request_max_age_ms remains 2000")
        return self


class AppConfig(StrictConfig):
    system: SystemConfig = SystemConfig()
    broker: BrokerConfig = BrokerConfig()
    universe: UniverseConfig = UniverseConfig()
    forecasting: ForecastingConfig = ForecastingConfig()
    pricing: PricingConfig = PricingConfig()
    risk: RiskConfig = RiskConfig()
    execution: ExecutionConfig = ExecutionConfig()
    session: SessionConfig = SessionConfig()
    storage: StorageConfig = StorageConfig()
    strategy: StrategyConfig = StrategyConfig()
    membership: MembershipConfig = MembershipConfig()
    dashboard: DashboardConfig = DashboardConfig()

    @model_validator(mode="after")
    def offline_replay_uses_mock(self) -> AppConfig:
        if self.system.mode is OperatingMode.OFFLINE_REPLAY and self.broker.provider is not BrokerProvider.MOCK:
            raise ValueError("offline_replay requires the mock broker")
        budget = self.session.decision_compute_budget_ms
        for section in (self.forecasting, self.pricing):
            if section.decision_compute_budget_ms is not None and section.decision_compute_budget_ms != budget:
                raise ValueError("forecasting and pricing compute budgets must match the session compute budget")
        if budget is not None:
            object.__setattr__(
                self, "forecasting", self.forecasting.model_copy(update={"decision_compute_budget_ms": budget})
            )
            object.__setattr__(
                self, "pricing", self.pricing.model_copy(update={"decision_compute_budget_ms": budget})
            )
        return self


def load_config(path: str | Path) -> AppConfig:
    """Load YAML with safe constructors and reject unknown or unsafe settings."""
    config_path = Path(path)
    try:
        text = config_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigurationError(f"could not read configuration file: {config_path}") from exc

    try:
        document = yaml.load(text, Loader=_UniqueKeySafeLoader)
    except yaml.YAMLError as exc:
        raise ConfigurationError(f"configuration is not valid safe YAML: {config_path}") from exc

    if not isinstance(document, dict):
        raise ConfigurationError("configuration root must be a mapping")

    try:
        return AppConfig.model_validate(document)
    except ValidationError:
        # Avoid echoing rejected values in command output or structured logs.
        raise ConfigurationError("configuration failed schema validation") from None
