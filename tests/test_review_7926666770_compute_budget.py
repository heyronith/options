"""Owner-approved amendment 7926666770: separated compute budget and fresh revalidation.

All market observations here are labeled gated test doubles. They are synthetic
engineering evidence and are not genuine Webull observations.

Computation time is advanced on a controlled clock, so these tests do not wait
for wall-clock seconds.
"""

from __future__ import annotations

import os
import threading
from decimal import Decimal
from pathlib import Path

import pytest

import optionsbeta.config as config_module
from optionsbeta.config import PricingConfig, load_config
from optionsbeta.core.decision_timing import (
    computation_age_limit_ms,
    input_change_invalidation,
    paired_budget_exceeded,
)
from optionsbeta.execution.real_owner import RealRuntimeOwner
from optionsbeta.execution.real_pipeline import BookUpdate
from optionsbeta.execution.real_source import (
    GATED_CONTRACT_ID,
    GATED_SOURCE,
    gated_aapl_contract,
    gated_book,
    gated_real_frame,
)
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import DecisionKind

pytestmark = pytest.mark.skipif(
    os.environ.get("OPTIONSBETA_FORECAST_WEIGHTS") != "1",
    reason="set OPTIONSBETA_FORECAST_WEIGHTS=1 to run local model weights",
)

NS = 1_000_000_000


class ControlledClock:
    """Paired UTC and monotonic clock advanced only by the test."""

    def __init__(self, start_utc_ns: int) -> None:
        self._utc = start_utc_ns
        self._mono = 0
        self._lock = threading.Lock()

    def utc_now_ns(self) -> int:
        with self._lock:
            return self._utc

    def monotonic_ns(self) -> int:
        with self._lock:
            return self._mono

    def advance(self, delta_ns: int) -> None:
        with self._lock:
            self._utc += delta_ns
            self._mono += delta_ns


def _fees() -> VerifiedFeeSchedule:
    return VerifiedFeeSchedule(
        version="gated-test-fee-not-live-v1",
        per_contract_open="0.01",
        per_contract_close="0.01",
        synthetic=False,
    )


def _pricing() -> PricingConfig:
    return PricingConfig(
        enabled=True,
        risk_free_rate=Decimal("0.05"),
        rate_assumption_version="gated-test-rate-not-live-v1",
        dividend_assumption="explicit_verified",
        dividend_schedule_kind="continuous_yield",
        dividend_yield=Decimal("0"),
        dividend_assumption_version="gated-test-dividend-not-live-v1",
    )


def _owner(tmp_path: Path, clock: ControlledClock, *, name: str = "amendment.sqlite") -> RealRuntimeOwner:
    config = load_config("config/system.yaml")
    frame = gated_real_frame()
    owner = RealRuntimeOwner(
        tmp_path / name,
        fees=_fees(),
        config=config,
        paper_submission_enabled=True,
        shadow=False,
        clock=clock,
        clock_domain_id=frame.request.clock_domain,
        load_models=True,
        models_root=Path(__file__).resolve().parents[1],
        pricing=_pricing(),
        forecasting=config.forecasting.model_copy(update={"enabled": True}),
        provenance_mode="gated_test_double",
    )
    owner.start()
    return owner


def _update(clock: ControlledClock, *, bid: str = "0.01", ask: str = "0.04", iv: str = "0.05", underlying_bid: str = "100.00") -> BookUpdate:
    now = clock.utc_now_ns()
    return BookUpdate(
        contract=gated_aapl_contract(),
        option_book=gated_book(instrument_id=GATED_CONTRACT_ID, available_ns=now, bid=bid, ask=ask),
        underlying_book=gated_book(
            instrument_id="AAPL",
            available_ns=now,
            bid=underlying_bid,
            ask=format(Decimal(underlying_bid) + Decimal("0.05"), "f"),
        ),
        source_kind=GATED_SOURCE,
        observed_iv=Decimal(iv),
        observed_iv_known=True,
    )


def _install_compute(owner: RealRuntimeOwner, clock: ControlledClock, *, duration_ns: int, refresh: BookUpdate | None | str = "fresh", during=None) -> None:
    original = owner._compute_off_owner

    def compute(frame, now_ns, now_mono_ns):
        result = original(frame, now_ns, now_mono_ns)
        clock.advance(duration_ns)
        if refresh == "fresh":
            owner.observe_books((_update(clock),))
        elif isinstance(refresh, BookUpdate):
            owner.observe_books((refresh,))
        if during is not None:
            during()
        return result

    owner._compute_off_owner = compute  # type: ignore[method-assign]


def _start(owner: RealRuntimeOwner, command_id: str) -> None:
    result = owner.submit_command({"command_id": command_id, "kind": "trading_start"})
    assert result.status == "applied", result.detail


def test_configuration_v3_separates_compute_budget_from_observation_freshness() -> None:
    config = load_config("config/system.yaml")
    assert config.session.config_version == 3
    assert config.session.decision_compute_budget_ms == 5000
    assert config.forecasting.request_max_age_ms == 2000
    assert config.pricing.request_max_age_ms == 2000
    assert config.strategy.request_max_age_ms == 2000
    assert config.forecasting.decision_compute_budget_ms == 5000
    assert computation_age_limit_ms(config.forecasting) == 7000
    assert config.execution.order_submission_enabled is False
    assert config.execution.live_trading_enabled is False
    assert config_module is not None


def test_version_2_configuration_keeps_previous_compute_behavior() -> None:
    config = load_config("config/system.yaml")
    previous = config.model_copy(
        update={
            "session": config.session.model_copy(update={"config_version": 2, "decision_compute_budget_ms": None}),
            "forecasting": config.forecasting.model_copy(update={"decision_compute_budget_ms": None}),
            "pricing": config.pricing.model_copy(update={"decision_compute_budget_ms": None}),
        }
    )
    validated = type(config).model_validate(previous.model_dump())
    assert validated.session.decision_compute_budget_ms is None
    assert computation_age_limit_ms(validated.forecasting) == 2000


def test_compute_budget_rejects_negative_and_excess_elapsed_time() -> None:
    assert paired_budget_exceeded(
        admission_mono_ns=10, admission_utc_ns=10, now_mono_ns=10 + 5 * NS, now_utc_ns=10 + 5 * NS
    ) is None
    assert "5000 ms" in str(
        paired_budget_exceeded(
            admission_mono_ns=10,
            admission_utc_ns=10,
            now_mono_ns=10 + 5 * NS + 1,
            now_utc_ns=10 + 5 * NS + 1,
        )
    )
    assert "backwards" in str(
        paired_budget_exceeded(admission_mono_ns=10, admission_utc_ns=10, now_mono_ns=9, now_utc_ns=10)
    )


def test_material_input_change_rule_is_deterministic() -> None:
    common = dict(
        pricing_spot=Decimal("100"),
        pricing_iv=Decimal("0.20"),
        delta=Decimal("0.50"),
        vega_per_unit_vol=Decimal("10"),
        fresh_option_spread=Decimal("0.03"),
    )
    assert input_change_invalidation(
        fresh_underlying_bid=Decimal("100"), fresh_iv=Decimal("0.20"), **common
    ) is None
    assert input_change_invalidation(
        fresh_underlying_bid=Decimal("100.02"), fresh_iv=Decimal("0.20"), **common
    ) is None
    assert input_change_invalidation(
        fresh_underlying_bid=Decimal("100.20"), fresh_iv=Decimal("0.20"), **common
    ) is not None
    assert input_change_invalidation(
        fresh_underlying_bid=Decimal("100"), fresh_iv=None, **common
    ) is not None
    missing = dict(common, delta=None)
    assert input_change_invalidation(
        fresh_underlying_bid=Decimal("100.01"), fresh_iv=Decimal("0.20"), **missing
    ) is not None


def test_valid_2_27_second_compute_with_fresh_revalidation_can_submit(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock)
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-227")
        _install_compute(owner, clock, duration_ns=2_270_000_000)
        later = gated_real_frame(request_id="compute-227", cutoff_ns=frame.request.cutoff_ns)
        result = owner.enqueue_frame(later)
        timing = owner.decision_timing[-1]
        assert result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE, result.decision.reasons
        assert timing["compute_and_queue_ms"] >= 2270
        assert timing["total_decision_age_ms"] <= 5000
        assert timing["postcompute_quote_age_ms"] <= 2000
        assert timing["submit_time_quote_age_ms"] is not None
        assert timing["submit_time_quote_age_ms"] <= 2000
        assert result.decision.buy_limit == result.decision_option_book.ask
        assert owner.loop is not None
        orders = list(owner.loop.runtime.orders.orders.values())
        assert orders, "simulated entry intent was not created"
        assert any(order.reservation_id for order in orders)
    finally:
        owner.close()


def test_stale_input_at_admission_is_rejected(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns + 3 * NS)
    owner = _owner(tmp_path, clock)
    try:
        result = owner.enqueue_frame(frame)
        assert result.decision.kind is DecisionKind.ABSTAIN
        assert any("at capture exceeds 2 s" in reason for reason in result.decision.reasons)
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()


def test_compute_longer_than_five_seconds_fails(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock)
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-slow")
        _install_compute(owner, clock, duration_ns=5_100_000_000)
        result = owner.enqueue_frame(gated_real_frame(request_id="compute-slow"))
        assert result.decision.kind is DecisionKind.ABSTAIN
        assert any("5000 ms end-to-end compute budget" in reason for reason in result.decision.reasons)
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()


def test_missing_fresh_postcompute_quote_after_long_compute_abstains(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock)
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-stale-refresh")
        _install_compute(owner, clock, duration_ns=2_270_000_000, refresh=None)
        result = owner.enqueue_frame(gated_real_frame(request_id="no-refresh"))
        assert result.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()


def test_changed_fresh_quote_that_no_longer_supports_signal_does_not_submit(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock)
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-quote-change")

        def changed() -> BookUpdate:
            clock.advance(2_270_000_000)
            return _update(clock, bid="4.00", ask="4.50")

        original = owner._compute_off_owner

        def compute(frame, now_ns, now_mono_ns):
            result = original(frame, now_ns, now_mono_ns)
            owner.observe_books((changed(),))
            return result

        owner._compute_off_owner = compute  # type: ignore[method-assign]
        result = owner.enqueue_frame(gated_real_frame(request_id="quote-change"))
        assert result.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()


def test_material_underlying_change_invalidates_prediction(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock)
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-underlying-change")
        original = owner._compute_off_owner

        def compute(frame, now_ns, now_mono_ns):
            result = original(frame, now_ns, now_mono_ns)
            clock.advance(2_270_000_000)
            owner.observe_books((_update(clock, underlying_bid="130.00"),))
            return result

        owner._compute_off_owner = compute  # type: ignore[method-assign]
        result = owner.enqueue_frame(gated_real_frame(request_id="underlying-change"))
        assert result.decision.kind is not DecisionKind.RESEARCH_PAPER_CANDIDATE
        assert any("invalidates the input-dependent prediction" in reason for reason in result.decision.reasons), (
            result.decision.reasons
        )
    finally:
        owner.close()


def test_quote_change_between_validation_and_submission_vetoes_submission(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock)
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-presubmit")
        _install_compute(owner, clock, duration_ns=2_270_000_000)
        original_persist = owner._persist_admit

        def persist(*args, **kwargs):
            value = original_persist(*args, **kwargs)
            owner.observe_books((_update(clock, bid="0.02", ask="0.05"),))
            owner._drain_book_updates(limit=16)
            return value

        owner._persist_admit = persist  # type: ignore[method-assign]
        result = owner.enqueue_frame(gated_real_frame(request_id="presubmit-change"))
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}, result.decision.reasons
        effects = owner.call_on_owner(
            lambda: [
                event
                for event in owner._store.list_events()
                if event["kind"] == "phase8_admit_effect"
            ]
        )
        assert any("changed after post-compute validation" in str(event["payload_json"]) for event in effects)
    finally:
        owner.close()


def test_stale_quote_at_submission_is_rejected(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock)
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-stale-submit")
        _install_compute(owner, clock, duration_ns=1_000_000_000)
        original_persist = owner._persist_admit

        def persist(*args, **kwargs):
            value = original_persist(*args, **kwargs)
            clock.advance(2_500_000_000)
            return value

        owner._persist_admit = persist  # type: ignore[method-assign]
        owner.enqueue_frame(gated_real_frame(request_id="stale-submit"))
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
    finally:
        owner.close()


def test_expired_decision_deadline_before_submission_does_not_submit(tmp_path: Path) -> None:
    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock)
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-deadline")
        _install_compute(owner, clock, duration_ns=1_000_000_000)
        original_persist = owner._persist_admit

        def persist(frame_arg, result, *args, **kwargs):
            if result.decision.kind is DecisionKind.RESEARCH_PAPER_CANDIDATE:
                # The result is frozen. Change the validity on the decision object
                # that submission reads, without moving the clock past the compute budget.
                object.__setattr__(result.decision, "valid_until_ns", clock.utc_now_ns())
            return original_persist(frame_arg, result, *args, **kwargs)

        owner._persist_admit = persist  # type: ignore[method-assign]
        owner.enqueue_frame(gated_real_frame(request_id="deadline-submit"))
        assert owner.loop is not None
        assert owner.loop.runtime.orders.orders == {}
        effects = owner.call_on_owner(
            lambda: [
                event["payload_json"]
                for event in owner._store.list_events()
                if event["kind"] == "phase8_admit_effect"
            ]
        )
        assert any("decision validity expired before submission" in payload for payload in effects), effects
    finally:
        owner.close()


def test_independent_emergency_exit_proceeds_during_slow_compute(tmp_path: Path) -> None:
    from test_phase8_real_runtime import _submit_pending_buy

    frame = gated_real_frame()
    clock = ControlledClock(frame.request.cutoff_ns)
    owner = _owner(tmp_path, clock)
    try:
        owner.enqueue_frame(frame)
        _start(owner, "start-exit")
        _submit_pending_buy(owner, order_id="entry-exit")
        from optionsbeta.strategy.engine import LATENCY_V1_NS

        clock.advance(LATENCY_V1_NS + 3)
        fill_at = clock.utc_now_ns()
        fill_frame = gated_real_frame(request_id="fill-exit", cutoff_ns=fill_at, mono_ns=clock.monotonic_ns())

        def fill() -> None:
            assert owner.loop is not None
            from test_phase8_real_runtime import _health_sample

            sample = owner.sample_clock()
            owner.loop.runtime.on_book(
                "entry-exit",
                fill_frame.option_book,
                clock=sample,
                health=_health_sample(sample),
            )

        owner.call_on_owner(fill)
        assert owner.loop is not None
        assert owner.loop.runtime.positions.open_quantity() == 1
        seen: dict[str, object] = {}
        started = threading.Event()
        original = owner._compute_off_owner

        def compute(frame, now_ns, now_mono_ns):
            started.set()
            result = original(frame, now_ns, now_mono_ns)
            clock.advance(2_270_000_000)
            owner.observe_books((_update(clock, bid="0.03", ask="0.05"),))
            deadline = __import__("time").monotonic() + 5
            while __import__("time").monotonic() < deadline:
                if owner.loop is not None and owner.loop.runtime.positions.open_quantity() == 0:
                    break
                __import__("time").sleep(0.01)
            seen["position_after_exit_while_computing"] = owner.loop.runtime.positions.open_quantity()
            seen["inflight"] = owner._inference_inflight
            return result

        owner._compute_off_owner = compute  # type: ignore[method-assign]
        future = owner.submit_frame(
            gated_real_frame(request_id="slow-with-exit", cutoff_ns=clock.utc_now_ns(), mono_ns=clock.monotonic_ns())
        )
        assert started.wait(10)
        emergency = owner.submit_command({"command_id": "em-during-compute", "kind": "emergency_stop"})
        assert emergency.status == "applied"
        future.result(timeout=30)
        assert seen.get("inflight") is True
        assert seen.get("position_after_exit_while_computing") == 0
        assert owner.loop.runtime.positions.open_quantity() == 0
    finally:
        owner.close()
