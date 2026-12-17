"""Chronological walk-forward harness. Engineering ACCEPT may report insufficient sample."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

POLICY_FREEZE = {
    "policy": "research_paper_v1",
    "fill_model": "conservative_limit_v1",
    "fee_version": None,
    "latency_version": "latency_v1",
    "holdout_tuned": False,
    "ranking_score": None,
    "promotion": False,
}

EVAL_CONFIG = {
    "holdout_sessions": 1,
    "min_train_sessions": 1,
    "min_prospective_sessions": 20,
    "purge_horizon_ns": 900_000_000_000,
    "holdout_fixed_before_scoring": True,
    "promotion": False,
}


@dataclass(frozen=True, slots=True)
class WalkForwardReport:
    fixture_tests: str
    prospective_session_count: int
    insufficient_sample: bool
    promotion: bool
    holdout_fixed_before_scoring: bool
    purged_horizon_seconds: int
    notes: tuple[str, ...]
    baseline_cost_aware_pnl: str | None = None
    strategy_cost_aware_pnl: str | None = None
    holdout_fixed: bool = True
    sample_uncertainty: str | None = None
    filled_count: int = 0


@dataclass(frozen=True, slots=True)
class FixtureMetricRow:
    session_date: str
    baseline_pnl: Decimal
    strategy_pnl: Decimal
    fees: Decimal
    filled: bool


def chronological_splits(session_dates: tuple[str, ...], *, holdout_sessions: int) -> tuple[tuple[str, ...], tuple[str, ...]]:
    if holdout_sessions < 1:
        raise ValueError("final holdout must be fixed before scoring claims")
    ordered = tuple(sorted(session_dates))
    if len(ordered) <= holdout_sessions:
        return ordered, ()
    return ordered[:-holdout_sessions], ordered[-holdout_sessions:]


def purge_overlapping(train: tuple[str, ...], test: tuple[str, ...], *, purge: int) -> tuple[str, ...]:
    if purge < 0:
        raise ValueError("purge must be non-negative")
    if purge == 0 or not train or not test:
        return train
    return train[:-purge] if len(train) > purge else ()


def purge_overlapping_sessions(
    train: tuple[tuple[str, int, int], ...],
    *,
    test_start_ns: int,
    hold_horizon_ns: int,
) -> tuple[tuple[str, int, int], ...]:
    """Drop train sessions whose holding/label interval overlaps the test start."""
    kept: list[tuple[str, int, int]] = []
    for session, start_ns, end_ns in train:
        overlap_end = end_ns + hold_horizon_ns
        if end_ns >= test_start_ns or overlap_end > test_start_ns:
            continue
        if start_ns >= test_start_ns:
            continue
        kept.append((session, start_ns, end_ns))
    return tuple(kept)


def fixture_cost_aware_metrics(rows: tuple[FixtureMetricRow, ...]) -> tuple[Decimal, Decimal]:
    filled = tuple(item for item in rows if item.filled)
    baseline = sum((item.baseline_pnl - item.fees for item in filled), Decimal("0"))
    strategy = sum((item.strategy_pnl - item.fees for item in filled), Decimal("0"))
    return baseline, strategy


def replay_cost_aware_metrics(rows: tuple[FixtureMetricRow, ...]) -> tuple[Decimal, Decimal]:
    """Cost-aware metrics from labeled replay outcomes. Unfilled rows contribute nothing."""
    return fixture_cost_aware_metrics(rows)


def metric_row_from_cycle(session_date: str, cycle: object) -> FixtureMetricRow:
    """Build walk-forward metrics from durable cycle replay outcomes. Not edge."""
    from optionsbeta.strategy.types import FillStatus

    fill = getattr(cycle, "fill", None)
    exit_fill = getattr(cycle, "exit_fill", None)
    net = getattr(cycle, "net_cost", None)
    no_change = getattr(cycle, "baseline_no_change_net", None)
    filled = (
        fill is not None
        and getattr(fill, "status", None) is FillStatus.FILLED
        and exit_fill is not None
        and getattr(exit_fill, "status", None) is FillStatus.FILLED
        and net is not None
    )
    strategy = Decimal(net) if filled else Decimal("0")
    baseline = Decimal(no_change) if filled and no_change is not None else Decimal("0")
    return FixtureMetricRow(
        session_date=session_date,
        baseline_pnl=baseline,
        strategy_pnl=strategy,
        fees=Decimal("0"),
        filled=filled,
    )


def sample_uncertainty(rows: tuple[FixtureMetricRow, ...]) -> str | None:
    filled = tuple(item.strategy_pnl - item.fees for item in rows if item.filled)
    if len(filled) < 2:
        return "insufficient_sample"
    mean = sum(filled, Decimal("0")) / Decimal(len(filled))
    variance = sum(((item - mean) ** 2 for item in filled), Decimal("0")) / Decimal(len(filled) - 1)
    return format(variance.sqrt(), "f")


def insufficient_real_data_report(
    *,
    prospective_session_count: int,
    fixture_rows: tuple[FixtureMetricRow, ...] = (),
) -> WalkForwardReport:
    baseline = strategy = None
    uncertainty = None
    filled_count = 0
    if fixture_rows:
        base, strat = replay_cost_aware_metrics(fixture_rows)
        baseline = format(base, "f")
        strategy = format(strat, "f")
        uncertainty = sample_uncertainty(fixture_rows)
        filled_count = sum(1 for item in fixture_rows if item.filled)
    min_sessions = int(EVAL_CONFIG["min_prospective_sessions"])
    insufficient = prospective_session_count < min_sessions or filled_count < min_sessions
    if not fixture_rows:
        insufficient = prospective_session_count < min_sessions
        uncertainty = "insufficient_sample"
    return WalkForwardReport(
        fixture_tests="engineering fixtures only",
        prospective_session_count=prospective_session_count,
        insufficient_sample=insufficient,
        promotion=False,
        holdout_fixed_before_scoring=bool(EVAL_CONFIG["holdout_fixed_before_scoring"]),
        purged_horizon_seconds=900,
        baseline_cost_aware_pnl=baseline,
        strategy_cost_aware_pnl=strategy,
        sample_uncertainty=uncertainty,
        filled_count=filled_count,
        notes=(
            "no promotion claim",
            "forward evaluation protocol frozen before any sample",
            "synthetic profit is not edge",
            "insufficient until frozen sample criteria are met",
        ),
    )
