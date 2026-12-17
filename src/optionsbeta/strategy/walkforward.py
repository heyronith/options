"""Chronological walk-forward harness. Engineering ACCEPT may report insufficient sample."""

from __future__ import annotations

from dataclasses import dataclass

POLICY_FREEZE = {
    "policy": "research_paper_v1",
    "fill_model": "conservative_limit_v1",
    "fee_version": None,
    "latency_version": "latency_v1",
    "holdout_tuned": False,
    "ranking_score": None,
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


def insufficient_real_data_report(*, prospective_session_count: int) -> WalkForwardReport:
    return WalkForwardReport(
        fixture_tests="engineering fixtures only",
        prospective_session_count=prospective_session_count,
        insufficient_sample=prospective_session_count < 1,
        promotion=False,
        holdout_fixed_before_scoring=True,
        purged_horizon_seconds=900,
        notes=(
            "no promotion claim",
            "forward evaluation protocol frozen before any sample",
            "synthetic profit is not edge",
        ),
    )
