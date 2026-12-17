"""Research tie-break only. ranking_score stays unset."""

from __future__ import annotations

from optionsbeta.strategy.types import ComparisonMarks, ResearchBook


def research_tie_break_key(
    marks: ComparisonMarks,
    book: ResearchBook,
) -> tuple[int, object, str]:
    return (marks.horizon_seconds, book.spread, marks.instrument_id)


def ranking_score_unset() -> None:
    return None
