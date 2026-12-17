"""Direct Chronos versus structural CRR. Paths stay separate."""

from __future__ import annotations

from decimal import Decimal

from optionsbeta.strategy.types import ComparisonMarks, ResearchBook


def disagreement(marks: ComparisonMarks) -> Decimal:
    if marks.averaged:
        raise ValueError("structural and direct marks are not averaged")
    return abs(marks.direct_chronos_observed_mid - marks.structural_crr_median_mark)


def disagreement_exceeds_spread(marks: ComparisonMarks, book: ResearchBook) -> bool:
    return disagreement(marks) > book.spread


def both_clear_ask_plus_fees(
    marks: ComparisonMarks,
    *,
    ask: Decimal,
    fee_per_share: Decimal,
) -> bool:
    hurdle = ask + fee_per_share
    return marks.direct_chronos_observed_mid >= hurdle and marks.structural_crr_median_mark >= hurdle
