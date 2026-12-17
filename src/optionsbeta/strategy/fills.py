"""Causal conservative_limit_v1 fills. Pre-arrival quotes cannot fill."""

from __future__ import annotations

from optionsbeta.strategy.types import FillResult, FillStatus, LimitIntent, ResearchBook, Side


class LiquidityLedger:
    """Displayed size at a source-change identity is consumed once."""

    def __init__(self) -> None:
        self._consumed: dict[tuple[object, ...], int] = {}

    def remaining(self, book: ResearchBook, *, side: Side) -> int:
        displayed = int(book.ask_size if side is Side.BUY else book.bid_size)
        used = self._consumed.get(book.liquidity_identity(), 0)
        return max(0, displayed - used)

    def consume(self, book: ResearchBook, *, side: Side, quantity: int) -> None:
        key = book.liquidity_identity()
        self._consumed[key] = self._consumed.get(key, 0) + quantity


def _http_admitted(book: ResearchBook, arrival_ns: int) -> bool:
    if book.request_ns is None:
        return book.receipt_ns >= arrival_ns
    return book.request_ns >= arrival_ns


def _book_eligible(book: ResearchBook) -> bool:
    if not book.observational_fresh or not book.observational_skew_ok:
        return False
    if book.ask < book.bid:
        return False
    if book.bid_size <= 0 or book.ask_size <= 0:
        return False
    return True


def simulate_limit_fill(
    intent: LimitIntent,
    book: ResearchBook | None,
    ledger: LiquidityLedger,
    *,
    now_ns: int,
    session_or_contract_eligible: bool,
) -> FillResult:
    if intent.cancelled:
        return FillResult(status=FillStatus.CANCELLED, remaining_qty=intent.quantity, reason="cancelled")
    if not intent.eligible or not session_or_contract_eligible:
        return FillResult(
            status=FillStatus.REJECTED,
            remaining_qty=intent.quantity,
            reason="lost contract or session eligibility",
        )
    if now_ns >= intent.timeout_ns or now_ns >= intent.decision_end_ns:
        return FillResult(
            status=FillStatus.TIMEOUT,
            remaining_qty=intent.quantity,
            reason="timeout is not a fill",
        )
    if book is None:
        return FillResult(
            status=FillStatus.NO_QUOTE_EVIDENCE,
            remaining_qty=intent.quantity,
            reason="no post-arrival book",
        )
    if book.instrument_id != intent.instrument_id:
        return FillResult(
            status=FillStatus.REJECTED,
            remaining_qty=intent.quantity,
            reason="book identity mismatch",
        )
    if not _http_admitted(book, intent.arrival_ns):
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=intent.quantity,
            reason="pre-arrival or pre-submit quote cannot fill",
        )
    if book.available_ns < intent.arrival_ns:
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=intent.quantity,
            reason="availability precedes simulated arrival",
        )
    if not _book_eligible(book):
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=intent.quantity,
            reason="stale, crossed, one-sided, or missing-size book",
        )
    if intent.side is Side.BUY:
        if book.ask > intent.limit_price:
            return FillResult(
                status=FillStatus.UNFILLED,
                remaining_qty=intent.quantity,
                reason="limit not marketable",
            )
        fill_price = book.ask
    else:
        if book.bid < intent.limit_price:
            return FillResult(
                status=FillStatus.UNFILLED,
                remaining_qty=intent.quantity,
                reason="limit not marketable",
            )
        fill_price = book.bid
    available = ledger.remaining(book, side=intent.side)
    if available <= 0:
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=intent.quantity,
            reason="displayed size already consumed",
        )
    filled = min(intent.quantity, available)
    ledger.consume(book, side=intent.side, quantity=filled)
    remaining = intent.quantity - filled
    status = FillStatus.FILLED if remaining == 0 else FillStatus.PARTIAL
    return FillResult(
        status=status,
        filled_qty=filled,
        remaining_qty=remaining,
        fill_price=fill_price,
        liquidity_identity=book.liquidity_identity(),
        reason="post-arrival limit fill",
    )
