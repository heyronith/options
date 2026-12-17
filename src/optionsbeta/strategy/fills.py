"""Causal conservative_limit_v1 fills. Pre-arrival quotes cannot fill."""

from __future__ import annotations

from optionsbeta.strategy.types import FillResult, FillStatus, LimitIntent, ResearchBook, Side

FRESH_NS = 2_000_000_000
SKEW_NS = 1_000_000_000
CLOCK_LEAD_NS = 150_000_000
STREAM_LAG_NS = 2_000_000_000
_LEDGER_BOUND = 4096


class LiquidityLedger:
    """Displayed size at a source-change identity is consumed once per side."""

    def __init__(self, *, max_keys: int = _LEDGER_BOUND) -> None:
        self._consumed: dict[tuple[object, ...], int] = {}
        self._intent_remaining: dict[str, int] = {}
        self._intent_terminal: dict[str, str] = {}
        self._max_keys = max_keys
        self._max_intents = max_keys

    def remaining(self, book: ResearchBook, *, side: Side) -> int:
        displayed = int(book.ask_size if side is Side.BUY else book.bid_size)
        used = self._consumed.get((*book.liquidity_identity(), side.value), 0)
        return max(0, displayed - used)

    def consumed_size(self, identity: tuple[object, ...], *, side: Side) -> int:
        return self._consumed.get((*tuple(identity), side.value), 0)

    def consume(self, book: ResearchBook, *, side: Side, quantity: int) -> None:
        key = (*book.liquidity_identity(), side.value)
        if key not in self._consumed and len(self._consumed) >= self._max_keys:
            raise ValueError("liquidity ledger bound exceeded")
        self._consumed[key] = self._consumed.get(key, 0) + quantity

    def remaining_intent(self, intent: LimitIntent) -> int:
        return self._intent_remaining.get(intent.intent_id, intent.quantity)

    def record_intent(self, intent: LimitIntent, *, filled: int, terminal: str | None) -> None:
        if intent.intent_id not in self._intent_remaining and len(self._intent_remaining) >= self._max_intents:
            raise ValueError("intent ledger bound exceeded")
        remaining = max(0, self.remaining_intent(intent) - filled)
        self._intent_remaining[intent.intent_id] = remaining
        if terminal is not None or remaining == 0:
            if intent.intent_id not in self._intent_terminal and len(self._intent_terminal) >= self._max_intents:
                raise ValueError("intent ledger bound exceeded")
            self._intent_terminal[intent.intent_id] = terminal or "filled"

    def snapshot(self) -> dict[str, object]:
        return {
            "consumed": [
                {"key": list(key), "used": used} for key, used in self._consumed.items()
            ],
            "intent_remaining": dict(self._intent_remaining),
            "intent_terminal": dict(self._intent_terminal),
        }

    @classmethod
    def from_snapshot(cls, payload: dict[str, object] | None) -> LiquidityLedger:
        ledger = cls()
        if not payload:
            return ledger
        consumed = payload.get("consumed") or []
        if not isinstance(consumed, list):
            raise ValueError("liquidity snapshot consumed is invalid")
        for item in consumed:
            if not isinstance(item, dict):
                raise ValueError("liquidity snapshot item is invalid")
            key = tuple(item["key"])
            ledger._consumed[key] = int(item["used"])
        remaining = payload.get("intent_remaining") or {}
        terminal = payload.get("intent_terminal") or {}
        if not isinstance(remaining, dict) or not isinstance(terminal, dict):
            raise ValueError("liquidity snapshot intents are invalid")
        ledger._intent_remaining = {str(key): int(value) for key, value in remaining.items()}
        ledger._intent_terminal = {str(key): str(value) for key, value in terminal.items()}
        return ledger

    def restore_intent(self, intent_id: str, *, remaining: int, terminal: str | None) -> None:
        self._intent_remaining[intent_id] = max(0, remaining)
        if terminal is not None or remaining <= 0:
            self._intent_terminal[intent_id] = terminal or "filled"

    def restore_consume(
        self,
        *,
        identity: tuple[object, ...] | None,
        side: Side,
        quantity: int,
    ) -> None:
        if identity is None or quantity <= 0:
            return
        key = (*tuple(identity), side.value)
        if key not in self._consumed and len(self._consumed) >= self._max_keys:
            raise ValueError("liquidity ledger bound exceeded")
        self._consumed[key] = self._consumed.get(key, 0) + quantity


def _http_admitted(book: ResearchBook, arrival_ns: int) -> bool:
    if book.request_ns is None:
        return book.receipt_ns >= arrival_ns
    return book.request_ns >= arrival_ns


def _observational_age_ns(book: ResearchBook, now_ns: int) -> int:
    if book.request_ns is not None:
        return now_ns - book.request_ns
    return now_ns - book.receipt_ns


def _causal_book(book: ResearchBook, *, now_ns: int, clock_domain_id: str) -> str | None:
    if book.clock_domain_id != clock_domain_id:
        return "clock domain mismatch"
    if book.available_ns > now_ns:
        return "future availability cannot fill"
    if book.source_ns > book.receipt_ns + CLOCK_LEAD_NS:
        return "source stamp leads receipt beyond clock-uncertainty bound"
    if book.source_ns > now_ns + CLOCK_LEAD_NS:
        return "source stamp leads local now beyond clock-uncertainty bound"
    if book.receipt_ns > book.available_ns:
        return "receipt after availability"
    if book.request_ns is not None and book.request_ns > book.receipt_ns:
        return "request after receipt"
    if book.available_ns < book.receipt_ns:
        return "availability precedes receipt"
    age = _observational_age_ns(book, now_ns)
    if age < 0:
        return "request or receipt is in the future"
    if age > FRESH_NS:
        return "observational freshness exceeds 2 s"
    if book.request_ns is None:
        lag = book.receipt_ns - book.source_ns
        if lag > STREAM_LAG_NS:
            return "stream provider-event lag exceeds bound"
    return None


def simulate_limit_fill(
    intent: LimitIntent,
    book: ResearchBook | None,
    ledger: LiquidityLedger,
    *,
    now_ns: int,
    session_or_contract_eligible: bool,
) -> FillResult:
    if intent.intent_id in ledger._intent_terminal:
        remaining = ledger.remaining_intent(intent)
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=remaining,
            reason="intent is terminal",
        )
    if intent.cancelled:
        remaining = ledger.remaining_intent(intent)
        ledger.record_intent(intent, filled=0, terminal="cancelled")
        return FillResult(status=FillStatus.CANCELLED, remaining_qty=remaining, reason="cancelled")
    if not intent.eligible or not session_or_contract_eligible:
        remaining = ledger.remaining_intent(intent)
        ledger.record_intent(intent, filled=0, terminal="rejected")
        return FillResult(
            status=FillStatus.REJECTED,
            remaining_qty=remaining,
            reason="lost contract or session eligibility",
        )
    valid_until = intent.valid_until_ns if intent.valid_until_ns is not None else intent.timeout_ns
    if now_ns >= intent.timeout_ns or now_ns >= intent.decision_end_ns or now_ns >= valid_until:
        remaining = ledger.remaining_intent(intent)
        ledger.record_intent(intent, filled=0, terminal="timeout")
        return FillResult(
            status=FillStatus.TIMEOUT,
            remaining_qty=remaining,
            reason="timeout is not a fill",
        )
    remaining_intent = ledger.remaining_intent(intent)
    if remaining_intent <= 0:
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=0,
            reason="intent is terminal",
        )
    if book is None:
        return FillResult(
            status=FillStatus.NO_QUOTE_EVIDENCE,
            remaining_qty=remaining_intent,
            reason="no post-arrival book",
        )
    if book.instrument_id != intent.instrument_id:
        return FillResult(
            status=FillStatus.REJECTED,
            remaining_qty=remaining_intent,
            reason="book identity mismatch",
        )
    causal = _causal_book(book, now_ns=now_ns, clock_domain_id=intent.clock_domain_id)
    if causal is not None:
        status = (
            FillStatus.REJECTED
            if causal in {"clock domain mismatch", "source stamp leads local now beyond clock-uncertainty bound"}
            else FillStatus.UNFILLED
        )
        return FillResult(status=status, remaining_qty=remaining_intent, reason=causal)
    if not _http_admitted(book, intent.arrival_ns):
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=remaining_intent,
            reason="pre-arrival or pre-submit quote cannot fill",
        )
    if book.available_ns < intent.arrival_ns:
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=remaining_intent,
            reason="availability precedes simulated arrival",
        )
    if not book.observational_fresh or not book.observational_skew_ok:
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=remaining_intent,
            reason="observational freshness or skew check failed",
        )
    if book.ask < book.bid or book.bid_size <= 0 or book.ask_size <= 0:
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=remaining_intent,
            reason="stale, crossed, one-sided, or missing-size book",
        )
    if intent.side is Side.BUY:
        if book.ask > intent.limit_price:
            return FillResult(
                status=FillStatus.UNFILLED,
                remaining_qty=remaining_intent,
                reason="limit not marketable",
            )
        fill_price = book.ask
    else:
        if book.bid < intent.limit_price:
            return FillResult(
                status=FillStatus.UNFILLED,
                remaining_qty=remaining_intent,
                reason="limit not marketable",
            )
        fill_price = book.bid
    available = ledger.remaining(book, side=intent.side)
    if available <= 0:
        return FillResult(
            status=FillStatus.UNFILLED,
            remaining_qty=remaining_intent,
            reason="displayed size already consumed",
        )
    filled = min(remaining_intent, available)
    ledger.consume(book, side=intent.side, quantity=filled)
    remaining = remaining_intent - filled
    ledger.record_intent(intent, filled=filled, terminal="filled" if remaining == 0 else None)
    status = FillStatus.FILLED if remaining == 0 else FillStatus.PARTIAL
    return FillResult(
        status=status,
        filled_qty=filled,
        remaining_qty=remaining,
        fill_price=fill_price,
        liquidity_identity=book.liquidity_identity(),
        reason="post-arrival limit fill",
    )
