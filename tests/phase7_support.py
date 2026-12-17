"""Shared Phase 7 paper-runtime fixtures. Synthetic books and decisions only."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

from optionsbeta.execution.paper_runtime import PaperRuntime
from optionsbeta.market_data.sessions import instant, regular_session
from optionsbeta.risk.types import ClockSample, HealthSample
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.sqlite_store import SqliteOperationalStore
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.types import DecisionKind, ResearchBook, ResearchContract, ResearchDecision

DAY = date(2026, 12, 16)
NEXT_DAY = date(2026, 12, 17)
OPEN = instant(DAY, 10, 0)
NEXT_OPEN = instant(NEXT_DAY, 10, 0)
SESSION = regular_session(DAY)
assert SESSION is not None
SESSION_END = SESSION.close_ns
FEES = VerifiedFeeSchedule(
    version="synthetic-fee-v1",
    per_contract_open="0.01",
    per_contract_close="0.01",
    synthetic=True,
)


def clock(utc_ns: int, mono_ns: int = 1) -> ClockSample:
    return ClockSample(utc_ns=utc_ns, mono_ns=mono_ns, clock_domain_id="synth-domain")


def health(sample: ClockSample, *, ready: bool = True) -> HealthSample:
    return HealthSample(
        utc_ns=sample.utc_ns,
        mono_ns=sample.mono_ns,
        clock_domain_id=sample.clock_domain_id,
        ready=ready,
        reasons=() if ready else ("health not ready",),
    )


def book(
    *,
    available: int,
    ask: str = "0.04",
    bid: str = "0.03",
    bid_size: int = 5,
    ask_size: int = 5,
    instrument_id: str = "AAPL-OPT",
) -> ResearchBook:
    return ResearchBook(
        instrument_id=instrument_id,
        bid=bid,
        ask=ask,
        bid_size=bid_size,
        ask_size=ask_size,
        source_ns=available,
        quote_time_ns=available,
        request_ns=available,
        receipt_ns=available,
        available_ns=available,
        clock_domain_id="synth-domain",
        observation_kind="source_change",
        observational_fresh=True,
        observational_skew_ok=True,
    )


def contract(*, decision_end_ns: int | None = None) -> ResearchContract:
    end = SESSION_END if decision_end_ns is None else decision_end_ns
    return ResearchContract(
        instrument_id="AAPL-OPT",
        underlying="AAPL",
        right="CALL",
        multiplier=100,
        decision_end_ns=end,
        session_decision_end_ns=end,
        dated_aapl_monthly=True,
        terms_valid=True,
    )


def decision(
    *,
    ask: str,
    quantity: int = 1,
    horizon_seconds: int = 60,
    valid_until_ns: int,
) -> ResearchDecision:
    return ResearchDecision(
        kind=DecisionKind.RESEARCH_PAPER_CANDIDATE,
        instrument_id="AAPL-OPT",
        horizon_seconds=horizon_seconds,
        buy_limit=ask,
        valid_until_ns=valid_until_ns,
        quantity=quantity,
        all_in_reserve=None,
        clock_domain_id="synth-domain",
    )


def store(tmp_path: Path, *, name: str = "ops.sqlite") -> SqliteOperationalStore:
    fence = make_fence(tmp_path / f"{name}.catalog.json")
    opened = SqliteOperationalStore(
        tmp_path / name,
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    opened.open()
    return opened


def ready_runtime(tmp_path: Path, *, paper: bool = True, committed: bool = True) -> tuple[SqliteOperationalStore, PaperRuntime]:
    opened = store(tmp_path)
    runtime = PaperRuntime(
        opened,
        fees=FEES,
        paper_submission_enabled=paper,
        committed_runtime=committed,
    )
    start_clock = clock(OPEN)
    runtime.reconcile(start_clock, health=health(start_clock))
    runtime.start(start_clock)
    return opened, runtime


def recover_runtime(tmp_path: Path, *, name: str = "ops.sqlite") -> tuple[SqliteOperationalStore, PaperRuntime]:
    fence = make_fence(tmp_path / f"{name}.catalog.json")
    opened = SqliteOperationalStore(
        tmp_path / name,
        fence=fence,
        budgets=StorageBudgets(free_space_reserve_bytes=1),
    )
    opened.open()
    runtime = PaperRuntime(opened, fees=FEES, paper_submission_enabled=True)
    runtime.recover()
    return opened, runtime


def balances(runtime: PaperRuntime) -> dict[str, object]:
    return {
        "cash": runtime.ledger.cash,
        "settled_cash": runtime.ledger.settled_cash,
        "reserved": runtime.ledger.reserved,
        "open_premium": runtime.ledger.open_premium,
        "realized_pnl": runtime.ledger.realized_pnl,
        "unrealized_pnl": runtime.ledger.unrealized_pnl,
        "daily_loss": runtime.ledger.daily_loss,
        "open_quantity": runtime.positions.open_quantity(),
        "unsettled": {key: item.amount for key, item in runtime.ledger.unsettled.items()},
    }


def enter(
    runtime: PaperRuntime,
    *,
    order_id: str,
    submit: int,
    ask: str,
    bid: str,
    quantity: int = 1,
    horizon_seconds: int = 60,
):
    sample = clock(submit)
    return runtime.try_entry(
        order_id=order_id,
        decision=decision(
            ask=ask,
            quantity=quantity,
            horizon_seconds=horizon_seconds,
            valid_until_ns=submit + 2_000_000_000,
        ),
        contract=contract(),
        book=book(available=submit, ask=ask, bid=bid),
        clock=sample,
        health=health(sample),
        cost_assumption_version=FEES.version,
    )


_ = Decimal
