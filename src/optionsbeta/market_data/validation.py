"""Finite, aggregate-only regular-session exercise of the real runtime."""

import asyncio
from collections import Counter
from collections.abc import Callable
from itertools import groupby, pairwise

from .rate_limit import WINDOW, Endpoint
from .runtime import MarketRuntime, Status
from .sessions import MINUTE, SECOND, market_date, regular_session


def session_window(now: int, minutes: int = 10) -> bool:
    session = regular_session(market_date(now))
    return bool(session and session.contains(now) and now + minutes * MINUTE < session.close_ns)


def distribution(values: list[int]) -> dict[str, int]:
    """Nearest-rank empirical quantiles, without interpolation."""
    if not values:
        return {"n": 0}
    ordered = sorted(values)
    return {
        "n": len(values),
        **{f"p{p}": ordered[(len(values) * p - 1) // 100] for p in (50, 95, 99)},
        "max": ordered[-1],
    }


def peak_window(starts: list[int]) -> int:
    first = peak = 0
    for i, value in enumerate(starts):
        while starts[first] + WINDOW <= value:
            first += 1
        peak = max(peak, i - first + 1)
    return peak


def fraction(n: int, total: int) -> float | None:
    return n / total if total else None


def coverage(views: list[int], slots: list[int], tails: list[int]) -> dict:
    runs = [(present, len(list(rows))) for present, rows in groupby(map(bool, views))]
    return dict(
        samples=len(views),
        with_pairs=sum(map(bool, views)),
        available_fraction=fraction(sum(map(bool, views)), len(views)),
        synchronized_fraction=fraction(sum(views), sum(slots)),
        pair_count=sum(views),
        admitted_count=sum(slots),
        longest_available_samples=max((n for present, n in runs if present), default=0),
        longest_empty_samples=max((n for present, n in runs if not present), default=0),
        candle_samples=sum(map(bool, tails)),
        candle_tail=distribution(tails),
    )


async def exercise(engine: MarketRuntime, reconnect: Callable[[], None]) -> dict:
    """Use one already-authorized, warmed budget. No recording or order interfaces."""
    b = engine.budgets
    if not session_window(b.clock.utc_now_ns(), 3):
        return {"status": "outside_validation_window"}
    result = {}
    started = b.clock.monotonic_ns()
    before = after = 0
    controlled = False
    gap_blocked = False
    prior = 0
    stock = engine.config.tickers[0]
    bars = 0
    max_admitted = max_qualified = 0
    rth_session_seen = False
    sampled = []
    slots = []
    tails = []
    recovery_ns = None
    watch = None

    async def observe_recovery(start: int, generation: int) -> None:
        nonlocal recovery_ns
        while True:
            engine.changed.clear()
            if engine.stream.generation > generation and engine.status == Status.READY:
                if any(engine.snapshot(s) for s in engine.poller.contracts):
                    recovery_ns = b.clock.monotonic_ns() - start
                    return
            await engine.changed.wait()

    async with asyncio.TaskGroup() as group:
        group.create_task(engine.run())
        try:
            # Periodic observation is independent of the engine's dispatch loop.
            for i in range(130):
                await b.sleep(1)
                if (
                    not session_window(b.clock.utc_now_ns(), 0)
                    or b.clock.monotonic_ns() - started > 140 * SECOND
                ):
                    break
                if engine.universe:
                    max_qualified = max(max_qualified, len(engine.universe.contracts))
                max_admitted = max(max_admitted, len(engine.poller.contracts))
                tails.append(len(engine.candles(stock)))
                slots.append(len(engine.poller.contracts))
                bars = max(bars, tails[-1])
                book = engine.state.latest(
                    stock, b.clock.utc_now_ns(), engine.poller.policy.max_age_ns
                )
                if book and book.session == "RTH":
                    rth_session_seen = True
                views = 0
                if engine.status == Status.READY:
                    for symbol in engine.poller.contracts:
                        view = engine.snapshot(symbol)
                        if view:
                            views += 1
                            if not controlled:
                                before += 1
                            elif view.stream_generation > prior:
                                after += 1
                sampled.append(views)
                if i == 64 and engine.stream.ready:
                    prior = engine.stream.generation
                    trigger = b.clock.monotonic_ns()
                    reconnect()
                    watch = group.create_task(observe_recovery(trigger, prior))
                    controlled = True
                    gap_blocked = not engine.stream.ready and engine.status != Status.READY
            result.update(
                final_state=engine.status.value,
                discovery_failure=engine.discovery_failure,
                stream_failure=engine.stream.failure,
                bar_failure=engine.bar_coverage[stock].failure
                if stock in engine.bar_coverage
                else None,
                sustainable=engine.admission.sustainable,
                excluded_capacity=engine.excluded_capacity,
            )
        finally:
            if watch:
                watch.cancel()
            engine.stop()
    calls = [a for a in b.history if a.endpoint == Endpoint.OPTIONS and a.started_ns >= started]
    starts = [a.started_ns for a in calls]
    reports = list(engine.poller.history)
    peak = peak_window(starts)
    cap = b.limits[Endpoint.OPTIONS].capacity
    paced = all(y - x >= b.spacing_ns for x, y in pairwise(starts))
    completed = controlled and gap_blocked and after > 0 and len(engine.stream.gaps) > 0
    multi = sum(len(r.received) > 1 for r in reports)
    elapsed = b.clock.monotonic_ns() - started
    complete = bool(
        before
        and completed
        and multi >= 2
        and bars
        and paced
        and peak <= cap
        and result["final_state"] == Status.READY
        and len(sampled) == 130
        and len(calls) < b.history.maxlen
        and len(reports) < engine.poller.history.maxlen
    )
    requested = sum(len(r.requested) for r in reports)
    result.update(
        first_65=coverage(sampled[:65], slots[:65], tails[:65]),
        last_65=coverage(sampled[65:], slots[65:], tails[65:]),
        overall=coverage(sampled, slots, tails),
        reconnect_to_first_pair_ns=recovery_ns,
        received_fraction=fraction(sum(len(r.received) for r in reports), requested),
        usable_fraction=fraction(sum(len(r.usable) for r in reports), requested),
        status="exercise_observed" if complete else "incomplete",
        elapsed_ns=elapsed,
        sample_count=len(sampled),
        rth_session_seen=rth_session_seen,
        qualified=max_qualified,
        admitted=max_admitted,
        samples_with_pairs=sum(n > 0 for n in sampled),
        sampled_pairs=distribution(sampled),
        pairs_before=before,
        pairs_after=after,
        forced_reconnect=controlled,
        gap_blocked=gap_blocked,
        recovered=completed,
        gaps=len(engine.stream.gaps),
        generations=engine.stream.generation,
        complete_bar_tail=bars,
        mqtt_peak=getattr(engine.stream.transport, "peak", 0),
        overflows=getattr(engine.stream.transport, "overflows", 0),
        requests=len(calls),
        multi_symbol_batches=multi,
        failures=dict(Counter(x.failure.value for x in calls if x.failure)),
        batch_failures=dict(Counter(x.failure.value for x in reports if x.failure)),
        peak_requests_60s=peak,
        cap_60s=cap,
        remaining_slots_at_peak=cap - peak,
        paced=paced,
        latency_ns=distribution([x.latency_ns for x in calls]),
        wait_ns=distribution([x.wait_ns for x in calls]),
        processing_ns=distribution([r.processing_ns for r in reports]),
        backlog=distribution([r.backlog for r in reports]),
        requested=requested,
        received=sum(len(r.received) for r in reports),
        usable=sum(len(r.usable) for r in reports),
        option_age_at_receipt_ns=distribution([v for r in reports for v in r.ages_ns]),
        stock_age_at_pair_ns=distribution([v for r in reports for v in r.stock_ages_ns]),
    )
    return result
