"""Finite, aggregate-only regular-session exercise of the real runtime."""

import asyncio
from collections import Counter
from collections.abc import Callable
from itertools import groupby, pairwise

from .diagnostics import distribution
from .pilot import equity, prepare
from .rate_limit import WINDOW, Endpoint
from .runtime import MarketRuntime, Status
from .sessions import MINUTE, SECOND, market_date, regular_session
from .temporal import observation_skew_ns, quote_change_skew_ns


def session_window(now: int, minutes: int = 10) -> bool:
    session = regular_session(market_date(now))
    return bool(session and session.contains(now) and now + minutes * MINUTE < session.close_ns)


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


def pilot_gates(report: dict) -> dict[str, bool]:
    """Candidate observational acceptance targets (not provider-confirmed as-of).

    Quote-change / strict event-time metrics remain diagnostic via
    ``strict_diagnostic_gates`` and dual-coverage fields.
    """
    observed = report.get("observational_post_warmup_excluding_recovery", {})
    samples = observed.get("samples", 0)
    slots = observed.get("admitted_count", 0)
    recovery = report.get("reconnect_to_first_observed_pair_ns")
    return dict(
        full_run=report.get("sample_count") == 130 and samples >= 105 and slots == 5 * samples,
        availability=samples > 0 and 100 * observed.get("with_pairs", 0) >= 95 * samples,
        synchronized=slots > 0 and 100 * observed.get("pair_count", 0) >= 80 * slots,
        candles=samples > 0 and 100 * observed.get("candle_samples", 0) >= 95 * samples,
        recovery=bool(
            report.get("recovered")
            and report.get("gap_blocked")
            and recovery is not None
            and 0 <= recovery <= 20 * SECOND
        ),
        connections=bool(
            report.get("forced_reconnect")
            and report.get("generations") == 2
            and report.get("gaps") == 1
            and report.get("overflows") == 0
        ),
        budget=bool(
            report.get("paced")
            and report.get("remaining_slots_at_peak", -1) >= 0
            and not report.get("failures", {}).get("throttled")
        ),
    )


def strict_diagnostic_gates(report: dict) -> dict[str, bool]:
    """Original strict quote-change baseline — diagnostic comparison only."""
    observed = report.get("post_warmup_excluding_recovery", {})
    samples = observed.get("samples", 0)
    slots = observed.get("admitted_count", 0)
    recovery = report.get("reconnect_to_first_pair_ns")
    return dict(
        full_run=report.get("sample_count") == 130 and samples >= 105 and slots == 5 * samples,
        availability=samples > 0 and 100 * observed.get("with_pairs", 0) >= 95 * samples,
        synchronized=slots > 0 and 100 * observed.get("pair_count", 0) >= 80 * slots,
        candles=samples > 0 and 100 * observed.get("candle_samples", 0) >= 95 * samples,
        recovery=bool(
            report.get("recovered")
            and report.get("gap_blocked")
            and recovery is not None
            and 0 <= recovery <= 20 * SECOND
        ),
        connections=bool(
            report.get("forced_reconnect")
            and report.get("generations") == 2
            and report.get("gaps") == 1
            and report.get("overflows") == 0
        ),
        budget=bool(
            report.get("paced")
            and report.get("remaining_slots_at_peak", -1) >= 0
            and not report.get("failures", {}).get("throttled")
        ),
    )


async def exercise(engine: MarketRuntime, reconnect: Callable[[], None]) -> dict:
    """Use one already-authorized, warmed budget. No recording or order interfaces.

    Measures candidate observational coverage and retained strict quote-change
    diagnostics independently at the same atomic sample cutoff.
    """
    b = engine.budgets
    if not session_window(b.clock.utc_now_ns(), 6 if engine.staged else 3):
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
    observed_sampled = []
    slots = []
    tails = []
    recovery_ns = None
    observational_recovery_ns = None
    watch = None
    pilot_start = started
    connected = fresh = 0
    misses = Counter()
    recovery_slots = 0
    observational_recovery_slots = 0
    policy = engine.poller.policy

    async def observe_recovery(start: int, generation: int) -> None:
        nonlocal recovery_ns, observational_recovery_ns
        while True:
            engine.changed.clear()
            if engine.stream.generation > generation and engine.transport_status == Status.READY:
                sample = engine.measure()
                if observational_recovery_ns is None and sample.clock_ok and sample.observational:
                    observational_recovery_ns = b.clock.monotonic_ns() - start
                # Strict diagnostic recovery: first quote-change baseline pair.
                if recovery_ns is None and sample.clock_ok and sample.event_time:
                    recovery_ns = b.clock.monotonic_ns() - start
                if recovery_ns is not None and observational_recovery_ns is not None:
                    return
            await engine.changed.wait()

    async with asyncio.TaskGroup() as group:
        group.create_task(engine.run())
        try:
            if engine.staged:
                async with asyncio.timeout(110):
                    prepared = await prepare(engine, stock, result)
                pilot_start = b.clock.monotonic_ns()
                if not prepared:
                    result.update(
                        status="incomplete",
                        sample_count=0,
                        elapsed_ns=pilot_start - started,
                        stream_failure=engine.stream.failure,
                    )
                    return result
            for i in range(130):
                await b.sleep(1)
                if (
                    not session_window(b.clock.utc_now_ns(), 0)
                    or b.clock.monotonic_ns() - pilot_start > 140 * SECOND
                ):
                    break
                if engine.universe:
                    max_qualified = max(max_qualified, len(engine.universe.contracts))
                max_admitted = max(max_admitted, len(engine.poller.contracts))
                tails.append(len(engine.candles(stock)))
                slots.append(len(engine.poller.contracts))
                bars = max(bars, tails[-1])
                # Runtime-owned atomic cutoff for both modes (no external equality gate).
                sample = engine.measure()
                now = sample.cutoff_ns
                book = engine.state.latest(
                    stock, now, policy.max_observation_age_ns, now_mono_ns=sample.mono_ns
                )
                if book and book.session == "RTH":
                    rth_session_seen = True
                connected += int(engine.stream.connected)
                fresh += int(equity(engine, stock) is not None)
                if controlled and recovery_ns is None:
                    recovery_slots += 1
                if controlled and observational_recovery_ns is None:
                    observational_recovery_slots += 1
                available = {v.contract.option_symbol for v in sample.event_time}
                observed_available = {v.contract.option_symbol for v in sample.observational}
                views = len(sample.event_time)
                observed_views = len(sample.observational)
                if sample.clock_ok:
                    # Candidate recovery evidence uses observational pairs after reconnect.
                    for view in sample.observational:
                        if not controlled:
                            before += 1
                        elif view.stream_generation > prior:
                            after += 1
                for c in engine.poller.contracts.values():
                    if c.option_symbol in available:
                        continue
                    opt = engine.state.latest(
                        c.instrument_id,
                        now,
                        policy.max_observation_age_ns,
                        now_mono_ns=sample.mono_ns,
                    )
                    if not sample.clock_ok:
                        misses["clock_fault"] += 1
                    elif not engine.stream.connected:
                        misses["disconnected"] += 1
                    elif engine.transport_status != Status.READY:
                        misses["transport_not_ready"] += 1
                    elif not equity(engine, stock):
                        misses["no_stock"] += 1
                    elif not opt:
                        misses["no_current_option"] += 1
                    elif c.option_symbol not in observed_available:
                        if book and (
                            observation_skew_ns(
                                book.requested_ns,
                                book.received_ns,
                                opt.requested_ns,
                                opt.received_ns,
                            )
                            > policy.max_observation_skew_ns
                        ):
                            misses["observation_skew"] += 1
                        else:
                            misses["other_gate"] += 1
                    elif book and (
                        quote_change_skew_ns(opt.quote.timestamp_ns, book.quote.timestamp_ns)
                        > policy.max_quote_change_skew_ns
                        or now - opt.quote.timestamp_ns > policy.max_quote_change_age_ns
                        or now - book.quote.timestamp_ns > policy.max_quote_change_age_ns
                    ):
                        misses["not_event_time_baseline"] += 1
                    else:
                        misses["other_gate"] += 1
                sampled.append(views)
                observed_sampled.append(observed_views)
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
    starts = [
        a.started_ns
        for a in b.history
        if a.endpoint == Endpoint.OPTIONS and a.started_ns >= started
    ]
    calls = [a for a in b.history if a.endpoint == Endpoint.OPTIONS and a.started_ns >= pilot_start]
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
    returned = sum(r.returned for r in reports)

    # Common downtime window (strict recovery) keeps observational vs event-time comparable.
    # Independent observational window is reported separately with its own denominator.
    steady = coverage(
        sampled[5:65] + sampled[65 + recovery_slots :],
        slots[5:65] + slots[65 + recovery_slots :],
        tails[5:65] + tails[65 + recovery_slots :],
    )
    observational_steady_common = coverage(
        observed_sampled[5:65] + observed_sampled[65 + recovery_slots :],
        slots[5:65] + slots[65 + recovery_slots :],
        tails[5:65] + tails[65 + recovery_slots :],
    )
    observational_steady = coverage(
        observed_sampled[5:65] + observed_sampled[65 + observational_recovery_slots :],
        slots[5:65] + slots[65 + observational_recovery_slots :],
        tails[5:65] + tails[65 + observational_recovery_slots :],
    )
    if recovery_slots:
        segments = [
            coverage(sampled[sl], slots[sl], tails[sl])
            for sl in (slice(5, 65), slice(65 + recovery_slots, None))
        ]
        obs_common_segments = [
            coverage(observed_sampled[sl], slots[sl], tails[sl])
            for sl in (slice(5, 65), slice(65 + recovery_slots, None))
        ]
        for key in ("longest_available_samples", "longest_empty_samples"):
            steady[key] = max(part[key] for part in segments)
            observational_steady_common[key] = max(part[key] for part in obs_common_segments)
    if observational_recovery_slots:
        obs_segments = [
            coverage(observed_sampled[sl], slots[sl], tails[sl])
            for sl in (slice(5, 65), slice(65 + observational_recovery_slots, None))
        ]
        for key in ("longest_available_samples", "longest_empty_samples"):
            observational_steady[key] = max(part[key] for part in obs_segments)
    outcome_counts = dict(Counter(k for r in reports for k in r.outcomes))
    result.update(
        post_warmup_excluding_recovery=steady,
        observational_post_warmup_excluding_recovery=observational_steady,
        observational_post_warmup_common_recovery_window=observational_steady_common,
        recovery_slots_excluded=recovery_slots,
        observational_recovery_slots_excluded=observational_recovery_slots,
        recovery_window_notes=dict(
            common_excludes_until="reconnect_to_first_pair_ns",
            observational_independent_excludes_until="reconnect_to_first_observed_pair_ns",
            post_warmup_excluding_recovery_denominator="samples after warmup excluding common/strict recovery slots",
            observational_post_warmup_excluding_recovery_denominator=(
                "samples after warmup excluding observational recovery slots"
            ),
            observational_post_warmup_common_recovery_window_denominator=(
                "observational coverage on the common/strict recovery exclusion window"
            ),
        ),
        during_recovery=coverage(
            sampled[65 : 65 + recovery_slots],
            slots[65 : 65 + recovery_slots],
            tails[65 : 65 + recovery_slots],
        ),
        observational_during_recovery=coverage(
            observed_sampled[65 : 65 + observational_recovery_slots],
            slots[65 : 65 + observational_recovery_slots],
            tails[65 : 65 + observational_recovery_slots],
        ),
        observational_during_common_recovery=coverage(
            observed_sampled[65 : 65 + recovery_slots],
            slots[65 : 65 + recovery_slots],
            tails[65 : 65 + recovery_slots],
        ),
        connected_samples=connected,
        fresh_equity_samples=fresh,
        sampled_misses=dict(misses),
        pilot_elapsed_ns=b.clock.monotonic_ns() - pilot_start,
        returned=returned,
        returned_fraction=fraction(returned, requested),
        obsolete_rows=sum(r.returned for r in reports if r.failure == "obsolete"),
        outcomes=outcome_counts,
        source_change_accepted=outcome_counts.get("accepted", 0),
        unchanged_reobservations=outcome_counts.get("reobserved", 0),
        duplicate_receipts=outcome_counts.get("duplicate", 0),
        absolute_skew_ns=distribution([n for r in reports for n in r.skews_ns]),
        observation_skew_ns=distribution(
            [n for r in reports for n in r.observation_skews_ns]
        ),
        quote_change_skew_ns=distribution(
            [n for r in reports for n in r.quote_change_skews_ns]
        ),
        all_option_calls=len(starts),
        first_65=coverage(sampled[:65], slots[:65], tails[:65]),
        last_65=coverage(sampled[65:], slots[65:], tails[65:]),
        overall=coverage(sampled, slots, tails),
        observational_first_65=coverage(observed_sampled[:65], slots[:65], tails[:65]),
        observational_last_65=coverage(observed_sampled[65:], slots[65:], tails[65:]),
        observational_overall=coverage(observed_sampled, slots, tails),
        reconnect_to_first_pair_ns=recovery_ns,
        reconnect_to_first_observed_pair_ns=observational_recovery_ns,
        received_fraction=fraction(sum(len(r.received) for r in reports), requested),
        stale_fraction=fraction(
            sum(r.outcomes.count("stale") for r in reports), sum(len(r.received) for r in reports)
        ),
        usable_fraction=fraction(sum(len(r.usable) for r in reports), requested),
        event_time_baseline_fraction=fraction(
            sum(len(r.event_time_baseline) for r in reports), requested
        ),
        status="exercise_observed" if complete else "incomplete",
        elapsed_ns=elapsed,
        sample_count=len(sampled),
        rth_session_seen=rth_session_seen,
        qualified=max_qualified,
        admitted=max_admitted,
        samples_with_pairs=sum(n > 0 for n in sampled),
        samples_with_observed_pairs=sum(n > 0 for n in observed_sampled),
        sampled_pairs=distribution(sampled),
        observational_sampled_pairs=distribution(observed_sampled),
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
        event_time_baseline=sum(len(r.event_time_baseline) for r in reports),
        option_age_at_receipt_ns=distribution([v for r in reports for v in r.ages_ns]),
        observation_age_ns=distribution(
            [v for r in reports for v in r.observation_ages_ns]
        ),
        quote_change_age_ns=distribution(
            [v for r in reports for v in r.quote_change_ages_ns]
        ),
        stock_age_at_pair_ns=distribution([v for r in reports for v in r.stock_ages_ns]),
        provider_valid_as_of="unavailable",
        event_time_baseline_is_heuristic=True,
        event_time_baseline_is_decision_gate=False,
        candidate_policy="observational_freshness_skew",
        provider_confirmed_as_of=False,
        max_clock_uncertainty_ns=policy.max_clock_uncertainty_ns,
        clock_discontinuity_breaks=engine.poller.continuity.breaks,
        strict_diagnostic_gates=strict_diagnostic_gates(
            dict(
                post_warmup_excluding_recovery=steady,
                sample_count=len(sampled),
                recovered=completed,
                gap_blocked=gap_blocked,
                reconnect_to_first_pair_ns=recovery_ns,
                forced_reconnect=controlled,
                generations=engine.stream.generation,
                gaps=len(engine.stream.gaps),
                overflows=getattr(engine.stream.transport, "overflows", 0),
                paced=paced,
                remaining_slots_at_peak=cap - peak,
                failures=dict(Counter(x.failure.value for x in calls if x.failure)),
            )
        ),
    )
    return result
