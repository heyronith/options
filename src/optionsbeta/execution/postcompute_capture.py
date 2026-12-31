"""Atomic post-compute book capture independent of forecast freeze.

The original admitted frame keeps its cutoff, request identity, and timestamps.
Fresh option/underlying books, observed IV, membership, and continuity are taken
from one owner-loop sample view. Forecast reconstruction is not required for
executable post-compute evidence.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, replace

from optionsbeta.core.decision_timing import (
    APPROVED_COMPUTE_BUDGET_MS,
    CLOCK_UNCERTAINTY_MS,
    OBSERVATION_FRESHNESS_MS,
    SKEW_MS,
    NS_PER_MS,
    book_observation_ns,
    paired_budget_exceeded,
)
from optionsbeta.execution.fixture_pipeline import observational_age_ok, observational_skew_ok
from optionsbeta.execution.postcompute import FreshObservation
from optionsbeta.execution.real_pipeline import RealFrame

POSTCOMPUTE_REFRESH_VERSION = "postcompute_refresh_v2_20261231"
# Keep remaining original 5 s budget for score, publication, and final clocks.
POSTCOMPUTE_SCORE_RESERVE_MS = 400
POSTCOMPUTE_POLL_S = 0.5


@dataclass(frozen=True, slots=True)
class PostcomputeCapture:
    """One post-compute recapture. ``frame`` is present only when every admitted member is usable."""

    frame: RealFrame | None
    reasons: tuple[str, ...]
    observations: dict[str, FreshObservation]
    capture_epoch: tuple[object, ...] | None
    refreshed: bool
    attempts: int
    wait_ms: float
    admission_option_age_ms: tuple[float | None, ...]
    admission_underlying_age_ms: tuple[float | None, ...]
    refreshed_option_age_ms: tuple[float | None, ...]
    refreshed_underlying_age_ms: tuple[float | None, ...]

    @property
    def ok(self) -> bool:
        return self.frame is not None and not self.reasons and self.refreshed


def _age_ms(book: object | None, now_ns: int) -> float | None:
    if book is None:
        return None
    try:
        return round((now_ns - book_observation_ns(book)) / 1_000_000, 3)
    except Exception:
        return None


def _admitted_members(frame: RealFrame) -> tuple[RealFrame, ...]:
    return (frame, *frame.cycle_candidates)


def frame_with_fresh_observations(
    admitted: RealFrame,
    observations: dict[str, FreshObservation],
) -> RealFrame:
    """Replace books/IV only. Preserve the original request, contract, and cutoff."""
    rebuilt: list[RealFrame] = []
    for item in _admitted_members(admitted):
        fresh = observations[item.contract.instrument_id]
        rebuilt.append(
            replace(
                item,
                option_book=fresh.option_book,
                underlying_book=fresh.underlying_book,
                observed_iv=fresh.observed_iv,
                cycle_candidates=(),
            )
        )
    primary = rebuilt[0]
    return replace(primary, cycle_candidates=tuple(rebuilt[1:]))


def classify_book_reasons(
    *,
    option_book: object | None,
    underlying_book: object | None,
    observed_iv: object | None,
    now_ns: int,
    missing_book: bool,
) -> list[str]:
    reasons: list[str] = []
    if missing_book or option_book is None or underlying_book is None:
        reasons.append("unavailable post-compute book")
        return reasons
    if getattr(option_book, "bid_size", 0) <= 0 or getattr(option_book, "ask_size", 0) <= 0:
        reasons.append("missing post-compute size")
    if getattr(underlying_book, "bid_size", 0) <= 0 or getattr(underlying_book, "ask_size", 0) <= 0:
        reasons.append("missing post-compute size")
    if observed_iv is None:
        reasons.append("missing post-compute implied volatility")
    if not observational_age_ok(option_book, now_ns=now_ns) or not observational_age_ok(
        underlying_book, now_ns=now_ns
    ):
        reasons.append("stale post-compute books")
    if not observational_skew_ok(option_book, underlying_book):
        reasons.append("post-compute observational skew exceeds 1 s")
    for book in (option_book, underlying_book):
        stamp = book_observation_ns(book)
        if stamp > now_ns + CLOCK_UNCERTAINTY_MS * NS_PER_MS:
            reasons.append("post-compute source stamp leads local clock beyond uncertainty")
    return reasons


def capture_once(
    source: object,
    admitted: RealFrame,
    *,
    ready: tuple[str, ...],
    min_option_points: int,
    admitted_epoch: tuple[object, ...] | None,
    now_ns: int,
    now_mono_ns: int,
    timeout_s: float | None = None,
    pump: Callable[[], None] | None = None,
    stop_requested: Callable[[], bool] | None = None,
) -> PostcomputeCapture:
    """One atomic book/IV/screen/epoch capture. Does not rebuild forecast frames."""
    admission_option = tuple(_age_ms(item.option_book, now_ns) for item in _admitted_members(admitted))
    admission_underlying = tuple(_age_ms(item.underlying_book, now_ns) for item in _admitted_members(admitted))
    empty_ages = tuple(None for _ in _admitted_members(admitted))
    reasons: list[str] = []
    observations: dict[str, FreshObservation] = {}
    epoch = None
    require = getattr(source, "require_authorized_session", None)
    if callable(require):
        try:
            require()
        except Exception:
            return PostcomputeCapture(
                frame=None,
                reasons=("post-compute authentication or session authorization failed",),
                observations={},
                capture_epoch=None,
                refreshed=False,
                attempts=1,
                wait_ms=0.0,
                admission_option_age_ms=admission_option,
                admission_underlying_age_ms=admission_underlying,
                refreshed_option_age_ms=empty_ages,
                refreshed_underlying_age_ms=empty_ages,
            )
    capture = getattr(source, "capture_postcompute_books", None)
    if not callable(capture):
        return PostcomputeCapture(
            frame=None,
            reasons=("post-compute book capture is unavailable",),
            observations={},
            capture_epoch=None,
            refreshed=False,
            attempts=1,
            wait_ms=0.0,
            admission_option_age_ms=admission_option,
            admission_underlying_age_ms=admission_underlying,
            refreshed_option_age_ms=empty_ages,
            refreshed_underlying_age_ms=empty_ages,
        )
    try:
        import inspect

        kwargs = {
            "now_ns": now_ns,
            "now_mono_ns": now_mono_ns,
            "ready": ready,
            "min_option_points": min_option_points,
        }
        try:
            parameters = inspect.signature(capture).parameters
            accepts_kwargs = any(item.kind == inspect.Parameter.VAR_KEYWORD for item in parameters.values())
            accepts_timeout = "timeout_s" in parameters or accepts_kwargs
            accepts_pump = "pump" in parameters or accepts_kwargs
            accepts_stop = "stop_requested" in parameters or accepts_kwargs
        except (TypeError, ValueError):
            accepts_timeout = False
            accepts_pump = False
            accepts_stop = False
        if accepts_timeout:
            kwargs["timeout_s"] = timeout_s
        if accepts_pump and pump is not None:
            kwargs["pump"] = pump
        if accepts_stop and stop_requested is not None:
            kwargs["stop_requested"] = stop_requested
        payload = capture(**kwargs)
    except Exception as exc:
        category = getattr(exc, "category", None)
        text = str(exc).lower()
        name = type(exc).__name__
        if "stopped" in text or (stop_requested is not None and stop_requested()):
            reason = "post-compute refresh stopped"
        elif category == "timeout" or "Timeout" in name or "timed out" in text:
            reason = "post-compute source capture timed out"
        elif category == "clock" or "clock" in text:
            reason = "post-compute clock fault"
        else:
            reason = "post-compute source fault"
        return PostcomputeCapture(
            frame=None,
            reasons=(reason,),
            observations={},
            capture_epoch=None,
            refreshed=False,
            attempts=1,
            wait_ms=0.0,
            admission_option_age_ms=admission_option,
            admission_underlying_age_ms=admission_underlying,
            refreshed_option_age_ms=empty_ages,
            refreshed_underlying_age_ms=empty_ages,
        )
    epoch = payload.get("capture_epoch")
    if admitted_epoch is not None and epoch != admitted_epoch:
        reasons.append("post-compute membership or continuity epoch changed")
    current_ready = tuple(payload.get("ready_ids") or ())
    if current_ready != tuple(ready):
        reasons.append("post-compute entry eligibility or ready set changed")
    books = payload.get("books") or {}
    for contract_id in ready:
        item = next((row for row in _admitted_members(admitted) if row.contract.instrument_id == contract_id), None)
        book = books.get(contract_id)
        if item is None:
            reasons.append("post-compute capture is missing an admitted contract")
            continue
        if book is None:
            reasons.extend(
                classify_book_reasons(
                    option_book=None,
                    underlying_book=None,
                    observed_iv=None,
                    now_ns=now_ns,
                    missing_book=True,
                )
            )
            continue
        option = book.option_book
        underlying = book.underlying_book
        iv = book.observed_iv
        book_reasons = classify_book_reasons(
            option_book=option,
            underlying_book=underlying,
            observed_iv=iv,
            now_ns=now_ns,
            missing_book=False,
        )
        reasons.extend(book_reasons)
        observations[contract_id] = FreshObservation(
            contract=book.contract,
            option_book=option,
            underlying_book=underlying,
            observed_iv=iv,
            observed_iv_known=iv is not None,
        )
        if book.contract.instrument_id != item.contract.instrument_id:
            reasons.append("post-compute contract identity or terms changed")
    refreshed_option = tuple(
        _age_ms(None if books.get(item.contract.instrument_id) is None else books[item.contract.instrument_id].option_book, now_ns)
        for item in _admitted_members(admitted)
    )
    refreshed_underlying = tuple(
        _age_ms(
            None if books.get(item.contract.instrument_id) is None else books[item.contract.instrument_id].underlying_book,
            now_ns,
        )
        for item in _admitted_members(admitted)
    )
    unique_reasons = tuple(dict.fromkeys(reasons))
    complete = (
        not unique_reasons
        and set(observations) == set(ready)
        and set(ready) == {item.contract.instrument_id for item in _admitted_members(admitted)}
    )
    frame = frame_with_fresh_observations(admitted, observations) if complete else None
    return PostcomputeCapture(
        frame=frame,
        reasons=unique_reasons,
        observations=observations if complete else {},
        capture_epoch=None if epoch is None else tuple(epoch),
        refreshed=complete,
        attempts=1,
        wait_ms=0.0,
        admission_option_age_ms=admission_option,
        admission_underlying_age_ms=admission_underlying,
        refreshed_option_age_ms=refreshed_option,
        refreshed_underlying_age_ms=refreshed_underlying,
    )


def wait_for_fresh_capture(
    source: object,
    admitted: RealFrame,
    *,
    ready: tuple[str, ...],
    min_option_points: int,
    admitted_epoch: tuple[object, ...] | None,
    admission_mono_ns: int,
    admission_utc_ns: int,
    clock_utc_ns: Callable[[], int],
    clock_mono_ns: Callable[[], int],
    sleep: Callable[[float], None] = time.sleep,
    poll_s: float = POSTCOMPUTE_POLL_S,
    budget_ms: int = APPROVED_COMPUTE_BUDGET_MS,
    reserve_ms: int = POSTCOMPUTE_SCORE_RESERVE_MS,
    pump: Callable[[], None] | None = None,
    stop_requested: Callable[[], bool] | None = None,
) -> PostcomputeCapture:
    """Wait only within the remaining original compute budget for a fresh coherent poll."""
    started = time.perf_counter()
    attempts = 0
    last: PostcomputeCapture | None = None
    admission_option = tuple(_age_ms(item.option_book, clock_utc_ns()) for item in _admitted_members(admitted))
    admission_underlying = tuple(_age_ms(item.underlying_book, clock_utc_ns()) for item in _admitted_members(admitted))
    empty_ages = tuple(None for _ in _admitted_members(admitted))

    def _remaining_ms() -> float:
        mono_elapsed = (clock_mono_ns() - admission_mono_ns) / 1_000_000
        utc_elapsed = (clock_utc_ns() - admission_utc_ns) / 1_000_000
        return budget_ms - max(mono_elapsed, utc_elapsed)

    def _budget_reason() -> str | None:
        return paired_budget_exceeded(
            admission_mono_ns=admission_mono_ns,
            admission_utc_ns=admission_utc_ns,
            now_mono_ns=clock_mono_ns(),
            now_utc_ns=clock_utc_ns(),
            budget_ms=budget_ms,
        )

    def _finish(capture: PostcomputeCapture | None, extra: tuple[str, ...] = ()) -> PostcomputeCapture:
        base = capture or PostcomputeCapture(
            frame=None,
            reasons=(),
            observations={},
            capture_epoch=None,
            refreshed=False,
            attempts=attempts,
            wait_ms=0.0,
            admission_option_age_ms=admission_option,
            admission_underlying_age_ms=admission_underlying,
            refreshed_option_age_ms=empty_ages,
            refreshed_underlying_age_ms=empty_ages,
        )
        reasons = tuple(dict.fromkeys((*base.reasons, *extra)))
        return replace(
            base,
            frame=None,
            observations={},
            refreshed=False,
            reasons=reasons,
            attempts=attempts,
            wait_ms=round((time.perf_counter() - started) * 1000, 3),
        )

    def _sleep_bounded(seconds: float) -> None:
        if pump is None:
            sleep(max(0.0, seconds))
            return
        deadline = time.monotonic() + max(0.0, seconds)
        while True:
            pump()
            if stop_requested is not None and stop_requested():
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            sleep(min(0.01, remaining))

    while True:
        if pump is not None:
            pump()
        if stop_requested is not None and stop_requested():
            return _finish(last, ("post-compute refresh stopped",))
        budget_reason = _budget_reason()
        remaining_ms = _remaining_ms()
        if budget_reason is not None:
            return _finish(last, (budget_reason,))
        if remaining_ms <= reserve_ms:
            return _finish(last, ("post-compute refresh exhausted the remaining decision budget",))
        capture_timeout_s = max(0.001, (remaining_ms - reserve_ms) / 1000)
        last = capture_once(
            source,
            admitted,
            ready=ready,
            min_option_points=min_option_points,
            admitted_epoch=admitted_epoch,
            now_ns=clock_utc_ns(),
            now_mono_ns=clock_mono_ns(),
            timeout_s=capture_timeout_s,
            pump=pump,
            stop_requested=stop_requested,
        )
        attempts += 1
        budget_reason = _budget_reason()
        remaining_ms = _remaining_ms()
        if last.ok:
            if budget_reason is not None:
                return _finish(last, (budget_reason,))
            if remaining_ms <= reserve_ms:
                return _finish(last, ("post-compute refresh exhausted the remaining decision budget",))
            return replace(
                last,
                attempts=attempts,
                wait_ms=round((time.perf_counter() - started) * 1000, 3),
            )
        recoverable_wait = last.reasons and all(
            reason
            in {
                "unavailable post-compute book",
                "stale post-compute books",
                "post-compute observational skew exceeds 1 s",
                "missing post-compute implied volatility",
                "missing post-compute size",
            }
            for reason in last.reasons
        )
        if (
            budget_reason is not None
            or not recoverable_wait
            or remaining_ms <= reserve_ms
            or remaining_ms <= poll_s * 1000
        ):
            extra: list[str] = []
            if budget_reason is not None:
                extra.append(budget_reason)
            elif remaining_ms <= reserve_ms or remaining_ms <= poll_s * 1000:
                extra.append("post-compute refresh exhausted the remaining decision budget")
            return _finish(last, tuple(extra))
        _sleep_bounded(min(poll_s, max(0.0, (remaining_ms - reserve_ms) / 1000)))
