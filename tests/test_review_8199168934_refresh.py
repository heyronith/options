"""Post-compute book capture independent of forecast freeze. Review 8199168934.

Labeled synthetic/gated fixtures only. These are not genuine Webull observations.
"""

from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace

from optionsbeta.execution.fixture_pipeline import recompute_books
from optionsbeta.execution.postcompute_capture import (
    capture_once,
    frame_with_fresh_observations,
    wait_for_fresh_capture,
)
from optionsbeta.execution.real_pipeline import BookUpdate, RealFrame
from optionsbeta.execution.real_source import gated_book, gated_real_frame


class _BookSource:
    def __init__(self, frame, *, books=True, ready=None, epoch=("epoch",), iv=True) -> None:
        self.frame = frame
        self.books_present = books
        self.ready = ready if ready is not None else (frame.contract.instrument_id,)
        self.epoch = epoch
        self.iv = iv
        self.samples = 0

    def require_authorized_session(self) -> None:
        return None

    def sample(self, *, now_ns: int, now_mono_ns: int):
        self.samples += 1
        return None

    def capture_postcompute_books(self, *, now_ns: int, now_mono_ns: int, ready: tuple[str, ...], min_option_points: int = 32, timeout_s: float | None = None):
        del now_mono_ns, min_option_points, timeout_s
        books = {}
        if self.books_present:
            for contract_id in ready:
                books[contract_id] = BookUpdate(
                    contract=self.frame.contract,
                    option_book=self.frame.option_book,
                    underlying_book=self.frame.underlying_book,
                    source_kind=self.frame.source_kind,
                    observed_iv=self.frame.observed_iv if self.iv else None,
                    observed_iv_known=self.iv,
                )
        return {"books": books, "ready_ids": self.ready, "capture_epoch": self.epoch}


def test_capture_succeeds_when_forecast_sample_is_unavailable() -> None:
    frame = gated_real_frame()
    source = _BookSource(frame)
    capture = capture_once(
        source,
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        now_ns=frame.request.cutoff_ns,
        now_mono_ns=frame.request.mono_ns,
    )
    assert source.samples == 0
    assert capture.ok
    assert capture.frame is not None
    assert capture.frame.request is frame.request
    assert capture.frame.request.cutoff_ns == frame.request.cutoff_ns
    assert capture.frame.option_book is frame.option_book


def test_missing_book_eligibility_epoch_and_iv_are_distinguished() -> None:
    frame = gated_real_frame()
    missing = capture_once(
        _BookSource(frame, books=False),
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        now_ns=frame.request.cutoff_ns,
        now_mono_ns=0,
    )
    assert "unavailable post-compute book" in missing.reasons
    eligibility = capture_once(
        _BookSource(frame, ready=()),
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        now_ns=frame.request.cutoff_ns,
        now_mono_ns=0,
    )
    assert "post-compute entry eligibility or ready set changed" in eligibility.reasons
    epoch = capture_once(
        _BookSource(frame, epoch=("other",)),
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        now_ns=frame.request.cutoff_ns,
        now_mono_ns=0,
    )
    assert "post-compute membership or continuity epoch changed" in epoch.reasons
    iv = capture_once(
        _BookSource(frame, iv=False),
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        now_ns=frame.request.cutoff_ns,
        now_mono_ns=0,
    )
    assert "missing post-compute implied volatility" in iv.reasons
    rebuilt = frame_with_fresh_observations(
        frame,
        {
            frame.contract.instrument_id: SimpleNamespace(
                option_book=frame.option_book,
                underlying_book=frame.underlying_book,
                observed_iv=frame.observed_iv,
            )
        },
    )
    assert rebuilt.request.cutoff_ns == frame.request.cutoff_ns


def test_stale_books_are_not_reported_as_refreshed_success() -> None:
    frame = gated_real_frame()
    stale_now = frame.request.cutoff_ns + 3_000_000_000
    capture = capture_once(
        _BookSource(frame),
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        now_ns=stale_now,
        now_mono_ns=0,
    )
    assert capture.ok is False
    assert "stale post-compute books" in capture.reasons
    assert capture.refreshed_option_age_ms[0] is not None


def _member(frame: RealFrame, contract_id: str) -> RealFrame:
    contract = frame.contract.model_copy(update={"instrument_id": contract_id, "option_symbol": contract_id})
    option = gated_book(
        instrument_id=contract_id,
        available_ns=frame.request.cutoff_ns,
        bid=str(frame.option_book.bid),
        ask=str(frame.option_book.ask),
    )
    underlying = gated_book(
        instrument_id="AAPL",
        available_ns=frame.request.cutoff_ns,
        bid=str(frame.underlying_book.bid),
        ask=str(frame.underlying_book.ask),
    )
    option, underlying = recompute_books(option, underlying, now_ns=frame.request.cutoff_ns)
    return replace(frame, contract=contract, option_book=option, underlying_book=underlying)


def _ready_frame(count: int) -> RealFrame:
    base = gated_real_frame()
    members = [_member(base, f"AAPL261218C0010000{index}") for index in range(count)]
    return replace(members[0], cycle_candidates=tuple(members[1:]))


class _TimedSource:
    def __init__(self, frame: RealFrame, clock: "_Clock", *, stale_until: int = 0, fault: Exception | None = None) -> None:
        self.frame = frame
        self.clock = clock
        self.stale_until = stale_until
        self.fault = fault
        self.captures = 0
        self.ready = tuple(item.contract.instrument_id for item in (frame, *frame.cycle_candidates))
        self.epoch = ("epoch",)

    def require_authorized_session(self) -> None:
        return None

    def capture_postcompute_books(self, *, now_ns: int, now_mono_ns: int, ready: tuple[str, ...], min_option_points: int = 32, timeout_s: float | None = None):
        del now_mono_ns, min_option_points, timeout_s
        if self.fault is not None:
            raise self.fault
        self.captures += 1
        stamp = self.frame.request.cutoff_ns if self.captures <= self.stale_until else now_ns
        books = {}
        members = {item.contract.instrument_id: item for item in (self.frame, *self.frame.cycle_candidates)}
        for contract_id in ready:
            item = members[contract_id]
            option = gated_book(
                instrument_id=contract_id,
                available_ns=stamp,
                bid=str(item.option_book.bid),
                ask=str(item.option_book.ask),
            )
            underlying = gated_book(
                instrument_id="AAPL",
                available_ns=stamp,
                bid=str(item.underlying_book.bid),
                ask=str(item.underlying_book.ask),
            )
            option, underlying = recompute_books(option, underlying, now_ns=now_ns)
            books[contract_id] = BookUpdate(
                contract=item.contract,
                option_book=option,
                underlying_book=underlying,
                source_kind=item.source_kind,
                observed_iv=item.observed_iv,
                observed_iv_known=item.observed_iv is not None,
            )
        return {"books": books, "ready_ids": self.ready, "capture_epoch": self.epoch}


class _Clock:
    def __init__(self, utc_ns: int, mono_ns: int = 0) -> None:
        self.utc_ns = utc_ns
        self.mono_ns = mono_ns

    def utc(self) -> int:
        return self.utc_ns

    def mono(self) -> int:
        return self.mono_ns

    def sleep(self, seconds: float) -> None:
        delta = int(seconds * 1_000_000_000)
        self.utc_ns += delta
        self.mono_ns += delta


def test_all_ready_counts_one_through_five_capture() -> None:
    for count in range(1, 6):
        frame = _ready_frame(count)
        ready = tuple(item.contract.instrument_id for item in (frame, *frame.cycle_candidates))
        source = _TimedSource(frame, _Clock(frame.request.cutoff_ns))
        capture = capture_once(
            source,
            frame,
            ready=ready,
            min_option_points=32,
            admitted_epoch=("epoch",),
            now_ns=frame.request.cutoff_ns,
            now_mono_ns=0,
        )
        assert capture.ok, (count, capture.reasons)
        assert capture.frame is not None
        assert capture.frame.request.cutoff_ns == frame.request.cutoff_ns
        assert {item.contract.instrument_id for item in (capture.frame, *capture.frame.cycle_candidates)} == set(ready)


def test_single_missing_member_fails_closed() -> None:
    frame = _ready_frame(2)
    ready = tuple(item.contract.instrument_id for item in (frame, *frame.cycle_candidates))
    source = _TimedSource(frame, _Clock(frame.request.cutoff_ns))
    original = source.capture_postcompute_books

    def _missing(**kwargs):
        payload = original(**kwargs)
        payload["books"].pop(ready[1], None)
        return payload

    source.capture_postcompute_books = _missing  # type: ignore[method-assign]
    capture = capture_once(
        source,
        frame,
        ready=ready,
        min_option_points=32,
        admitted_epoch=("epoch",),
        now_ns=frame.request.cutoff_ns,
        now_mono_ns=0,
    )
    assert capture.ok is False
    assert "unavailable post-compute book" in capture.reasons


def test_late_capture_waits_for_fresh_poll_inside_original_budget() -> None:
    frame = gated_real_frame()
    clock = _Clock(frame.request.cutoff_ns + 2_200_000_000, mono_ns=2_200_000_000)
    source = _TimedSource(frame, clock, stale_until=1)
    capture = wait_for_fresh_capture(
        source,
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        admission_mono_ns=0,
        admission_utc_ns=frame.request.cutoff_ns,
        clock_utc_ns=clock.utc,
        clock_mono_ns=clock.mono,
        sleep=clock.sleep,
        poll_s=0.5,
    )
    assert capture.ok
    assert capture.attempts >= 2
    assert capture.frame is not None
    assert capture.frame.request is frame.request
    assert capture.refreshed_option_age_ms[0] is not None
    assert capture.refreshed_option_age_ms[0] <= 2000
    assert capture.admission_option_age_ms[0] is not None
    assert capture.admission_option_age_ms[0] > 2000


def test_budget_expiry_and_source_or_clock_faults_do_not_wait() -> None:
    frame = gated_real_frame()
    expired = _Clock(frame.request.cutoff_ns + 4_700_000_000, mono_ns=4_700_000_000)
    stale = wait_for_fresh_capture(
        _TimedSource(frame, expired, stale_until=99),
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        admission_mono_ns=0,
        admission_utc_ns=frame.request.cutoff_ns,
        clock_utc_ns=expired.utc,
        clock_mono_ns=expired.mono,
        sleep=expired.sleep,
        poll_s=0.5,
    )
    assert stale.ok is False
    assert "post-compute refresh exhausted the remaining decision budget" in stale.reasons
    source_fault = wait_for_fresh_capture(
        _TimedSource(frame, _Clock(frame.request.cutoff_ns), fault=RuntimeError("source down")),
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        admission_mono_ns=0,
        admission_utc_ns=frame.request.cutoff_ns,
        clock_utc_ns=lambda: frame.request.cutoff_ns,
        clock_mono_ns=lambda: 0,
        sleep=lambda _: None,
        poll_s=0.5,
    )
    assert source_fault.reasons == ("post-compute source fault",)
    clock_fault = wait_for_fresh_capture(
        _TimedSource(frame, _Clock(frame.request.cutoff_ns), fault=RuntimeError("clock moved backwards")),
        frame,
        ready=(frame.contract.instrument_id,),
        min_option_points=32,
        admitted_epoch=("epoch",),
        admission_mono_ns=0,
        admission_utc_ns=frame.request.cutoff_ns,
        clock_utc_ns=lambda: frame.request.cutoff_ns,
        clock_mono_ns=lambda: 0,
        sleep=lambda _: None,
        poll_s=0.5,
    )
    assert clock_fault.reasons == ("post-compute clock fault",)
