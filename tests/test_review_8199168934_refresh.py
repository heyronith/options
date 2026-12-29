"""Post-compute book capture independent of forecast freeze. Review 8199168934.

Labeled synthetic/gated fixtures only. These are not genuine Webull observations.
"""

from __future__ import annotations

from types import SimpleNamespace

from optionsbeta.execution.postcompute_capture import capture_once, frame_with_fresh_observations
from optionsbeta.execution.real_pipeline import BookUpdate
from optionsbeta.execution.real_source import gated_real_frame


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

    def capture_postcompute_books(self, *, now_ns: int, now_mono_ns: int, ready: tuple[str, ...], min_option_points: int = 32):
        del now_mono_ns, min_option_points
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
