"""Targeted checks for the routing-disabled capacity diagnostic.

Sources and pipeline results here are controlled test doubles. They are not
market observations and do not measure performance.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from types import SimpleNamespace

from optionsbeta.operator import diagnostic


class Warmup:
    def __init__(self, state: str) -> None:
        self.state = SimpleNamespace(value=state)
        self.underlying_known = True

    def dump(self) -> dict[str, object]:
        return {
            "state": self.state.value,
            "option_points": {"contract-a": 32},
            "reasons": [],
        }


class Book:
    def __init__(self, instrument_id: str, stamp: int) -> None:
        self.instrument_id = instrument_id
        self.request_ns = stamp
        self.receipt_ns = stamp


@dataclass
class Frame:
    contract: object
    request: object
    option_book: object
    underlying_book: object
    cycle_candidates: tuple = field(default_factory=tuple)


def frame_for(ids: tuple[str, ...], *, mono_ns: int):
    frames = []
    for contract_id in ids:
        point = SimpleNamespace(contract_id=contract_id, instrument_id=contract_id)
        frames.append(
            Frame(
                contract=SimpleNamespace(instrument_id=contract_id),
                request=SimpleNamespace(
                    contract_id=contract_id,
                    mono_ns=mono_ns,
                    iv_series=(point,),
                    premium_series=(point,),
                ),
                option_book=Book(contract_id, time.time_ns()),
                underlying_book=Book("AAPL", time.time_ns()),
            )
        )
    primary = frames[0]
    primary.cycle_candidates = tuple(frames[1:])
    return primary


class Source:
    def __init__(self, ready: tuple[str, ...], *, warmup_state: str = "READY") -> None:
        self.ready = ready
        self.shortlist = ready
        self.warmup_state = warmup_state
        self.last_view = None
        self._runtime_error = None
        self.samples = 0

    def require_authorized_session(self) -> None:
        return None

    def sample(self, *, now_ns: int, now_mono_ns: int):
        self.samples += 1
        if not self.ready:
            return None
        return frame_for(self.ready, mono_ns=time.monotonic_ns())

    def warmup_status(self, *, now_ns: int, min_option_points: int = 32):
        return Warmup(self.warmup_state)

    def membership_health(self, *, now_ns: int, min_option_points: int = 32, view=None):
        return SimpleNamespace(ready_ids=self.ready)


def result(success: bool):
    return SimpleNamespace(
        success=success,
        pipeline_ok=success,
        completed_contracts=1 if success else 0,
        decision_kind="NO_TRADE" if success else "ABSTAIN",
        abstention_class="legitimate_no_trade" if success else "missing_evidence",
        reasons=() if success else ("forecast batch is stale",),
        digests={"arrival_digest": "a", "ready_set_digest": "r", "config_digest": "c"},
        measurements={
            "end_mono_ns": time.monotonic_ns(),
            "stages_ns": {"forecast": [0, 1_000_000], "pricing": [1_000_000, 2_000_000]},
            "underlying_reuses": 0,
        },
    )


def run(source, monkeypatch, *, rounds: int, deadline_ns: int, pipeline):
    monkeypatch.setattr(diagnostic, "run_full_load_preflight", pipeline)
    events: list[tuple[str, dict[str, object]]] = []
    payload = diagnostic.run_capacity_diagnostic(
        source,
        forecasting=SimpleNamespace(min_context_bars=32, request_max_age_ms=2000),
        pricing=None,
        fees=None,
        config=None,
        clock=None,
        shortlist=tuple(source.shortlist),
        kronos=object(),
        chronos=object(),
        git_head="test",
        inputs_path="inputs",
        attestation_path=None,
        deadline_ns=deadline_ns,
        rounds=rounds,
        emit=lambda status, **fields: events.append((status, fields)),
        poll_s=0,
        progress_interval_s=0,
    )
    return payload, events


def test_failed_batches_are_recorded_and_sampling_continues(monkeypatch) -> None:
    calls: list[tuple[str, ...]] = []

    def pipeline(frame, **kwargs):
        calls.append(tuple(kwargs["shortlist"]))
        return result(False)

    source = Source(("contract-a", "contract-b", "contract-c"))
    payload, events = run(
        source,
        monkeypatch,
        rounds=2,
        deadline_ns=time.time_ns() + 60_000_000_000,
        pipeline=pipeline,
    )
    assert payload["status"] == "diagnostic_complete"
    assert payload["go"] is False
    assert payload["preflight_report_written"] is False
    assert len(calls) == 6
    assert calls[:3] == [
        ("contract-a",),
        ("contract-a", "contract-b"),
        ("contract-a", "contract-b", "contract-c"),
    ]
    measured = [row for row in payload["measurements"] if row["measured"]]
    assert len(measured) == 6
    assert all(row["reasons"] == ["forecast batch is stale"] for row in measured)
    assert all(row["identity_ok"] for row in measured)
    unavailable = [row for row in payload["measurements"] if not row["measured"]]
    assert {row["candidate_count"] for row in unavailable} == {4, 5}
    assert any(status == "diagnostic_warmup" for status, _ in events)
    assert payload["summary"]["1"]["n"] == 2
    assert payload["summary"]["1"]["pipeline_ok"] == 0


def test_warmup_timeout_reports_last_warmup_state(monkeypatch) -> None:
    source = Source((), warmup_state="WARMING_UP")
    payload, events = run(
        source,
        monkeypatch,
        rounds=1,
        deadline_ns=time.time_ns() + 50_000_000,
        pipeline=lambda frame, **kwargs: result(True),
    )
    assert payload["status"] == "diagnostic_incomplete"
    assert payload["reason"] == "session deadline reached during warmup"
    assert payload["warmup"]["state"] == "WARMING_UP"
    assert payload["measurements"] == []
    progress = [fields for status, fields in events if status == "diagnostic_warmup"]
    assert progress
    assert progress[-1]["warmup"]["state"] == "WARMING_UP"


def test_series_identity_mismatch_is_reported() -> None:
    frame = frame_for(("contract-a", "contract-b"), mono_ns=time.monotonic_ns())
    frame.cycle_candidates[0].request.iv_series[0].instrument_id = "contract-a"
    rows = diagnostic.series_identity(frame)
    assert rows[0]["series_identity_matches"] is True
    assert rows[1]["series_identity_matches"] is False


def test_subset_is_prefix_of_ready_order_and_requires_enough_contracts() -> None:
    ready = ("contract-c", "contract-a", "contract-b")
    assert diagnostic.deterministic_subset(ready, 2) == ("contract-c", "contract-a")
    assert diagnostic.deterministic_subset(ready, 4) is None


def test_diagnostic_gate_refusal_leaves_preflight_reports_unchanged(tmp_path, monkeypatch) -> None:
    import subprocess
    import sys

    report = tmp_path / "preflight_report_20261221.txt"
    detail = report.with_suffix(".full.json")
    failed = report.with_suffix(".failed.json")
    report.write_text("existing report\n", encoding="utf-8")
    detail.write_text("existing detail\n", encoding="utf-8")
    env = dict(__import__("os").environ)
    env["OPTIONSBETA_PREFLIGHT_REPORT_PATH"] = str(report)
    env["OPTIONSBETA_SESSION_AUTHORIZATION_PATH"] = str(tmp_path / "missing_authorization.txt")
    completed = subprocess.run(
        [sys.executable, "-m", "optionsbeta.operator", "diagnose", "--authorize-read-only"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert completed.returncode == 2
    assert '"preflight_report_written": false' in completed.stdout
    assert report.read_text(encoding="utf-8") == "existing report\n"
    assert detail.read_text(encoding="utf-8") == "existing detail\n"
    assert not failed.exists()


def test_diagnose_command_requires_read_only_flag() -> None:
    import subprocess
    import sys

    completed = subprocess.run(
        [sys.executable, "-m", "optionsbeta.operator", "diagnose"],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert completed.returncode == 2
    assert "--authorize-read-only" in completed.stdout
