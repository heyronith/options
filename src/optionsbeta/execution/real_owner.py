"""Real-source owner. Reuses accepted FixtureRuntimeOwner admission and OMS mechanisms."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import replace
from decimal import Decimal
from concurrent.futures import Future
from pathlib import Path

from optionsbeta.activation.retention import (
    RETENTION_NO_MARKET_DATA,
    evaluate_permissions,
    genuine_execution_permitted,
    retention_mode_from_env,
)
from optionsbeta.config import AppConfig, ForecastingConfig, PricingConfig
from optionsbeta.core.clock import Clock
from optionsbeta.execution.fixture_pipeline import PipelineResult
from optionsbeta.execution.owner import FixtureRuntimeOwner, frame_content_digest, production_storage_budgets
from optionsbeta.execution.fixture_pipeline import recompute_books
from optionsbeta.execution.real_pipeline import (
    BookUpdate,
    RealFrame,
    SampleCycle,
    book_updates_from_frame,
    compute_real_forecast_pricing,
    real_forecasting,
    real_pricing,
    require_real_frame,
    score_real_pipeline,
)
from optionsbeta.market_data.state import standard
from optionsbeta.execution.real_source import (
    GATED_SOURCE,
    ObservationSource,
    REAL_SOURCE,
    SourceRejected,
    canonical_capture_epoch,
)
from optionsbeta.risk.types import ClockSample
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.rights import Provenance
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import _QuotePair, _forecast_still_clears
from optionsbeta.strategy.exit import forecast_exit_reasons
from optionsbeta.market_data.sessions import market_date
from optionsbeta.storage.records import ObservationKind, StoredOptionQuote, StoredUnderlyingQuote

SOURCE_PUMP_INTERVAL_S = 0.05
AUTH_RECHECK_S = 1.0
SOURCE_STATUS_INTERVAL_S = 1.0


class RealRuntimeOwner(FixtureRuntimeOwner):
    """Timestamped real-source event owner built on the accepted fixture owner loop."""

    def __init__(
        self,
        sqlite_path: Path,
        *,
        fees: VerifiedFeeSchedule,
        config: AppConfig | None = None,
        paper_submission_enabled: bool = False,
        shadow: bool = True,
        clock: Clock | None = None,
        load_models: bool | None = None,
        models_root: Path | None = None,
        clock_domain_id: str = "real-operator",
        storage_budgets: StorageBudgets | None = None,
        pricing: PricingConfig | None = None,
        forecasting: ForecastingConfig | None = None,
        source: ObservationSource | None = None,
        provenance_mode: str = GATED_SOURCE,
        retention_mode: str | None = None,
        hold_publication: bool = False,
        kronos: object | None = None,
        chronos: object | None = None,
    ) -> None:
        resolved_models = models_root if models_root is not None else Path(__file__).resolve().parents[3]
        super().__init__(
            sqlite_path,
            fees=fees,
            config=config,
            paper_submission_enabled=paper_submission_enabled,
            shadow=shadow,
            clock=clock,
            load_models=load_models,
            models_root=resolved_models,
            clock_domain_id=clock_domain_id,
            storage_budgets=storage_budgets
            if storage_budgets is not None
            else production_storage_budgets(config if config is not None else __import__("optionsbeta.config", fromlist=["load_config"]).load_config("config/system.yaml")),
            fixture_mode=False,
            hold_publication=hold_publication,
            kronos=kronos,
            chronos=chronos,
        )
        if provenance_mode not in {GATED_SOURCE, REAL_SOURCE}:
            raise ValueError("real owner provenance mode is not admitted")
        self.provenance_mode = provenance_mode
        self.retention_mode = retention_mode if retention_mode is not None else (
            RETENTION_NO_MARKET_DATA if provenance_mode == REAL_SOURCE else "gated_test_double"
        )
        self._bound_pricing = pricing
        self._bound_forecasting = forecasting
        self.source = source
        self.source_disconnected = False
        self.model_failed = False
        self._pump_stop = threading.Event()
        self._pump_thread: threading.Thread | None = None
        self.replay_unavailable_reason: str | None = None
        self._entry_score: dict[str, object] | None = None
        self._candidate_score: dict[str, object] | None = None
        self._entry_position_seen = False
        self._decision_future: Future | None = None
        self._coalesced_frame: RealFrame | None = None
        self._last_arrival: tuple[object, ...] | None = None
        self.arrivals_deduped = 0
        self.frames_coalesced = 0
        self._auth_checked_mono: float | None = None
        self._auth_reasons: tuple[str, ...] = ()
        self._last_scored_request = None
        self._last_scored_frame: RealFrame | None = None
        self._scored_ready_ids: tuple[str, ...] = ()
        self._admitted_ready_by_request: dict[str, tuple[str, ...]] = {}
        self._submitted_ready_ids: tuple[str, ...] = ()
        self._epoch_explicitly_missing = False
        self._final_entry_prepared = False
        self._final_entry_view = None
        self._final_entry_epoch: tuple[object, ...] | None = None
        self._last_contract_computes: tuple = ()
        self._last_postcompute_capture = None
        self._entry_capture_ok = False
        self._postcompute_capture_required = False
        self._compute_item_source_epoch: tuple[object, ...] | None = None
        self._pending_source_fault: str | None = None
        self._source_status: dict[str, object] | None = None
        self._source_status_mono: float | None = None

    def start(self, *, timeout_s: float = 10.0) -> None:
        if self.provenance_mode == REAL_SOURCE:
            permissions = evaluate_permissions(retention_mode=self.retention_mode)
            if not genuine_execution_permitted(permissions):
                raise RuntimeError(permissions.limitation)
            if self.retention_mode != RETENTION_NO_MARKET_DATA and not permissions.g1_persistence_unlocked:
                raise RuntimeError("capture mode requires independently accepted G1 evidence")
        super().start(timeout_s=timeout_s)

    def _bind_admitted_ready(self, frame: RealFrame, ready: tuple[str, ...] | None = None) -> tuple[str, ...]:
        request_id = getattr(getattr(frame, "request", None), "request_id", None)
        if request_id and request_id in self._admitted_ready_by_request and ready is None:
            bound = tuple(self._admitted_ready_by_request[request_id])
            self._submitted_ready_ids = bound
            return bound
        if ready is None:
            health_fn = getattr(self.source, "membership_health", None)
            if health_fn is None:
                bound = ()
            else:
                try:
                    health = health_fn(
                        now_ns=self.sample_clock().utc_ns,
                        min_option_points=self._forecasting_config().min_context_bars,
                        view=getattr(self.source, "last_view", None),
                    )
                    bound = tuple(health.ready_ids)
                except Exception:
                    bound = ()
        else:
            bound = tuple(ready)
        if request_id:
            self._admitted_ready_by_request[request_id] = bound
        self._submitted_ready_ids = bound
        return bound

    def _require_admitted_frame(self, frame: RealFrame) -> RealFrame:
        admitted = require_real_frame(frame, expected_source_kind=self.provenance_mode)
        if self.provenance_mode == REAL_SOURCE:
            self._bind_admitted_ready(admitted)
            if (
                getattr(self, "_submitted_source_epoch", None) is None
                and not getattr(self, "_epoch_explicitly_missing", False)
            ):
                # Direct admission still binds the current capture epoch. Pump
                # admission that could not record a frame epoch stays missing.
                self._submitted_source_epoch = self._source_epoch()
        return admitted

    def _clone_frame(self, frame: RealFrame, *, option_book, underlying_book, request=None) -> RealFrame:
        return RealFrame(
            request=frame.request if request is None else request,
            contract=frame.contract,
            option_book=option_book,
            underlying_book=underlying_book,
            observed_iv=frame.observed_iv,
            source_kind=frame.source_kind,
            synthetic=False,
            cycle_candidates=frame.cycle_candidates,
        )

    def _loop_synthetic(self) -> bool:
        return False

    def _frame_unavailable_reason(self) -> str:
        return "admitted real-source frame is unavailable"

    def _awaiting_frame_reason(self) -> str:
        return "awaiting admitted real-source frame"

    def _forecasting_config(self):
        base = self._bound_forecasting if self._bound_forecasting is not None else self.config.forecasting
        return real_forecasting(base)

    def _pricing_config(self):
        if self._bound_pricing is not None:
            return real_pricing(self._bound_pricing)
        return real_pricing(self.config.pricing)

    def _refresh_separated_observations(self, item) -> None:
        self._last_postcompute_capture = None
        self._entry_capture_ok = False
        self._postcompute_capture_required = False
        self._compute_item_source_epoch = getattr(item, "source_epoch", None)
        if not self._separated_compute():
            return
        source = self.source
        capture_fn = None if source is None else getattr(source, "capture_postcompute_books", None)
        if not callable(capture_fn):
            # Gated doubles without an atomic capture interface keep owner-loop books.
            self._entry_capture_ok = True
            return
        self._postcompute_capture_required = True
        if item.admission_mono_ns is None or item.admission_utc_ns is None:
            return
        from optionsbeta.execution.postcompute_capture import wait_for_fresh_capture
        from optionsbeta.execution.real_pipeline import BookUpdate

        admitted = item.frame
        ready = tuple(
            member.contract.instrument_id for member in (admitted, *getattr(admitted, "cycle_candidates", ()))
        )
        clock = self._clock
        capture = wait_for_fresh_capture(
            source,
            admitted,
            ready=ready,
            min_option_points=self._forecasting_config().min_context_bars,
            admitted_epoch=self._compute_item_source_epoch,
            admission_mono_ns=item.admission_mono_ns,
            admission_utc_ns=item.admission_utc_ns,
            clock_utc_ns=clock.utc_now_ns,
            clock_mono_ns=clock.monotonic_ns,
            pump=self._pump_while_waiting,
            stop_requested=self._stop.is_set,
        )
        self._last_postcompute_capture = capture
        try:
            source.last_postcompute_capture = capture
        except Exception:
            pass
        if not capture.ok or capture.frame is None:
            return
        expected = {member.contract.instrument_id for member in (admitted, *getattr(admitted, "cycle_candidates", ()))}
        if set(capture.observations) != expected:
            return
        self._entry_capture_ok = True
        updates = tuple(
            BookUpdate(
                contract=fresh.contract,
                option_book=fresh.option_book,
                underlying_book=fresh.underlying_book,
                source_kind=getattr(admitted, "source_kind", "real_webull_observation"),
                observed_iv=fresh.observed_iv,
                observed_iv_known=fresh.observed_iv_known,
            )
            for fresh in capture.observations.values()
        )
        if updates:
            self.observe_books(updates)
            self._drain_book_updates(limit=16)

    def _score_pipeline(self, computed, **kwargs):
        self._last_contract_computes = getattr(computed, "contract_computes", ()) or ()
        if self._separated_compute():
            from optionsbeta.execution.postcompute import score_real_postcompute

            capture = self._last_postcompute_capture
            if self._postcompute_capture_required:
                if capture is not None and capture.ok and self._entry_capture_ok:
                    fresh = dict(capture.observations)
                else:
                    # Cache and admitted books are not executable post-compute evidence.
                    fresh = {}
                result = score_real_postcompute(
                    computed,
                    fresh=fresh,
                    require_captured_observation=True,
                    **kwargs,
                )
                if not self._entry_capture_ok:
                    from optionsbeta.strategy.types import DecisionKind, ResearchDecision

                    reasons = ("post-compute capture failed; entries halted",)
                    if capture is not None and capture.reasons:
                        reasons = tuple(dict.fromkeys((*capture.reasons, *reasons)))
                    result = replace(
                        result,
                        decision=ResearchDecision(
                            kind=DecisionKind.ABSTAIN,
                            reasons=reasons,
                            clock_domain_id=result.decision.clock_domain_id,
                            policy_id=result.decision.policy_id,
                            fill_model=result.decision.fill_model,
                        ),
                        decision_option_book=None,
                        decision_underlying_book=None,
                        decision_observed_iv=None,
                        decision_iv_known=False,
                    )
            else:
                result = score_real_postcompute(computed, fresh=self._fresh_observations(), **kwargs)
        else:
            result = score_real_pipeline(computed, **kwargs)
        # Bind exit/OMS follow-up to the cycle winner, not an automatic primary.
        if result.decision_request is not None:
            self._last_scored_request = result.decision_request
        else:
            self._last_scored_request = computed.request
        winner_frame = computed.frame
        if result.contract.instrument_id != computed.frame.contract.instrument_id:
            for item in self._last_contract_computes:
                if item.contract.instrument_id == result.contract.instrument_id:
                    winner_frame = item.frame
                    break
            else:
                for item in computed.frame.cycle_candidates:
                    if item.contract.instrument_id == result.contract.instrument_id:
                        winner_frame = item
                        break
        elif result.decision_option_book is not None and result.decision_underlying_book is not None:
            winner_frame = RealFrame(
                request=result.decision_request or computed.request,
                contract=computed.frame.contract,
                option_book=result.decision_option_book,
                underlying_book=result.decision_underlying_book,
                observed_iv=computed.frame.observed_iv,
                source_kind=computed.frame.source_kind,
                synthetic=False,
                cycle_candidates=computed.frame.cycle_candidates,
            )
        self._last_scored_frame = winner_frame
        return result

    def _journal_provenance(self) -> Provenance:
        if self.provenance_mode == GATED_SOURCE:
            return Provenance.TRUSTED_SYNTHETIC
        return Provenance.OPERATIONAL

    def _paper_journal_provenance(self) -> Provenance:
        return self._journal_provenance()

    def _persist_market_sidecars(self) -> bool:
        if self.retention_mode == RETENTION_NO_MARKET_DATA:
            return False
        if self.provenance_mode == GATED_SOURCE:
            return True
        return False

    def _write_frame_sidecar(self, frame: RealFrame) -> tuple[int, str, str]:
        self.capture_seq += 1
        self.capture_dir.mkdir(parents=True, exist_ok=True)
        if self._persist_market_sidecars():
            payload = {
                "seq": self.capture_seq,
                "request": frame.request.model_dump(mode="json"),
                "contract": frame.contract.model_dump(mode="json"),
                "option_book": frame.option_book.model_dump(mode="json"),
                "underlying_book": frame.underlying_book.model_dump(mode="json"),
                "observed_iv": None if frame.observed_iv is None else format(frame.observed_iv, "f"),
                "synthetic": False,
                "source_kind": frame.source_kind,
                "fee_version": self.fees.version,
                "policy_id": "research_paper_v1",
            }
        else:
            payload = {
                "seq": self.capture_seq,
                "request_id": frame.request.request_id,
                "generation": frame.request.generation,
                "instrument_id": frame.contract.instrument_id,
                "retention_mode": "no_market_data_retention",
                "source_kind": frame.source_kind,
                "fee_version": self.fees.version,
                "policy_id": "research_paper_v1",
            }
        digest = frame_content_digest(payload)
        payload["digest"] = digest
        name = f"{self.capture_seq:06d}-{digest}.json"
        self._atomic_write_sidecar(self.capture_dir / name, payload)
        return self.capture_seq, digest, name

    def _frame_ref_payload(self, frame, *, seq, sidecar_digest, name, generation, digest) -> dict[str, object]:
        if self._persist_market_sidecars():
            return super()._frame_ref_payload(
                frame,
                seq=seq,
                sidecar_digest=sidecar_digest,
                name=name,
                generation=generation,
                digest=digest,
            )
        return {
            "seq": seq,
            "digest": sidecar_digest,
            "file": name,
            "request_id": frame.request.request_id,
            "generation": generation,
            "fee_version": self.fees.version,
            "policy_id": "research_paper_v1",
            "retention_mode": RETENTION_NO_MARKET_DATA,
        }

    def _quote_journal_payload(self, frame, clock, *, generation, digest, seq, sidecar_digest, name) -> dict[str, object]:
        if self._persist_market_sidecars():
            return super()._quote_journal_payload(
                frame,
                clock,
                generation=generation,
                digest=digest,
                seq=seq,
                sidecar_digest=sidecar_digest,
                name=name,
            )
        return {
            "request_id": frame.request.request_id,
            "instrument_id": frame.contract.instrument_id,
            "available_ns": frame.option_book.available_ns,
            "utc_ns": clock.utc_ns,
            "generation": generation,
            "seq": seq,
            "digest": sidecar_digest,
            "file": name,
            "fee_version": self.fees.version,
            "policy_id": "research_paper_v1",
            "retention_mode": RETENTION_NO_MARKET_DATA,
        }

    def frame_digest(self, frame: RealFrame) -> str:
        payload = {
            "contract_id": frame.contract.instrument_id,
            "request": frame.request.model_dump(mode="json"),
            "contract": frame.contract.model_dump(mode="json"),
            "option_book": frame.option_book.model_dump(mode="json"),
            "underlying_book": frame.underlying_book.model_dump(mode="json"),
            "observed_iv": None if frame.observed_iv is None else format(frame.observed_iv, "f"),
            "synthetic": False,
            "source_kind": frame.source_kind,
            "fee_version": self.fees.version,
            "policy_id": "research_paper_v1",
            "cycle_candidates": [
                {
                    "contract_id": item.contract.instrument_id,
                    "request": item.request.model_dump(mode="json"),
                    "contract": item.contract.model_dump(mode="json"),
                    "option_book": item.option_book.model_dump(mode="json"),
                    "underlying_book": item.underlying_book.model_dump(mode="json"),
                    "observed_iv": None if item.observed_iv is None else format(item.observed_iv, "f"),
                    "source_kind": item.source_kind,
                    "synthetic": item.synthetic,
                }
                for item in frame.cycle_candidates
            ],
        }
        return frame_content_digest(payload)

    def _compute_off_owner(self, frame: RealFrame, now_ns: int, now_mono_ns: int):
        if self.inference_delay_s > 0:
            deadline = time.monotonic() + self.inference_delay_s
            while time.monotonic() < deadline and not self._stop.is_set():
                time.sleep(0.01)
        return compute_real_forecast_pricing(
            frame,
            forecasting=self._forecasting,
            pricing=self._pricing,
            worker=self._worker,
            registry=self._registry,
            pricing_worker=self._pricing_worker,
            fence=self._fence,
            clock=self._clock,
            now_ns=now_ns,
            now_mono_ns=now_mono_ns,
            clock_domain_id=self.clock_domain_id,
            input_clock_ns=self._input_clock_ns(),
        )

    def _restore_owner_state(self) -> None:
        if self._persist_market_sidecars():
            super()._restore_owner_state()
            return
        store = self._store
        if store is None:
            return
        max_seq = 0
        max_gen = 0
        max_event = 0
        events = store.list_events()
        for item in events:
            body = json.loads(str(item["payload_json"]))
            if not isinstance(body, dict):
                continue
            if "seq" in body:
                max_seq = max(max_seq, int(body.get("seq") or 0))
            if "generation" in body:
                max_gen = max(max_gen, int(body.get("generation") or 0))
            if "event_seq" in body and body.get("event_seq") is not None:
                max_event = max(max_event, int(body.get("event_seq") or 0))
        self.capture_seq = max_seq
        self._admit_generation = max_gen
        self._event_seq = max_event
        self._restore_incomplete_chains()
        self._restore_incomplete_commands()
        self.replay_unavailable_reason = "no-retention mode does not persist market frames for exact replay"
        if events:
            self.recovery_required = True
            self.entry_invalid = True

    def _source_epoch(self) -> tuple[object, ...] | None:
        source = self.source
        if source is None:
            return None
        view = getattr(source, "last_view", None)
        if view is None:
            return None
        return canonical_capture_epoch(
            view,
            fallback_membership=tuple(getattr(source, "shortlist", ()) or ()),
        )

    def _clear_final_entry_preparation(self) -> None:
        self._final_entry_prepared = False
        self._final_entry_view = None
        self._final_entry_epoch = None

    def _prepared_quote_identity(self, view, instrument_id: str) -> tuple[str, str, str | None] | None:
        coverage = getattr(view, "coverage", None)
        for snap in tuple(getattr(coverage, "observational", ()) or ()):
            contract = getattr(snap, "contract", None)
            if getattr(contract, "instrument_id", None) != instrument_id:
                continue
            option = getattr(snap, "option", None)
            quote = getattr(option, "quote", None)
            if quote is None:
                return None
            iv = getattr(quote, "implied_volatility", None)
            return (
                format(Decimal(str(getattr(quote, "bid", "0"))), "f"),
                format(Decimal(str(getattr(quote, "ask", "0"))), "f"),
                None if iv is None else format(Decimal(str(iv)), "f"),
            )
        return None

    def _grade_prepared_entry_screen(self, tick, decision, view) -> str | None:
        health_fn = getattr(self.source, "membership_health", None)
        if health_fn is None:
            return "current entry screen is unavailable; entries halted"
        try:
            health = health_fn(
                now_ns=tick.clock.utc_ns,
                min_option_points=self._forecasting_config().min_context_bars,
                view=view,
            )
        except Exception:
            return "current entry screen could not be graded; entries halted"
        ready = tuple(health.ready_ids)
        scored_ready = tuple(getattr(self, "_scored_ready_ids", ()) or ())
        if not scored_ready:
            return "admitted entry-eligible set is unavailable; abstain"
        if ready != scored_ready:
            return "entry-eligible set changed after scoring; abstain"
        instrument_id = getattr(decision, "instrument_id", None)
        if not instrument_id or instrument_id not in ready:
            return "retained member is not currently entry-eligible"
        return None

    def _prepare_final_entry_submission(self, item, result) -> str | None:
        self._clear_final_entry_preparation()
        if self.provenance_mode != REAL_SOURCE:
            return None
        if getattr(getattr(result.decision, "kind", None), "value", None) != "RESEARCH_PAPER_CANDIDATE":
            return None
        source = self.source
        if source is None:
            return "current entry screen is unavailable; entries halted"
        runtime = getattr(source, "_runtime", None)
        unresolved = tuple(getattr(runtime, "unresolved_exposure", ()) or ())
        if unresolved:
            return "unresolved exposure cannot be monitored; entries halted"
        view = getattr(source, "last_view", None)
        capture = getattr(source, "_capture_view", None)
        if callable(capture) and runtime is not None:
            try:
                view = capture()
            except Exception:
                return "current entry screen could not be recaptured; entries halted"
        if view is None:
            return "current entry screen is unavailable; entries halted"
        if getattr(view, "monitor_error", None):
            return "unresolved exposure cannot be monitored; entries halted"
        epoch = canonical_capture_epoch(
            view,
            fallback_membership=tuple(getattr(source, "shortlist", ()) or ()),
        )
        scored_epoch = getattr(self, "_scored_source_epoch", None)
        if scored_epoch is None or tuple(epoch) != tuple(scored_epoch):
            return "stale in-flight decision after generation or membership change"
        self._final_entry_prepared = True
        self._final_entry_view = view
        self._final_entry_epoch = tuple(epoch)
        return None

    def _final_entry_capture_stale(self, item, result) -> bool:
        if self.provenance_mode != REAL_SOURCE:
            return False
        if not self._final_entry_prepared or self._final_entry_view is None:
            return True
        current = self._source_epoch()
        if (
            current is not None
            and self._final_entry_epoch is not None
            and tuple(current) != tuple(self._final_entry_epoch)
        ):
            return True
        instrument_id = result.decision.instrument_id or result.contract.instrument_id
        prepared = self._prepared_quote_identity(self._final_entry_view, instrument_id)
        book = self.books_by_instrument.get(instrument_id)
        if prepared is not None and book is not None and (format(book.bid, "f"), format(book.ask, "f")) != prepared[:2]:
            return True
        iv_record = self._iv_by_instrument.get(instrument_id)
        if (
            prepared is not None
            and prepared[2] is not None
            and iv_record is not None
            and iv_record[0] is not None
            and Decimal(str(iv_record[0])) != Decimal(prepared[2])
        ):
            return True
        return False

    def _final_entry_screen_veto(self, item, result, tick) -> str | None:
        if self.provenance_mode != REAL_SOURCE:
            return None
        if getattr(getattr(result.decision, "kind", None), "value", None) != "RESEARCH_PAPER_CANDIDATE":
            return None
        if not self._final_entry_prepared or self._final_entry_view is None:
            return "current entry screen was not captured before the submission tick"
        veto = self._grade_prepared_entry_screen(tick, result.decision, self._final_entry_view)
        if veto is not None:
            return veto
        instrument_id = result.decision.instrument_id or result.contract.instrument_id
        prepared = self._prepared_quote_identity(self._final_entry_view, instrument_id)
        if prepared is not None and tick.book is not None and (format(tick.book.bid, "f"), format(tick.book.ask, "f")) != prepared[:2]:
            return "executable quote changed after the entry-screen capture"
        if (
            prepared is not None
            and prepared[2] is not None
            and result.decision_observed_iv is not None
            and Decimal(prepared[2]) != Decimal(str(result.decision_observed_iv))
        ):
            return "implied volatility changed after the entry-screen capture"
        contract = self._contracts_by_instrument.get(instrument_id)
        original = next(
            (
                frame.contract
                for frame in (item.frame, *getattr(item.frame, "cycle_candidates", ()))
                if frame.contract.instrument_id == instrument_id
            ),
            None,
        )
        if contract is not None and original is not None and contract.model_dump(mode="json") != original.model_dump(mode="json"):
            return "contract terms changed before submission"
        return None

    def _auto_submit(self, tick, decision) -> dict[str, object]:
        try:
            return self._auto_submit_prepared(tick, decision)
        finally:
            self._clear_final_entry_preparation()

    def _auto_submit_prepared(self, tick, decision) -> dict[str, object]:
        scored = getattr(self, "_last_scored_frame", None)
        genuine = self.provenance_mode == REAL_SOURCE
        candidate = getattr(getattr(decision, "kind", None), "value", None) == "RESEARCH_PAPER_CANDIDATE"
        if genuine and candidate and self._final_entry_prepared and self._final_entry_view is not None:
            current = self._final_entry_epoch
            view = self._final_entry_view
        else:
            current = self._source_epoch()
            view = getattr(self.source, "last_view", None)
        scored_epoch = getattr(self, "_scored_source_epoch", None)
        _ = scored
        runtime = getattr(self.source, "_runtime", None)
        unresolved = tuple(getattr(runtime, "unresolved_exposure", ()) or ())
        if unresolved or (view is not None and getattr(view, "monitor_error", None)):
            return {
                "submitted": False,
                "order_id": tick.order_id,
                "approved": False,
                "reasons": ["unresolved exposure cannot be monitored; entries halted"],
                "order_state": None,
            }
        if genuine and (current is None or scored_epoch is None):
            return {
                "submitted": False,
                "order_id": tick.order_id,
                "approved": False,
                "reasons": ["missing genuine capture epoch; entries halted"],
                "order_state": None,
            }
        if current is not None and scored_epoch is not None and tuple(current) != tuple(scored_epoch):
            return {
                "submitted": False,
                "order_id": tick.order_id,
                "approved": False,
                "reasons": ["stale in-flight decision after generation or membership change"],
                "order_state": None,
            }
        if genuine and candidate:
            # Capture already ran before the final drain/clock/tick. Do not block
            # here or submit against a stale tick after a recapture.
            veto = self._grade_prepared_entry_screen(tick, decision, view)
            if veto is not None:
                return {
                    "submitted": False,
                    "order_id": tick.order_id,
                    "approved": False,
                    "reasons": [veto],
                    "order_state": None,
                }
        return super()._auto_submit(tick, decision)

    def _after_score(self, result: PipelineResult, *, clock: ClockSample, superseded: bool) -> None:
        self._scored_source_epoch = getattr(self, "_compute_item_source_epoch", None)
        if self._scored_source_epoch is None:
            self._scored_source_epoch = getattr(self, "_submitted_source_epoch", None)
        self._scored_ready_ids = ()
        scored_request = self._last_scored_request
        request_id = None if scored_request is None else getattr(scored_request, "request_id", None)
        if request_id is not None and request_id in self._admitted_ready_by_request:
            self._scored_ready_ids = tuple(self._admitted_ready_by_request[request_id])
        elif self.provenance_mode == REAL_SOURCE:
            self._scored_ready_ids = ()
        elif self.provenance_mode != REAL_SOURCE:
            health_fn = getattr(self.source, "membership_health", None)
            if health_fn is not None:
                try:
                    health = health_fn(
                        now_ns=clock.utc_ns,
                        min_option_points=self._forecasting_config().min_context_bars,
                        view=getattr(self.source, "last_view", None),
                    )
                    self._scored_ready_ids = tuple(health.ready_ids)
                except Exception:
                    self._scored_ready_ids = ()
        loop = self.loop
        if loop is None:
            return
        runtime = loop.runtime
        scored_request = self._last_scored_request
        scored_frame = self._last_scored_frame
        complete = (
            not superseded
            and result.pricing_batch is not None
            and bool(result.forecasts)
            and result.forecast_published_utc_ns is not None
            and result.pricing_published_utc_ns is not None
            and scored_request is not None
            and scored_frame is not None
        )
        self._candidate_score = None
        if complete and result.decision.kind.value == "RESEARCH_PAPER_CANDIDATE":
            publication = max(result.forecast_published_utc_ns, result.pricing_published_utc_ns)
            if scored_request.cutoff_ns <= publication <= clock.utc_ns and result.decision.horizon_seconds:
                # Retained as entry evidence only once _after_submit binds it to an approved entry.
                self._candidate_score = {
                    "request": scored_request,
                    "forecasts": result.forecasts,
                    "pricing_batch": result.pricing_batch,
                    "contract": result.contract,
                    "instrument_id": result.contract.instrument_id,
                    "forecast_published_utc_ns": result.forecast_published_utc_ns,
                    "pricing_published_utc_ns": result.pricing_published_utc_ns,
                    "horizon": int(result.decision.horizon_seconds),
                }
        self._settle_entry_score()
        if runtime.positions.open_quantity() <= 0:
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        entry = self._entry_score
        if entry is None or scored_frame is None or not complete:
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        later_request = scored_request
        entry_publication = max(int(entry["forecast_published_utc_ns"]), int(entry["pricing_published_utc_ns"]))
        publication = max(result.forecast_published_utc_ns, result.pricing_published_utc_ns)
        # Genuinely later complete evidence: entry publication < later cutoff <= later publication <= now.
        if not (entry_publication < later_request.cutoff_ns <= publication <= clock.utc_ns):
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        held_id = None
        for instrument_id, position in runtime.positions.positions.items():
            if position.quantity > 0:
                held_id = instrument_id
                break
        if held_id is None:
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        if scored_frame.contract.instrument_id != held_id and not any(
            item.contract.instrument_id == held_id for item in scored_frame.cycle_candidates
        ):
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        held_compute = None
        for item in self._last_contract_computes:
            if item.contract.instrument_id == held_id and item.pricing_batch is not None and item.forecasts:
                held_compute = item
                break
        held_frame = scored_frame
        if held_compute is not None:
            held_frame = held_compute.frame
            later_request = held_compute.request
            later_forecasts = held_compute.forecasts
            later_pricing_batch = held_compute.pricing_batch
            later_forecast_published = held_compute.forecast_published_utc_ns
            later_pricing_published = held_compute.pricing_published_utc_ns
            if later_forecast_published is None or later_pricing_published is None:
                runtime.forecast_exit_evidence = "missing_later_complete_batch"
                return
            publication = max(later_forecast_published, later_pricing_published)
            if not (entry_publication < later_request.cutoff_ns <= publication <= clock.utc_ns):
                runtime.forecast_exit_evidence = "missing_later_complete_batch"
                return
        else:
            if scored_frame.contract.instrument_id != held_id:
                for item in scored_frame.cycle_candidates:
                    if item.contract.instrument_id == held_id:
                        held_frame = item
                        break
            later_forecasts = result.forecasts
            later_pricing_batch = result.pricing_batch
            if result.contract.instrument_id != held_id:
                runtime.forecast_exit_evidence = "missing_later_complete_batch"
                return
        research_contract = entry["contract"]
        if entry.get("instrument_id") != held_id or getattr(research_contract, "instrument_id", None) != held_id:
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        if held_frame.contract.instrument_id != held_id:
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        latest = self.books_by_instrument.get(held_id)
        latest_under = self._underlying_by_instrument.get(held_id)
        if (
            latest is not None
            and latest_under is not None
            and latest.available_ns >= held_frame.option_book.available_ns
        ):
            option_now, under_now = recompute_books(latest, latest_under, now_ns=clock.utc_ns)
            held_frame = self._clone_frame(held_frame, option_book=option_now, underlying_book=under_now)
        pair = _position_pair(held_frame)
        still_clears = _forecast_still_clears(
            later_request=later_request,
            later_forecasts=later_forecasts,
            later_pricing_batch=later_pricing_batch,
            later_health=self._fence,
            later_registry=self._registry,
            research_contract=research_contract,
            pair=pair,
            fees=self.fees,
            cash=runtime.ledger.cash,
            settled_cash=runtime.ledger.settled_cash,
            daily_loss=runtime.ledger.daily_loss,
            now_mono_ns=clock.mono_ns,
            forecasting=self._forecasting,
            pricing=self._pricing,
            held_horizon=int(entry["horizon"] or _held_horizon(runtime, result)),
            research_mode="real",
            score_now_ns=clock.utc_ns,
        )
        if still_clears is None:
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        runtime.forecast_exit_evidence = "evaluated_later_complete_batch"
        if forecast_exit_reasons(still_clears=still_clears):
            book = self._current_books(clock).get(held_id)
            runtime.manage_exits(
                instrument_id=held_id,
                book=book,
                clock=clock,
                emergency=False,
                risk_breached=False,
                forecast_still_clears=still_clears,
            )

    def _after_submit(self, result: PipelineResult, outcome: dict[str, object]) -> None:
        candidate = self._candidate_score
        self._candidate_score = None
        if candidate is None or not outcome.get("submitted") or not outcome.get("approved"):
            return
        if candidate.get("instrument_id") != result.contract.instrument_id:
            return
        self._entry_score = candidate
        self._entry_position_seen = False

    def _settle_entry_score(self) -> None:
        """Clear retained entry evidence only on flat-after-exit for its own instrument."""
        entry = self._entry_score
        loop = self.loop
        if entry is None or loop is None:
            return
        instrument_id = entry.get("instrument_id")
        runtime = loop.runtime
        position = runtime.positions.positions.get(str(instrument_id))
        if position is not None and position.quantity > 0:
            self._entry_position_seen = True
            return
        working = any(
            order.intent.instrument_id == instrument_id and order.machine.working and not order.machine.terminal
            for order in runtime.orders.orders.values()
        )
        if self._entry_position_seen and not working:
            self._entry_score = None
            self._entry_position_seen = False

    def _validate_book_update(self, update: object):
        if not isinstance(update, BookUpdate):
            return None
        if update.source_kind != self.provenance_mode:
            return None
        if update.contract.underlying != "AAPL" or not standard(update.contract):
            return None
        return super()._validate_book_update(update)

    def bind_source(self, source: ObservationSource) -> None:
        self.source = source

    def _on_owner_ready(self) -> None:
        if self.source is None or self._pump_thread is not None:
            return
        self._pump_stop.clear()
        self._pump_thread = threading.Thread(target=self._pump_source, name="real-source-pump", daemon=True)
        self._pump_thread.start()

    def _on_owner_stop(self) -> None:
        self._pump_stop.set()
        if self.source is not None:
            try:
                self.source.disconnect()
            except Exception:
                self.source_disconnected = True
        if self._pump_thread is not None:
            self._pump_thread.join(timeout=2)
            self._pump_thread = None

    def _signal_source_fault(self, reason: str) -> None:
        self.source_disconnected = True
        self._pending_source_fault = reason
        try:
            self.call_on_owner(lambda: self.halt_new_entries(reason), timeout_s=2.0)
        except Exception:
            # Owner may already be stopping; fault is latched for the next owner drain.
            pass

    def _health_extra_reasons(self, *, entry: bool) -> tuple[str, ...]:
        reasons: list[str] = []
        if self.source_disconnected:
            reasons.append("market source is disconnected")
        if self.model_failed:
            reasons.append("model failure halted new entries")
        if self._pending_source_fault:
            reasons.append(self._pending_source_fault)
        reasons.extend(self._authorization_reasons())
        _ = entry
        return tuple(reasons)

    def _authorization_reasons(self, *, force: bool = False) -> tuple[str, ...]:
        """Re-parse session (with expiry) and attestation for genuine sources, throttled to 1 s."""
        if self.provenance_mode != REAL_SOURCE:
            return ()
        now = time.monotonic()
        if not force and self._auth_checked_mono is not None and now - self._auth_checked_mono < AUTH_RECHECK_S:
            return self._auth_reasons
        from optionsbeta.activation.authorization import (
            AuthorizationRejected,
            authorization_path_from_env,
            parse_session_authorization,
        )

        reasons: list[str] = []
        try:
            parse_session_authorization(authorization_path_from_env() or None)
            source = self.source
            if source is not None and hasattr(source, "require_authorized_session"):
                source.require_authorized_session()
        except (AuthorizationRejected, SourceRejected) as exc:
            reasons.append(str(exc) or "session authorization is no longer valid")
        permissions = evaluate_permissions(retention_mode=self.retention_mode)
        if not genuine_execution_permitted(permissions):
            reasons.append(permissions.limitation)
        self._auth_checked_mono = now
        self._auth_reasons = tuple(reasons)
        return self._auth_reasons

    def _held_instrument(self) -> str | None:
        loop = self.loop
        if loop is None:
            return None
        for instrument_id, position in list(loop.runtime.positions.positions.items()):
            if position.quantity > 0:
                return instrument_id
        return None

    def _pending_instrument(self) -> str | None:
        loop = self.loop
        if loop is None:
            return None
        for order in list(loop.runtime.orders.orders.values()):
            if not order.machine.terminal:
                # Durable intent remains pinned until terminal, including cancel races.
                return order.intent.instrument_id
        return None

    @staticmethod
    def _arrival_identity(frame: RealFrame) -> tuple[object, ...]:
        """True source-arrival identity: per-book liquidity identity plus availability."""
        parts: list[object] = []
        for item in (frame, *frame.cycle_candidates):
            parts.append((item.option_book.liquidity_identity(), item.option_book.available_ns))
            parts.append((item.underlying_book.liquidity_identity(), item.underlying_book.available_ns))
        return tuple(parts)

    def _sample_cycle(self, source: ObservationSource, clock) -> SampleCycle:
        sample_cycle = getattr(source, "sample_cycle", None)
        if sample_cycle is not None:
            return sample_cycle(now_ns=clock.utc_ns, now_mono_ns=clock.mono_ns)
        frame = source.sample(now_ns=clock.utc_ns, now_mono_ns=clock.mono_ns)
        return SampleCycle(frame=frame, books=book_updates_from_frame(frame))

    def _entry_frame_for_ready_set(self, source: ObservationSource, frame):
        """Keep paper entry frames to the ready set of the capture that produced the frame.

        Newly admitted contracts stay out of entry computation until they have
        warmed. Book updates, including held and pending books, are delivered
        separately and are not filtered here.
        """
        if self.provenance_mode != REAL_SOURCE:
            return frame
        health_fn = getattr(source, "membership_health", None)
        if health_fn is None:
            return frame
        from optionsbeta.activation.full_preflight import filter_frame_to_ready

        request_id = getattr(getattr(frame, "request", None), "request_id", None)
        bound = None if not request_id else self._admitted_ready_by_request.get(request_id)
        view = getattr(source, "last_view", None)
        try:
            if bound is None:
                forecasting = self._forecasting_config()
                health = health_fn(
                    now_ns=self.sample_clock().utc_ns,
                    min_option_points=forecasting.min_context_bars,
                    view=view,
                )
                ready = tuple(health.ready_ids)
                self._bind_admitted_ready(frame, ready)
            else:
                ready = bound
                self._bind_admitted_ready(frame, ready)
            observed = {
                frame.contract.instrument_id,
                *(item.contract.instrument_id for item in frame.cycle_candidates),
            }
            eligible = tuple(item for item in ready if item in observed)
            if not eligible:
                return None
            filtered = filter_frame_to_ready(frame, eligible)
        except Exception:
            return None
        epochs = getattr(source, "_frame_epochs", None)
        if isinstance(epochs, dict):
            recorded = epochs.get(id(frame))
            if recorded is not None and recorded[0] is frame:
                epochs[id(filtered)] = (filtered, recorded[1])
        return filtered

    def _pump_once(self, source: ObservationSource) -> None:
        """One pump step. Books always flow; at most one decision frame is outstanding."""
        if hasattr(source, "held_instrument_id"):
            source.held_instrument_id = self._held_instrument()
        pending = self._pending_instrument()
        source.pending_instrument_id = pending
        runtime = getattr(source, "_runtime", None)
        if runtime is not None:
            runtime.pending_ids = () if pending is None else (pending,)
        loop = self.loop
        if runtime is not None and loop is not None:
            ledger = loop.runtime.ledger
            if getattr(ledger, "unknown_settlement", False):
                runtime.screening_cash = None
            else:
                available = ledger.settled_cash - ledger.reserved
                remaining_daily = Decimal("50.00") - Decimal(str(ledger.daily_loss))
                runtime.screening_cash = max(
                    Decimal("0"),
                    min(available, Decimal("50.00"), remaining_daily),
                )
        clock = self.sample_clock()
        cycle = self._sample_cycle(source, clock)
        if cycle.books:
            self.source_disconnected = False
            if not self.observe_books(cycle.books):
                self._signal_source_fault("source pump book-update overflow")
                return
        frame = cycle.frame
        if frame is not None:
            frame = self._entry_frame_for_ready_set(source, frame)
        if frame is not None:
            self.source_disconnected = False
            identity = self._arrival_identity(frame)
            if identity == self._last_arrival:
                self.arrivals_deduped += 1
                frame = None
            elif self._decision_future is not None and not self._decision_future.done():
                self._coalesced_frame = frame
                self.frames_coalesced += 1
                return
        if frame is None:
            if self._decision_future is not None and not self._decision_future.done():
                return
            frame, self._coalesced_frame = self._coalesced_frame, None
            if frame is not None:
                frame = self._entry_frame_for_ready_set(source, frame)
            if frame is None:
                return
        self._coalesced_frame = None
        self._last_arrival = self._arrival_identity(frame)
        recorded = getattr(source, "_frame_epochs", {}).get(id(frame))
        captured = None
        if recorded is not None and recorded[0] is frame:
            captured = tuple(recorded[1])
        if captured is None:
            if self.provenance_mode == REAL_SOURCE:
                self._submitted_source_epoch = None
                self._epoch_explicitly_missing = True
            else:
                self._submitted_source_epoch = self._source_epoch()
                self._epoch_explicitly_missing = False
        else:
            self._submitted_source_epoch = captured
            self._epoch_explicitly_missing = False
        self._decision_future = self.submit_frame(frame)

    def _pump_source(self) -> None:
        while not self._pump_stop.is_set() and not self._stop.is_set():
            source = self.source
            if source is None:
                return
            try:
                if self.provenance_mode == REAL_SOURCE:
                    reasons = self._authorization_reasons()
                    if reasons:
                        self._signal_source_fault(reasons[0])
                        return
                if not source.connected():
                    self._signal_source_fault("market source is disconnected")
                    return
                self._pump_once(source)
                self._refresh_source_status(source)
            except SourceRejected as exc:
                self._signal_source_fault(str(exc) or "market source rejected a sample")
                return
            except Exception as exc:
                from optionsbeta.activation.authorization import AuthorizationRejected

                if isinstance(exc, AuthorizationRejected):
                    self._signal_source_fault(str(exc))
                    return
                self._signal_source_fault("source pump fault")
                return
            time.sleep(SOURCE_PUMP_INTERVAL_S)

    def _refresh_source_status(self, source: ObservationSource, *, force: bool = False) -> None:
        """Warmup and field-presence aggregates, computed on the pump thread (sole sampler).

        Published as one immutable dict so the owner snapshot path never walks
        source series. Absent source methods yield ``None``; nothing is invented.
        """
        now = time.monotonic()
        if not force and self._source_status_mono is not None and now - self._source_status_mono < SOURCE_STATUS_INTERVAL_S:
            return
        self._source_status_mono = now
        warmup = None
        warmup_status = getattr(source, "warmup_status", None)
        if warmup_status is not None:
            try:
                forecasting = self._forecasting_config()
                warmup = warmup_status(
                    now_ns=self.sample_clock().utc_ns,
                    min_option_points=forecasting.min_context_bars,
                ).dump()
            except Exception:
                warmup = None
        presence = None
        report = getattr(source, "field_presence_report", None)
        if report is not None:
            try:
                presence = dict(report())
            except Exception:
                presence = None
        self._source_status = {
            "warmup": warmup,
            "field_presence": presence,
            "computed_utc_ns": self.sample_clock().utc_ns,
        }

    def source_status_snapshot(self) -> dict[str, object]:
        """Dashboard source surfaces. Health is read live; warmup/presence from the pump cache."""
        cached = self._source_status or {}
        source = self.source
        health: dict[str, object] | None = None
        if source is not None:
            status = getattr(source, "health_status", None)
            if status is not None:
                try:
                    health = dict(status())
                except Exception:
                    health = {"connected": False, "runtime_error": "source health is unavailable"}
            else:
                try:
                    health = {"connected": bool(source.connected())}
                except Exception:
                    health = {"connected": False}
            health["source_disconnected"] = self.source_disconnected
            health["pending_source_fault"] = self._pending_source_fault
        return {
            "warmup": cached.get("warmup"),
            "warmup_computed_utc_ns": cached.get("computed_utc_ns"),
            "field_presence": cached.get("field_presence"),
            "source_health": health,
        }

    def resource_stats(self) -> dict[str, object]:
        stats = super().resource_stats()
        stats["arrivals_deduped"] = self.arrivals_deduped
        stats["frames_coalesced"] = self.frames_coalesced
        return stats

    def replay_recorded(self) -> dict[str, object]:
        if not self._persist_market_sidecars():
            return {
                "status": "unavailable",
                "reason": self.replay_unavailable_reason
                or "no-retention mode cannot replay market data",
                "operational_recovery": self._operational_recovery_report(),
            }
        from optionsbeta.execution.real_replay import replay_recorded_real_session

        dest = self.sqlite_path.with_name(self.sqlite_path.stem + "-replay.sqlite")
        return replay_recorded_real_session(
            self.sqlite_path,
            fees=self.fees,
            dest_sqlite=dest,
            load_models=self._load_models,
            paper_submission_enabled=self.paper_submission_enabled,
            pricing=self._pricing if hasattr(self, "_pricing") else self._bound_pricing,
            forecasting=self._forecasting if hasattr(self, "_forecasting") else self._bound_forecasting,
            provenance_mode=self.provenance_mode,
        )

    def _operational_recovery_report(self) -> dict[str, object]:
        loop = self.loop
        if loop is None:
            return {"available": False, "reason": "owner runtime is unavailable"}
        return {
            "available": True,
            "cash": format(loop.runtime.ledger.cash, "f"),
            "settled_cash": format(loop.runtime.ledger.settled_cash, "f"),
            "reserved": format(loop.runtime.ledger.reserved, "f"),
            "open_quantity": loop.runtime.positions.open_quantity(),
            "reconciled": loop.runtime.reconciled,
            "recovery_required": self.recovery_required,
            "entry_invalid": self.entry_invalid,
        }

    def inspect_persisted_material(self) -> dict[str, object]:
        if threading.current_thread() is not self._thread and self._thread is not None and self._thread.is_alive():
            return self.call_on_owner(self.inspect_persisted_material)  # type: ignore[return-value]
        files = []
        market_keys = (
            "bid",
            "ask",
            "candles",
            "option_book",
            "underlying_book",
            "observed_iv",
            "iv_series",
            "premium_series",
            "content_digest",
        )
        unauthorized = []
        if self.capture_dir.exists():
            for path in sorted(self.capture_dir.glob("*.json")):
                body = json.loads(path.read_text(encoding="utf-8"))
                files.append(path.name)
                if not self._persist_market_sidecars():
                    for key in market_keys:
                        if key in body:
                            unauthorized.append(f"{path.name}:{key}")
        journal_market = []
        store = self._store
        if store is not None:
            for item in store.list_events():
                payload = str(item["payload_json"])
                if not self._persist_market_sidecars() and any(
                    f'"{key}"' in payload for key in ("bid", "ask", "candles", "content_digest", "option_book")
                ):
                    journal_market.append(str(item["event_key"]))
        return {
            "capture_files": files,
            "unauthorized_sidecar_fields": unauthorized,
            "unauthorized_journal_market_fields": journal_market,
            "market_replay_available": self._persist_market_sidecars(),
        }


def _held_horizon(runtime, result: PipelineResult) -> int:
    for position in runtime.positions.positions.values():
        if position.quantity > 0 and position.horizon_seconds:
            return int(position.horizon_seconds)
    return int(result.decision.horizon_seconds or 0)


def _position_pair(frame: RealFrame) -> _QuotePair:
    option = frame.option_book
    underlying = frame.underlying_book
    # A post-compute book can be available after the immutable forecast cutoff.
    # The stored quote cutoff covers that observation. The forecast request
    # cutoff on the quote pair and the later forecast request stay unchanged.
    quote_cutoff_ns = max(
        frame.request.cutoff_ns,
        option.available_ns,
        underlying.available_ns,
    )
    stored_option = StoredOptionQuote(
        producer_version="real-owner-v1",
        run_id=frame.request.run_id,
        clock_domain_id=frame.request.clock_domain,
        sequence=frame.request.generation,
        session_date=market_date(frame.request.cutoff_ns).isoformat(),
        symbol=frame.contract.option_symbol,
        instrument_id=frame.contract.instrument_id,
        underlying=frame.contract.underlying,
        right=frame.contract.right,
        strike=frame.contract.strike,
        expiration_ns=frame.contract.expiration_timestamp_ns,
        source_ns=option.source_ns,
        request_ns=option.request_ns,
        receipt_ns=option.receipt_ns,
        available_ns=option.available_ns,
        cutoff_ns=quote_cutoff_ns,
        bid=option.bid,
        ask=option.ask,
        bid_size=option.bid_size,
        ask_size=option.ask_size,
        observation_kind=ObservationKind.REOBSERVATION if option.observation_kind == "http_request" else ObservationKind.SOURCE_CHANGE,
        provenance=Provenance.UNKNOWN,
    )
    stored_under = StoredUnderlyingQuote(
        producer_version="real-owner-v1",
        run_id=frame.request.run_id,
        clock_domain_id=frame.request.clock_domain,
        sequence=frame.request.generation,
        session_date=market_date(frame.request.cutoff_ns).isoformat(),
        symbol=frame.contract.underlying,
        instrument_id=frame.contract.underlying,
        source_ns=underlying.source_ns,
        request_ns=underlying.request_ns,
        receipt_ns=underlying.receipt_ns,
        available_ns=underlying.available_ns,
        cutoff_ns=quote_cutoff_ns,
        bid=underlying.bid,
        ask=underlying.ask,
        bid_size=underlying.bid_size,
        ask_size=underlying.ask_size,
        provenance=Provenance.UNKNOWN,
    )
    return _QuotePair(
        sequence=frame.request.generation,
        option=stored_option,
        underlying=stored_under,
        book=option,
        under_book=underlying,
        cutoff_ns=frame.request.cutoff_ns,
        run_id=frame.request.run_id,
        clock_domain_id=frame.request.clock_domain,
    )
