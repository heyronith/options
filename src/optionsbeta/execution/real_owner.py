"""Real-source owner. Reuses accepted FixtureRuntimeOwner admission and OMS mechanisms."""

from __future__ import annotations

import json
import threading
import time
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
from optionsbeta.execution.real_pipeline import (
    RealFrame,
    compute_real_forecast_pricing,
    real_forecasting,
    real_pricing,
    require_real_frame,
    score_real_pipeline,
)
from optionsbeta.execution.real_source import GATED_SOURCE, ObservationSource, REAL_SOURCE, SourceRejected
from optionsbeta.risk.types import ClockSample
from optionsbeta.storage.budgets import StorageBudgets
from optionsbeta.storage.rights import Provenance
from optionsbeta.strategy.costs import VerifiedFeeSchedule
from optionsbeta.strategy.engine import _QuotePair, _forecast_still_clears
from optionsbeta.strategy.exit import forecast_exit_reasons
from optionsbeta.market_data.sessions import market_date
from optionsbeta.storage.records import ObservationKind, StoredOptionQuote, StoredUnderlyingQuote

SOURCE_PUMP_INTERVAL_S = 0.05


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
        self._last_scored_request = None
        self._last_scored_frame: RealFrame | None = None
        self._last_contract_computes: tuple = ()
        self._pending_source_fault: str | None = None

    def start(self, *, timeout_s: float = 10.0) -> None:
        if self.provenance_mode == REAL_SOURCE:
            permissions = evaluate_permissions(retention_mode=self.retention_mode)
            if not genuine_execution_permitted(permissions):
                raise RuntimeError(permissions.limitation)
            if self.retention_mode != RETENTION_NO_MARKET_DATA and not permissions.g1_persistence_unlocked:
                raise RuntimeError("capture mode requires independently accepted G1 evidence")
        super().start(timeout_s=timeout_s)

    def _require_admitted_frame(self, frame: RealFrame) -> RealFrame:
        return require_real_frame(frame, expected_source_kind=self.provenance_mode)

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

    def _score_pipeline(self, computed, **kwargs):
        self._last_contract_computes = getattr(computed, "contract_computes", ()) or ()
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
                    "instrument_id": item.contract.instrument_id,
                    "option_book": item.option_book.model_dump(mode="json"),
                    "observed_iv": None if item.observed_iv is None else format(item.observed_iv, "f"),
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

    def _after_score(self, result: PipelineResult, *, clock: ClockSample, superseded: bool) -> None:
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
        if complete:
            publication = max(result.forecast_published_utc_ns, result.pricing_published_utc_ns)
            if scored_request.cutoff_ns <= publication <= clock.utc_ns:
                if result.decision.kind.value == "RESEARCH_PAPER_CANDIDATE" or runtime.positions.open_quantity() <= 0:
                    self._entry_score = {
                        "request": scored_request,
                        "forecasts": result.forecasts,
                        "pricing_batch": result.pricing_batch,
                        "contract": result.contract,
                        "forecast_published_utc_ns": result.forecast_published_utc_ns,
                        "pricing_published_utc_ns": result.pricing_published_utc_ns,
                        "horizon": int(result.decision.horizon_seconds or 0),
                    }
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
        pair = _position_pair(held_frame)
        research_contract = entry["contract"]
        if getattr(research_contract, "instrument_id", None) != held_id:
            research_contract = result.contract if result.contract.instrument_id == held_id else research_contract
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
        )
        if still_clears is None:
            runtime.forecast_exit_evidence = "missing_later_complete_batch"
            return
        runtime.forecast_exit_evidence = "evaluated_later_complete_batch"
        if forecast_exit_reasons(still_clears=still_clears):
            book = held_frame.option_book if held_frame.contract.instrument_id == held_id else loop.last_book
            runtime.manage_exits(
                instrument_id=held_id,
                book=book,
                clock=clock,
                emergency=False,
                risk_breached=False,
                forecast_still_clears=still_clears,
            )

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
        try:
            from optionsbeta.activation.authorization import AuthorizationRejected, parse_session_authorization
            from optionsbeta.activation.authorization import authorization_path_from_env

            if self.provenance_mode == REAL_SOURCE:
                parse_session_authorization(authorization_path_from_env() or None)
        except AuthorizationRejected as exc:
            reasons.append(str(exc))
        _ = entry
        return tuple(reasons)

    def _pump_source(self) -> None:
        while not self._pump_stop.is_set() and not self._stop.is_set():
            source = self.source
            if source is None:
                return
            try:
                if self.provenance_mode == REAL_SOURCE:
                    from optionsbeta.activation.authorization import AuthorizationRejected, parse_session_authorization
                    from optionsbeta.activation.authorization import authorization_path_from_env

                    parse_session_authorization(authorization_path_from_env() or None)
                    if hasattr(source, "require_authorized_session"):
                        source.require_authorized_session()
                if hasattr(source, "held_instrument_id") and self.loop is not None:
                    held = None
                    for instrument_id, position in self.loop.runtime.positions.positions.items():
                        if position.quantity > 0:
                            held = instrument_id
                            break
                    source.held_instrument_id = held
                if not source.connected():
                    self._signal_source_fault("market source is disconnected")
                    return
                clock = self.sample_clock()
                frame = source.sample(now_ns=clock.utc_ns, now_mono_ns=clock.mono_ns)
                if frame is not None:
                    self.source_disconnected = False
                    # Admit held/cycle quotes first; submit the decision-cycle frame once.
                    if frame.cycle_candidates:
                        for candidate in frame.cycle_candidates:
                            self.admit_quote(candidate)
                    if not self.admit_quote(frame):
                        self._signal_source_fault("source pump quote overflow")
                    else:
                        self.submit_frame(frame)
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
        cutoff_ns=frame.request.cutoff_ns,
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
        cutoff_ns=frame.request.cutoff_ns,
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
