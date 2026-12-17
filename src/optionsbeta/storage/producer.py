"""Trusted-synthetic producer: content-bound seals registered in durable catalog."""

from __future__ import annotations

from typing import Any, Mapping

from optionsbeta.storage.pending import PendingCapture
from optionsbeta.storage.records import (
    FrameKind,
    ObservationKind,
    StoredCandle,
    StoredDecisionFrame,
    StoredOptionQuote,
    StoredRecord,
    StoredUnderlyingQuote,
)
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, content_seal

PRODUCER_VERSION = "phase3-synthetic-1"


def _base_payload(**fields: object) -> dict[str, object]:
    return {key: value for key, value in fields.items() if key != "trust_token"}


class TrustedSyntheticProducer:
    """Only seals/registers trusted-synthetic origin payloads."""

    def __init__(self, fence: RightsFence) -> None:
        self._fence = fence

    def _seal_and_register(self, payload: Mapping[str, object], *, persist_catalog: bool = False) -> str:
        provenance = payload.get("provenance")
        if provenance != Provenance.TRUSTED_SYNTHETIC.value:
            raise RightsDenied("seal_and_register only accepts trusted_synthetic provenance")
        seal = content_seal(payload)
        self._fence.catalog.register(seal, persist=persist_catalog)
        return seal

    def seal_and_register(self, payload: Mapping[str, object], *, persist_catalog: bool = True) -> str:
        """Public entry is closed — use typed helpers or materialize(PendingCapture)."""
        raise RightsDenied(
            "arbitrary seal_and_register closed; use TrustedSyntheticProducer "
            "underlying/option/candle/decision_frame or materialize(authorized PendingCapture)"
        )

    def materialize(self, capture: PendingCapture, *, persist_catalog: bool = True) -> StoredRecord:
        """Worker-side: seal capture material and build a stored record."""
        from optionsbeta.storage.pending import _AUTHORIZED_ORIGINS

        if capture.origin not in _AUTHORIZED_ORIGINS:
            raise RightsDenied("unauthorized capture origin for materialize")
        if capture.material.get("provenance") != Provenance.TRUSTED_SYNTHETIC.value:
            raise RightsDenied("pending capture is not trusted_synthetic")
        if capture.material.get("dataset") != capture.dataset:
            raise ValueError("capture dataset mismatch")
        if capture.material.get("source_authority") != capture.origin.name:
            raise RightsDenied("capture source_authority does not match origin token")
        # Authority is a construction gate only — not part of durable row seal material.
        material = {key: value for key, value in dict(capture.material).items() if key != "source_authority"}
        seal = self._seal_and_register(material, persist_catalog=persist_catalog)
        return _record_from_material(material, seal)

    def underlying(
        self,
        *,
        sequence: int,
        available_ns: int,
        run_id: str = "synth-run",
        clock_domain_id: str = "synth-domain",
        symbol: str = "SIM",
        observation_kind: ObservationKind = ObservationKind.SOURCE_CHANGE,
        mono_delta_ns: int | None = 0,
        bid: str = "1.00",
        ask: str = "1.05",
        source_ns: int | None = None,
        request_ns: int | None = None,
        receipt_ns: int | None = None,
        cutoff_ns: int | None = None,
        stream_generation: int | None = 1,
        state_generation: int | None = 1,
        polling_revision: int | None = 0,
        gap_id: str | None = None,
        bid_size: int | None = 1,
        ask_size: int | None = 1,
        instrument_id: str | None = None,
        session_date: str = "2026-12-15",
    ) -> StoredUnderlyingQuote:
        receipt = receipt_ns if receipt_ns is not None else available_ns - 10
        request = request_ns if request_ns is not None else receipt - 5
        source = source_ns if source_ns is not None else available_ns - 50
        cutoff = cutoff_ns if cutoff_ns is not None else available_ns
        instrument = instrument_id if instrument_id is not None else symbol
        material = _base_payload(
            schema_version=1,
            producer_version=PRODUCER_VERSION,
            dataset="underlying_quotes",
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date=session_date,
            symbol=symbol,
            instrument_id=instrument,
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=cutoff,
            provider_as_of_ns=None,
            stream_generation=stream_generation,
            state_generation=state_generation,
            polling_revision=polling_revision,
            bid=bid,
            ask=ask,
            bid_size=bid_size,
            ask_size=ask_size,
            observation_kind=observation_kind.value,
            provenance=Provenance.TRUSTED_SYNTHETIC.value,
            mono_delta_ns=mono_delta_ns,
            gap_id=gap_id,
        )
        seal = self._seal_and_register(material)
        return StoredUnderlyingQuote(
            producer_version=PRODUCER_VERSION,
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date=session_date,
            symbol=symbol,
            instrument_id=instrument,
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=cutoff,
            provider_as_of_ns=None,
            stream_generation=stream_generation,
            state_generation=state_generation,
            polling_revision=polling_revision,
            bid=bid,
            ask=ask,
            bid_size=bid_size,
            ask_size=ask_size,
            observation_kind=observation_kind,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=seal,
            mono_delta_ns=mono_delta_ns,
            gap_id=gap_id,
        )

    def option(
        self,
        *,
        sequence: int,
        available_ns: int,
        run_id: str = "synth-run",
        clock_domain_id: str = "synth-domain",
        symbol: str = "SIM-OPT",
        underlying: str = "SIM",
        observation_kind: ObservationKind = ObservationKind.SOURCE_CHANGE,
        mono_delta_ns: int | None = 0,
        gap_id: str | None = None,
        bid: str = "1.00",
        ask: str = "1.10",
        bid_size: int = 5,
        ask_size: int = 5,
        source_ns: int | None = None,
        request_ns: int | None = None,
        receipt_ns: int | None = None,
        cutoff_ns: int | None = None,
        right: str = "CALL",
        strike: str = "100",
        expiration_ns: int | None = None,
        session_date: str = "2026-12-15",
        implied_volatility: str | None = None,
        delta: str | None = None,
        gamma: str | None = None,
        theta: str | None = None,
        vega: str | None = None,
        rho: str | None = None,
    ) -> StoredOptionQuote:
        receipt = receipt_ns if receipt_ns is not None else available_ns - 10
        request = request_ns if request_ns is not None else receipt - 5
        source = source_ns if source_ns is not None else available_ns - 50
        cutoff = cutoff_ns if cutoff_ns is not None else available_ns
        expiry = expiration_ns if expiration_ns is not None else max(source + 86_400_000_000_000, 1_800_000_000_000_000_000)
        schema_version = 2 if any(
            item is not None for item in (implied_volatility, delta, gamma, theta, vega, rho)
        ) else 1
        material = _base_payload(
            schema_version=schema_version,
            producer_version=PRODUCER_VERSION,
            dataset="option_quotes",
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date=session_date,
            symbol=symbol,
            instrument_id=symbol,
            underlying=underlying,
            right=right,
            strike=strike,
            expiration_ns=expiry,
            contract_multiplier=100,
            exercise_style="AMERICAN",
            settlement_type="PHYSICAL",
            terms_effective_ns=source,
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=cutoff,
            provider_as_of_ns=None,
            stream_generation=1,
            state_generation=1,
            polling_revision=0,
            bid=bid,
            ask=ask,
            bid_size=bid_size,
            ask_size=ask_size,
            observation_kind=observation_kind.value,
            provenance=Provenance.TRUSTED_SYNTHETIC.value,
            mono_delta_ns=mono_delta_ns,
            gap_id=gap_id,
        )
        if schema_version >= 2:
            material.update(
                {
                    "implied_volatility": implied_volatility,
                    "delta": delta,
                    "gamma": gamma,
                    "theta": theta,
                    "vega": vega,
                    "rho": rho,
                    "volume": None,
                    "open_interest": None,
                    "last": None,
                    "last_trade_ns": None,
                }
            )
        seal = self._seal_and_register(material)
        return StoredOptionQuote(
            schema_version=schema_version,
            producer_version=PRODUCER_VERSION,
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date=session_date,
            symbol=symbol,
            instrument_id=symbol,
            underlying=underlying,
            right=right,
            strike=strike,
            expiration_ns=expiry,
            contract_multiplier=100,
            exercise_style="AMERICAN",
            settlement_type="PHYSICAL",
            terms_effective_ns=source,
            source_ns=source,
            request_ns=request,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=cutoff,
            provider_as_of_ns=None,
            stream_generation=1,
            state_generation=1,
            polling_revision=0,
            bid=bid,
            ask=ask,
            bid_size=bid_size,
            ask_size=ask_size,
            observation_kind=observation_kind,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=seal,
            mono_delta_ns=mono_delta_ns,
            gap_id=gap_id,
            implied_volatility=implied_volatility,
            delta=delta,
            gamma=gamma,
            theta=theta,
            vega=vega,
            rho=rho,
        )

    def candle(
        self,
        *,
        sequence: int,
        available_ns: int,
        start_ns: int,
        end_ns: int,
        run_id: str = "synth-run",
        clock_domain_id: str = "synth-domain",
        symbol: str = "SIM",
        revision: int = 0,
        gap_id: str | None = None,
    ) -> StoredCandle:
        if available_ns < end_ns:
            raise ValueError("candle available_ns must be >= end_ns")
        receipt = available_ns - 10
        material = _base_payload(
            schema_version=1,
            producer_version=PRODUCER_VERSION,
            dataset="candles",
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date="2026-12-15",
            symbol=symbol,
            instrument_id=symbol,
            start_ns=start_ns,
            end_ns=end_ns,
            open="1.00",
            high="1.10",
            low="0.90",
            close="1.05",
            volume="10",
            revision=revision,
            availability_ns=available_ns,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=available_ns,
            provider_as_of_ns=None,
            observation_kind=ObservationKind.CANDLE.value,
            provenance=Provenance.TRUSTED_SYNTHETIC.value,
            gap_id=gap_id,
        )
        seal = self._seal_and_register(material)
        return StoredCandle(
            producer_version=PRODUCER_VERSION,
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date="2026-12-15",
            symbol=symbol,
            instrument_id=symbol,
            start_ns=start_ns,
            end_ns=end_ns,
            open="1.00",
            high="1.10",
            low="0.90",
            close="1.05",
            volume="10",
            revision=revision,
            availability_ns=available_ns,
            receipt_ns=receipt,
            available_ns=available_ns,
            cutoff_ns=available_ns,
            provider_as_of_ns=None,
            observation_kind=ObservationKind.CANDLE,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=seal,
            gap_id=gap_id,
        )

    def decision_frame(
        self,
        *,
        sequence: int,
        cutoff_ns: int,
        mono_ns: int,
        frame_kind: FrameKind = FrameKind.NO_PAIR,
        clock_ok: bool = True,
        run_id: str = "synth-run",
        clock_domain_id: str = "synth-domain",
        expected_json: str = "[]",
        admitted_json: str = "[]",
        missing_json: str = "[]",
        candle_refs_json: str = "[]",
        lost_before_json: str = "[]",
        storage_loss_json: str = "[]",
        attempted_so_far: int = 0,
        run_closed: bool = False,
        stream_generation: int | None = None,
        state_generation: int | None = None,
        gap_id: str | None = None,
        session_date: str = "2026-12-15",
    ) -> StoredDecisionFrame:
        material = _base_payload(
            schema_version=1,
            producer_version=PRODUCER_VERSION,
            dataset="decision_frames",
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date=session_date,
            symbol="__frame__",
            instrument_id=f"frame-{sequence}",
            frame_kind=frame_kind.value,
            cutoff_ns=cutoff_ns,
            mono_ns=mono_ns,
            clock_ok=clock_ok,
            receipt_ns=cutoff_ns,
            available_ns=cutoff_ns,
            stream_generation=stream_generation,
            state_generation=state_generation,
            gap_id=gap_id,
            expected_json=expected_json,
            admitted_json=admitted_json,
            missing_json=missing_json,
            candle_refs_json=candle_refs_json,
            lost_before_json=lost_before_json,
            storage_loss_json=storage_loss_json,
            attempted_so_far=attempted_so_far,
            run_closed=run_closed,
            observation_kind=ObservationKind.DECISION_FRAME.value,
            provenance=Provenance.TRUSTED_SYNTHETIC.value,
        )
        seal = self._seal_and_register(material)
        return StoredDecisionFrame(
            producer_version=PRODUCER_VERSION,
            run_id=run_id,
            clock_domain_id=clock_domain_id,
            sequence=sequence,
            session_date=session_date,
            symbol="__frame__",
            instrument_id=f"frame-{sequence}",
            frame_kind=frame_kind,
            cutoff_ns=cutoff_ns,
            mono_ns=mono_ns,
            clock_ok=clock_ok,
            receipt_ns=cutoff_ns,
            available_ns=cutoff_ns,
            stream_generation=stream_generation,
            state_generation=state_generation,
            gap_id=gap_id,
            expected_json=expected_json,
            admitted_json=admitted_json,
            missing_json=missing_json,
            candle_refs_json=candle_refs_json,
            lost_before_json=lost_before_json,
            storage_loss_json=storage_loss_json,
            attempted_so_far=attempted_so_far,
            run_closed=run_closed,
            observation_kind=ObservationKind.DECISION_FRAME,
            provenance=Provenance.TRUSTED_SYNTHETIC,
            trust_token=seal,
        )


def _record_from_material(material: dict[str, Any], seal: str) -> StoredRecord:
    dataset = str(material["dataset"])
    if dataset == "decision_frames":
        return StoredDecisionFrame(
            schema_version=int(material["schema_version"]),
            producer_version=str(material["producer_version"]),
            dataset=dataset,
            run_id=str(material["run_id"]),
            clock_domain_id=str(material["clock_domain_id"]),
            sequence=int(material["sequence"]),
            session_date=str(material["session_date"]),
            symbol=str(material["symbol"]),
            instrument_id=str(material["instrument_id"]),
            frame_kind=FrameKind(str(material["frame_kind"])),
            cutoff_ns=int(material["cutoff_ns"]),
            mono_ns=int(material["mono_ns"]),
            clock_ok=bool(material["clock_ok"]),
            receipt_ns=int(material["receipt_ns"]),
            available_ns=int(material["available_ns"]),
            stream_generation=material.get("stream_generation"),
            state_generation=material.get("state_generation"),
            gap_id=material.get("gap_id"),
            expected_json=str(material["expected_json"]),
            admitted_json=str(material["admitted_json"]),
            missing_json=str(material["missing_json"]),
            candle_refs_json=str(material["candle_refs_json"]),
            lost_before_json=str(material.get("lost_before_json", "[]")),
            storage_loss_json=str(material.get("storage_loss_json", "[]")),
            attempted_so_far=int(material.get("attempted_so_far", 0)),
            run_closed=bool(material.get("run_closed", False)),
            observation_kind=ObservationKind.DECISION_FRAME,
            provenance=Provenance(str(material.get("provenance", Provenance.TRUSTED_SYNTHETIC.value))),
            trust_token=seal if material.get("provenance") != Provenance.REAL.value else None,
        )
    if dataset == "candles":
        return StoredCandle(
            schema_version=int(material["schema_version"]),
            producer_version=str(material["producer_version"]),
            dataset=dataset,
            run_id=str(material["run_id"]),
            clock_domain_id=str(material["clock_domain_id"]),
            sequence=int(material["sequence"]),
            session_date=str(material["session_date"]),
            symbol=str(material["symbol"]),
            instrument_id=str(material["instrument_id"]),
            start_ns=int(material["start_ns"]),
            end_ns=int(material["end_ns"]),
            open=material["open"],
            high=material["high"],
            low=material["low"],
            close=material["close"],
            volume=material["volume"],
            revision=int(material["revision"]),
            availability_ns=int(material["availability_ns"]),
            receipt_ns=int(material["receipt_ns"]),
            available_ns=int(material["available_ns"]),
            cutoff_ns=int(material["cutoff_ns"]),
            provider_as_of_ns=material.get("provider_as_of_ns"),
            observation_kind=ObservationKind(str(material["observation_kind"])),
            provenance=Provenance(str(material.get("provenance", Provenance.TRUSTED_SYNTHETIC.value))),
            trust_token=seal if material.get("provenance") != Provenance.REAL.value else None,
            gap_id=material.get("gap_id"),
        )
    if dataset == "option_quotes":
        return StoredOptionQuote(
            schema_version=int(material["schema_version"]),
            producer_version=str(material["producer_version"]),
            dataset=dataset,
            run_id=str(material["run_id"]),
            clock_domain_id=str(material["clock_domain_id"]),
            sequence=int(material["sequence"]),
            session_date=str(material["session_date"]),
            symbol=str(material["symbol"]),
            instrument_id=str(material["instrument_id"]),
            underlying=str(material["underlying"]),
            right=material["right"],
            strike=material["strike"],
            expiration_ns=int(material["expiration_ns"]),
            contract_multiplier=material.get("contract_multiplier"),
            exercise_style=material.get("exercise_style"),
            settlement_type=material.get("settlement_type"),
            terms_effective_ns=material.get("terms_effective_ns"),
            source_ns=int(material["source_ns"]),
            request_ns=material.get("request_ns"),
            receipt_ns=int(material["receipt_ns"]),
            available_ns=int(material["available_ns"]),
            cutoff_ns=int(material["cutoff_ns"]),
            provider_as_of_ns=material.get("provider_as_of_ns"),
            stream_generation=material.get("stream_generation"),
            state_generation=material.get("state_generation"),
            polling_revision=material.get("polling_revision"),
            bid=material.get("bid"),
            ask=material.get("ask"),
            bid_size=material.get("bid_size"),
            ask_size=material.get("ask_size"),
            observation_kind=ObservationKind(str(material["observation_kind"])),
            provenance=Provenance(str(material.get("provenance", Provenance.TRUSTED_SYNTHETIC.value))),
            trust_token=seal if material.get("provenance") != Provenance.REAL.value else None,
            mono_delta_ns=material.get("mono_delta_ns"),
            gap_id=material.get("gap_id"),
            implied_volatility=material.get("implied_volatility") if int(material["schema_version"]) >= 2 else None,
            delta=material.get("delta") if int(material["schema_version"]) >= 2 else None,
            gamma=material.get("gamma") if int(material["schema_version"]) >= 2 else None,
            theta=material.get("theta") if int(material["schema_version"]) >= 2 else None,
            vega=material.get("vega") if int(material["schema_version"]) >= 2 else None,
            rho=material.get("rho") if int(material["schema_version"]) >= 2 else None,
        )
    return StoredUnderlyingQuote(
        schema_version=int(material["schema_version"]),
        producer_version=str(material["producer_version"]),
        dataset=dataset,
        run_id=str(material["run_id"]),
        clock_domain_id=str(material["clock_domain_id"]),
        sequence=int(material["sequence"]),
        session_date=str(material["session_date"]),
        symbol=str(material["symbol"]),
        instrument_id=str(material["instrument_id"]),
        source_ns=int(material["source_ns"]),
        request_ns=material.get("request_ns"),
        receipt_ns=int(material["receipt_ns"]),
        available_ns=int(material["available_ns"]),
        cutoff_ns=int(material["cutoff_ns"]),
        provider_as_of_ns=material.get("provider_as_of_ns"),
        stream_generation=material.get("stream_generation"),
        state_generation=material.get("state_generation"),
        polling_revision=material.get("polling_revision"),
        bid=material.get("bid"),
        ask=material.get("ask"),
        bid_size=material.get("bid_size"),
        ask_size=material.get("ask_size"),
        observation_kind=ObservationKind(str(material["observation_kind"])),
            provenance=Provenance(str(material.get("provenance", Provenance.TRUSTED_SYNTHETIC.value))),
            trust_token=seal if material.get("provenance") != Provenance.REAL.value else None,
            mono_delta_ns=material.get("mono_delta_ns"),
            gap_id=material.get("gap_id"),
        )
