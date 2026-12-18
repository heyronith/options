"""Gated real collector. Persistence stays default-deny without G1 and session approval."""

from __future__ import annotations

from dataclasses import dataclass

from optionsbeta.activation.authorization import AuthorizationRejected, require_session_authorization
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, Sink


class RealCollectorError(ValueError):
    """Real collector rejected persistence or session scope."""


@dataclass(frozen=True, slots=True)
class RealCollectorGate:
    collection_enabled: bool
    allow_real_market_persistence: bool
    session_max_seconds: int
    authorization_path: str
    fence: RightsFence


def require_real_collection(gate: RealCollectorGate, *, mode: str) -> None:
    if not gate.collection_enabled:
        raise RealCollectorError("collection.enabled remains false until activation ACCEPT and per-session approval")
    if gate.session_max_seconds <= 0:
        raise RealCollectorError("bounded live sessions require a positive authorized duration")
    if not gate.allow_real_market_persistence:
        raise RealCollectorError("real market persistence remains locked")
    try:
        require_session_authorization(gate.authorization_path or None, mode=mode)
    except AuthorizationRejected as exc:
        raise RealCollectorError(str(exc)) from exc
    try:
        gate.fence.allow_persist(
            Provenance.REAL,
            Sink.PARQUET,
            session_date="2026-12-17",
            dataset="option_quotes",
            product="OPRA Real-Time Non-Display",
            feed="OpenAPI REST",
        )
        gate.fence.allow_read(
            Provenance.REAL,
            session_date="2026-12-17",
            dataset="option_quotes",
            product="OPRA Real-Time Non-Display",
            feed="OpenAPI REST",
        )
    except RightsDenied as exc:
        raise RealCollectorError(str(exc)) from exc
