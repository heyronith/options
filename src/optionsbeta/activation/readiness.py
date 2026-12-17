"""One readiness packet. First paper session stays NO-GO until later gates pass."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from optionsbeta.activation.authorization import (
    AuthorizationRejected,
    authorization_path_from_env,
    parse_session_authorization,
)
from optionsbeta.activation.inputs import InputsRejected, inputs_path_from_env, load_verified_inputs
from optionsbeta.activation.scope import ScopeRejected, dated_scope_valid, load_frozen_shortlist, require_dated_scope
from optionsbeta.config import load_config
from optionsbeta.storage.evidence import REQUIRED_FIELDS
from optionsbeta.storage.rights import RightsDenied


G1_MISSING_FIELDS = (
    "owner-supplied outside-git evidence file path",
    "scope",
    "products",
    "feeds",
    "source",
    "retention",
    "derived_use",
    "sinks",
    "effective_utc",
    "expires_utc or until_revoked",
    "review_by_utc",
    "revocation",
    "source_docs",
    "fail_closed",
)


@dataclass(frozen=True, slots=True)
class ReadinessPacket:
    go: bool
    status: str
    blockers: tuple[str, ...]
    missing_g1_fields: tuple[str, ...]
    commands: dict[str, str]
    financial_limits: dict[str, object]
    scope: dict[str, object]

    def dump(self) -> dict[str, object]:
        return {
            "go": self.go,
            "status": self.status,
            "blockers": list(self.blockers),
            "missing_g1_fields": list(self.missing_g1_fields),
            "commands": self.commands,
            "financial_limits": self.financial_limits,
            "scope": self.scope,
        }


def _g1_status(evidence_path: str) -> tuple[bool, tuple[str, ...], str | None]:
    if not evidence_path:
        return False, G1_MISSING_FIELDS, "G1 evidence path is unconfigured"
    try:
        from optionsbeta.storage.evidence import parse_rights_evidence

        parse_rights_evidence(evidence_path, expected_scope="local_research_opra_nondisplay_no_redistrib")
    except RightsDenied as exc:
        return False, G1_MISSING_FIELDS, str(exc)
    return True, (), None


def build_readiness_packet(
    *,
    config_path: str = "config/system.yaml",
    now_ns: int | None = None,
    git_head: str | None = None,
) -> ReadinessPacket:
    config = load_config(config_path)
    now = now_ns if now_ns is not None else int(datetime.now(timezone.utc).timestamp() * 1_000_000_000)
    blockers: list[str] = []
    if not dated_scope_valid(now_ns=now):
        blockers.append("dated AAPL monthly scope is expired or changed; G5 review required")
    g1_path = config.storage.rights_evidence_path or os.environ.get("OPTIONSBETA_G1_EVIDENCE_PATH", "").strip()
    g1_ok, missing_g1, g1_reason = _g1_status(g1_path)
    if not g1_ok:
        blockers.append(g1_reason or "G1 evidence is unrecorded")
    shortlist_path = os.environ.get("OPTIONSBETA_SHORTLIST_PATH", "").strip()
    shortlist = load_frozen_shortlist(shortlist_path)
    try:
        scope = require_dated_scope(now_ns=now, shortlist=shortlist)
        if not scope.frozen:
            blockers.append("dated AAPL five-contract shortlist is not frozen")
    except ScopeRejected as exc:
        blockers.append(str(exc))
        scope = None
    try:
        load_verified_inputs(inputs_path_from_env() or None)
    except InputsRejected as exc:
        blockers.append(str(exc))
    auth_path = authorization_path_from_env()
    try:
        parse_session_authorization(auth_path or None)
    except AuthorizationRejected as exc:
        blockers.append(str(exc))
    if config.execution.order_submission_enabled or config.execution.live_trading_enabled:
        blockers.append("live or broker order submission must remain disabled")
    if config.storage.r2.enabled:
        blockers.append("R2 must remain disabled")
    if config.storage.allow_real_market_persistence:
        blockers.append("committed real persistence must remain off until evidence unlock")
    blockers.append("independent activation review is not complete")
    blockers.append("explicit dated owner authorization for the first paper session is missing")
    blockers.append("authenticated read-only preflight has not been authorized or executed")
    unique = tuple(dict.fromkeys(blockers))
    commands = {
        "readiness": "uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator readiness",
        "dashboard": "uv run --locked --extra dashboard python -m optionsbeta.operator dashboard",
        "warmup": "uv run --locked --extra storage --extra forecast --extra pricing python -m optionsbeta.operator warmup",
        "preflight": "uv run --locked --extra storage --extra forecast --extra pricing python -m optionsbeta.operator preflight --authorize-read-only",
        "paper": "uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator paper",
        "stop": "uv run --locked --extra dashboard python -m optionsbeta.operator stop",
        "emergency": "uv run --locked --extra dashboard python -m optionsbeta.operator emergency",
        "recover": "uv run --locked --extra storage python -m optionsbeta.operator recover",
        "report": "uv run --locked --extra storage python -m optionsbeta.operator report",
        "fixture_dashboard": "uv run --locked --extra dashboard python -m optionsbeta.dashboard",
    }
    return ReadinessPacket(
        go=False,
        status="NO-GO",
        blockers=unique,
        missing_g1_fields=() if g1_ok else missing_g1,
        commands=commands,
        financial_limits={
            "allocated_capital": format(config.session.allocated_capital, "f"),
            "max_risk_per_trade": format(config.session.max_risk_per_trade, "f"),
            "max_daily_loss": format(config.session.max_daily_loss, "f"),
            "max_open_positions": config.risk.max_open_positions,
            "allow_leverage": config.risk.allow_leverage,
            "allow_short_options": config.universe.allow_short_options,
            "allow_overnight": config.universe.allow_overnight,
            "paper_submission_enabled": config.execution.paper_submission_enabled,
            "order_submission_enabled": config.execution.order_submission_enabled,
            "live_trading_enabled": config.execution.live_trading_enabled,
        },
        scope={
            "scope_id": "dated_aapl_monthly_20261218",
            "expiry": "2026-12-18",
            "shortlist_frozen": bool(scope and scope.frozen),
            "shortlist_count": 0 if scope is None else len(scope.shortlist),
            "git_head": git_head,
            "g1_required_fields": list(REQUIRED_FIELDS),
        },
    )


def write_readiness_packet(packet: ReadinessPacket, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(packet.dump(), indent=2, sort_keys=True) + "\n", encoding="utf-8")
