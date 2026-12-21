"""Dynamic readiness from exact SHA, scope, config, session, evidence, and preflight."""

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
from optionsbeta.activation.discovery import next_dated_monthly_procedure
from optionsbeta.activation.inputs import InputsRejected, inputs_path_from_env, load_verified_inputs
from optionsbeta.activation.full_preflight import file_content_digest
from optionsbeta.activation.retention import (
    RETENTION_NO_MARKET_DATA,
    RETENTION_PERSISTENT,
    RetentionRejected,
    attestation_path_from_env,
    evaluate_permissions,
    genuine_execution_permitted,
    retention_mode_from_env,
)
from optionsbeta.activation.review import (
    ReviewRejected,
    content_digest,
    current_git_head,
    git_tree_clean,
    parse_activation_review,
    parse_preflight_report,
    preflight_path_from_env,
    review_path_from_env,
)
from optionsbeta.activation.scope import (
    DATED_SCOPE_ID,
    MAX_MONITORED_CONTRACTS,
    MIN_READY_FOR_ENTRY,
    RULE_SCOPE_ID,
    ScopeRejected,
    eligible_expiry_window,
    load_frozen_shortlist,
    require_rule_scope,
    rule_scope_valid,
)
from optionsbeta.config import load_config
from optionsbeta.market_data.sessions import market_date
from optionsbeta.market_data.webull_contracts import RULE_REVISION
from optionsbeta.storage.rights import RightsDenied
from optionsbeta.strategy.fills import CLOCK_LEAD_NS


@dataclass(frozen=True, slots=True)
class ReadinessPacket:
    go: bool
    status: str
    blockers: tuple[str, ...]
    engineering: dict[str, object]
    verified: dict[str, object]
    prohibited: tuple[str, ...]
    commands: dict[str, str]
    financial_limits: dict[str, object]
    scope: dict[str, object]
    retention: dict[str, object]

    def dump(self) -> dict[str, object]:
        return {
            "go": self.go,
            "status": self.status,
            "blockers": list(self.blockers),
            "engineering": self.engineering,
            "verified": self.verified,
            "prohibited": list(self.prohibited),
            "commands": self.commands,
            "financial_limits": self.financial_limits,
            "scope": self.scope,
            "retention": self.retention,
        }


def _g1_ok(evidence_path: str) -> tuple[bool, str | None]:
    if not evidence_path:
        return False, None
    try:
        from optionsbeta.storage.evidence import parse_rights_evidence

        parse_rights_evidence(evidence_path, expected_scope="local_research_opra_nondisplay_no_redistrib")
    except RightsDenied as exc:
        return False, str(exc)
    return True, None


def build_readiness_packet(
    *,
    config_path: str = "config/system.yaml",
    now_ns: int | None = None,
    git_head: str | None = None,
) -> ReadinessPacket:
    config = load_config(config_path)
    now = now_ns if now_ns is not None else int(datetime.now(timezone.utc).timestamp() * 1_000_000_000)
    head = git_head if git_head is not None else current_git_head()
    blockers: list[str] = []
    verified: dict[str, object] = {"git_head": head}
    if not rule_scope_valid(now_ns=now):
        blockers.append("AAPL rule scope is outside a regular session; G5 review required")
    else:
        verified["rule_scope"] = RULE_SCOPE_ID
        verified["dated_scope"] = DATED_SCOPE_ID
        verified["rule_revision"] = RULE_REVISION
    try:
        retention_mode = retention_mode_from_env()
    except RetentionRejected as exc:
        retention_mode = RETENTION_NO_MARKET_DATA
        blockers.append(str(exc))
    g1_path = config.storage.rights_evidence_path or os.environ.get("OPTIONSBETA_G1_EVIDENCE_PATH", "").strip()
    g1_ok, g1_reason = _g1_ok(g1_path)
    if retention_mode == RETENTION_PERSISTENT:
        if not g1_ok:
            blockers.append(g1_reason or "persistent collection requires independently accepted G1 evidence")
        else:
            verified["g1_persistence"] = True
    try:
        permissions = evaluate_permissions(retention_mode=retention_mode, g1_ok=g1_ok)
    except RetentionRejected as exc:
        blockers.append(str(exc))
        permissions = evaluate_permissions(
            retention_mode=RETENTION_NO_MARKET_DATA,
            g1_ok=g1_ok,
            attestation_path="",
        )
    if permissions.attestation is not None:
        verified["owner_attestation"] = {
            "recorded_as": permissions.attestation.recorded_as,
            "policy_amendment": permissions.attestation.policy_amendment,
            "authorization_basis": permissions.attestation.authorization_basis,
            "path_present": True,
            "independent_verification": False,
            "g1_evidence": False,
        }
    if not genuine_execution_permitted(permissions):
        blockers.append(permissions.limitation)
    shortlist_path = os.environ.get("OPTIONSBETA_SHORTLIST_PATH", "").strip()
    shortlist = load_frozen_shortlist(shortlist_path)
    scope = None
    try:
        scope = require_rule_scope(now_ns=now, shortlist=shortlist)
        if (
            not scope.frozen
            or len(shortlist) < MIN_READY_FOR_ENTRY
            or len(shortlist) > MAX_MONITORED_CONTRACTS
        ):
            blockers.append(
                f"AAPL monitored membership of {MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS} is not frozen"
            )
        else:
            verified["shortlist_frozen"] = True
            verified["membership_count"] = len(shortlist)
    except ScopeRejected as exc:
        blockers.append(str(exc))
    try:
        inputs = load_verified_inputs(inputs_path_from_env() or None)
        verified["fee_version"] = inputs.fees.version
        verified["rate_assumption_version"] = inputs.pricing.rate_assumption_version
        verified["dividend_assumption_version"] = inputs.pricing.dividend_assumption_version
    except InputsRejected as exc:
        blockers.append(str(exc))
        inputs = None
    paper_auth = None
    try:
        paper_auth = parse_session_authorization(authorization_path_from_env() or None)
        if paper_auth.mode != "paper_session":
            blockers.append("session authorization mode does not match the requested paper session")
        else:
            verified["paper_session_authorization"] = paper_auth.session_id
    except AuthorizationRejected as exc:
        blockers.append(str(exc))
    if config.execution.order_submission_enabled or config.execution.live_trading_enabled:
        blockers.append("live or broker order submission must remain disabled")
    if config.storage.r2.enabled:
        blockers.append("R2 must remain disabled")
    if config.storage.allow_real_market_persistence:
        blockers.append("committed real persistence must remain off until evidence unlock")
    try:
        review = parse_activation_review(review_path_from_env() or None, git_head=head)
        verified["activation_review"] = {"status": review.status, "reviewer": review.reviewer, "git_head": review.git_head}
    except ReviewRejected as exc:
        blockers.append(str(exc))
    try:
        preflight = parse_preflight_report(
            preflight_path_from_env() or None,
            git_head=head,
            scope=DATED_SCOPE_ID,
        )
        current_shortlist_digest = content_digest({"shortlist": list(shortlist)})
        current_inputs_digest = file_content_digest(inputs_path_from_env() or None)
        current_attestation_digest = file_content_digest(attestation_path_from_env() or None)
        current_config_digest = content_digest(config.model_dump(mode="json"))
        tree_clean_now = git_tree_clean()
        if preflight.shortlist_digest != current_shortlist_digest:
            blockers.append("preflight shortlist digest does not match the current frozen shortlist")
        if preflight.inputs_digest != current_inputs_digest:
            blockers.append("preflight inputs digest does not match current verified inputs content")
        if preflight.attestation_digest != current_attestation_digest:
            blockers.append("preflight attestation digest does not match current owner attestation content")
        if preflight.config_digest != current_config_digest:
            blockers.append("preflight config digest does not match current system config")
        if not tree_clean_now:
            blockers.append("git tree is not clean; digest-bound readiness requires a clean SHA")
        if not preflight.load_ok or not preflight.health_ok:
            blockers.append("preflight load/health flags are not success")
        if not current_inputs_digest:
            blockers.append("current verified inputs are unavailable for preflight digest binding")
        executed_ns = int(preflight.executed_utc.timestamp() * 1_000_000_000)
        today = market_date(now).isoformat()
        if preflight.session_date != today:
            blockers.append("preflight success artifact is from a different market session (stale)")
        if executed_ns > now + CLOCK_LEAD_NS:
            blockers.append("preflight execution time is ahead of the readiness clock")
        window = eligible_expiry_window(now_ns=now)
        try:
            from datetime import date as _date

            reported_horizon = _date.fromisoformat(preflight.expiry)
        except ValueError:
            reported_horizon = None
        if reported_horizon is None or reported_horizon != window[1]:
            blockers.append("preflight expiry horizon does not match the reviewed 0–14 DTE rule window end")
        if paper_auth is not None:
            if paper_auth.scope != preflight.scope:
                blockers.append("paper session authorization scope does not match the preflight scope")
            if paper_auth.session_id != preflight.session_id:
                blockers.append("paper session authorization session_id does not match the preflight session_id")
            auth_expiry_ns = int(paper_auth.expires_utc.timestamp() * 1_000_000_000)
            if market_date(auth_expiry_ns).isoformat() != preflight.session_date:
                blockers.append("paper session authorization is not bound to the preflight market session")
        verified["preflight"] = {
            "session_id": preflight.session_id,
            "session_date": preflight.session_date,
            "expiry": preflight.expiry,
            "pipeline_ok": preflight.pipeline_ok,
            "completed_contracts": preflight.completed_contracts,
            "abstention_class": preflight.abstention_class,
            "decision_kind": preflight.decision_kind,
            "sustained_valid_batches": preflight.sustained_valid_batches,
            "risk_exercised": preflight.risk_exercised,
            "load_ok": preflight.load_ok,
            "health_ok": preflight.health_ok,
            "digests_match_current": (
                preflight.shortlist_digest == current_shortlist_digest
                and preflight.inputs_digest == current_inputs_digest
                and preflight.attestation_digest == current_attestation_digest
                and preflight.config_digest == current_config_digest
            ),
            "tree_clean_now": tree_clean_now,
        }
    except ReviewRejected as exc:
        blockers.append(str(exc))
    unique = tuple(dict.fromkeys(blockers))
    go = not unique
    commands = {
        "readiness": "uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator readiness",
        "dashboard": "uv run --locked --extra dashboard python -m optionsbeta.operator dashboard",
        "discover": "uv run --locked --extra storage python -m optionsbeta.operator discover --authorize-read-only",
        "warmup": "uv run --locked --extra storage --extra forecast --extra pricing python -m optionsbeta.operator warmup --authorize-read-only",
        "preflight": "uv run --locked --extra storage --extra forecast --extra pricing python -m optionsbeta.operator preflight --authorize-read-only",
        "paper": "uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator paper",
        "gated_paper": "uv run --locked --extra storage --extra forecast --extra pricing --extra dashboard python -m optionsbeta.operator paper --gated",
        "stop": "uv run --locked --extra dashboard python -m optionsbeta.operator stop",
        "emergency": "uv run --locked --extra dashboard python -m optionsbeta.operator emergency",
        "recover": "uv run --locked --extra storage python -m optionsbeta.operator recover",
        "report": "uv run --locked --extra storage python -m optionsbeta.operator report",
        "fixture_dashboard": "uv run --locked --extra dashboard python -m optionsbeta.dashboard",
    }
    return ReadinessPacket(
        go=go,
        status="GO" if go else "NO-GO",
        blockers=unique,
        engineering={
            "functional_runtime": True,
            "fixture_owner_reuse": True,
            "webull_read_only_path": True,
            "offline_adapter_transport_double": True,
            "owner_attestation_internal_authorization": True,
            "independent_licensing_verification": False,
            "licensing_entitlement_probe_stopped": True,
            "dynamic_membership_decision_cycle": True,
            "five_contract_decision_cycle": True,
            "per_contract_forecast_pricing": True,
            "full_load_preflight_strict": True,
            "discovery_without_preexisting_shortlist": True,
            "authenticated_validation_requested": False,
            "policy_amendment": "7818703537",
            "review_hold": "7819275429",
        },
        verified=verified,
        prohibited=(
            "live broker orders",
            "R2 or paid cloud",
            "real market-data persistence without accepted G1",
            "authenticated Webull access without later per-session authorization",
            "automatic dated-scope expansion",
            "licensing entitlement probes as rights proof",
        ),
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
            "scope_id": RULE_SCOPE_ID,
            "rule_revision": RULE_REVISION,
            "min_dte": 0,
            "max_dte": 14,
            "max_monitored": MAX_MONITORED_CONTRACTS,
            "shortlist_frozen": bool(scope and scope.frozen),
            "shortlist_count": 0 if scope is None else len(scope.shortlist),
            "git_head": head,
            "inputs_bound": inputs is not None,
            "next_scope_procedure": next_dated_monthly_procedure(),
        },
        retention={
            "mode": permissions.retention_mode,
            "g1_gates_real_persistence": True,
            "attestation_is_g1": False,
            "authorization_basis": permissions.authorization_basis,
            "policy_amendment": "7818703537",
            "independent_verification": False,
            "transient_processing_established": permissions.transient_processing_established,
            "operational_records_established": permissions.operational_records_established,
            "limitation": permissions.limitation,
        },
    )


def write_readiness_packet(packet: ReadinessPacket, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(packet.dump(), indent=2, sort_keys=True) + "\n", encoding="utf-8")
