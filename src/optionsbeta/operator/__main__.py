"""One command per explicit operator mode. Commands talk to the live owner."""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

from optionsbeta.activation.authorization import AuthorizationRejected, authorization_path_from_env, require_session_authorization
from optionsbeta.activation.discovery import next_dated_monthly_procedure
from optionsbeta.activation.inputs import InputsRejected, inputs_path_from_env, load_verified_inputs
from optionsbeta.activation.readiness import build_readiness_packet, write_readiness_packet
from optionsbeta.activation.review import ReviewRejected, current_git_head, parse_activation_review, review_path_from_env
from optionsbeta.activation.scope import ScopeRejected, load_frozen_shortlist, require_dated_scope
from optionsbeta.config import load_config
from optionsbeta.core.clock import SystemClock
from optionsbeta.dashboard.security import LOOPBACK_HOSTS
from optionsbeta.execution.real_source import SourceRejected, WebullReadOnlySource
from optionsbeta.operator.ipc import OwnerUnavailable, owner_command, owner_snapshot
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.real_collect import RealCollectorError, RealCollectorGate, require_real_collection


def _refuse(message: str, *, code: int = 2, extra: dict[str, object] | None = None) -> None:
    payload = {"status": "NO-GO", "reason": message, "live_routing": False}
    if extra:
        payload.update(extra)
    print(json.dumps(payload, sort_keys=True))
    raise SystemExit(code)


def _now_ns() -> int:
    return SystemClock().utc_now_ns()


def cmd_readiness(_args: argparse.Namespace) -> None:
    packet = build_readiness_packet()
    write_readiness_packet(packet, Path(".local/readiness.json"))
    print(json.dumps(packet.dump(), indent=2, sort_keys=True))
    raise SystemExit(0 if packet.go else 1)


def cmd_dashboard(args: argparse.Namespace) -> None:
    config = load_config("config/system.yaml")
    if config.dashboard.bind_host not in LOOPBACK_HOSTS:
        _refuse("dashboard bind host must be loopback")
    if config.execution.live_trading_enabled or config.execution.order_submission_enabled:
        _refuse("live or broker order submission is disabled")
    os.environ["OPTIONSBETA_REAL_RUNTIME"] = "1"
    if args.gated:
        os.environ["OPTIONSBETA_GATED_RUNTIME"] = "1"
    from optionsbeta.dashboard.__main__ import main as dashboard_main

    dashboard_main()


def _discovery_or_scope(*, require_frozen: bool) -> None:
    shortlist = load_frozen_shortlist(os.environ.get("OPTIONSBETA_SHORTLIST_PATH"))
    if require_frozen:
        require_dated_scope(now_ns=_now_ns(), shortlist=shortlist)
        if len(shortlist) != 5:
            raise ScopeRejected("dated AAPL five-contract shortlist is not frozen")
        return
    require_dated_scope(now_ns=_now_ns(), shortlist=shortlist)


def cmd_entitlement(args: argparse.Namespace) -> None:
    _ = args
    _refuse(
        "licensing entitlement probes are stopped under policy amendment 7818703537; "
        "owner attestation is the internal authorization basis for no-market-data-retention "
        "paper/preflight (not independent verification of Webull terms and not G1 evidence). "
        "Use operator preflight --authorize-read-only after owner attestation and session auth."
    )


def cmd_warmup(args: argparse.Namespace) -> None:
    if not args.authorize_read_only:
        _refuse("warmup requires --authorize-read-only and a later per-session authorization file")
    from optionsbeta.activation.retention import evaluate_permissions, genuine_execution_permitted

    try:
        require_session_authorization(authorization_path_from_env() or None, mode="read_only_preflight")
        _discovery_or_scope(require_frozen=False)
        parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
        permissions = evaluate_permissions()
        if not genuine_execution_permitted(permissions):
            _refuse(permissions.limitation)
    except (AuthorizationRejected, ScopeRejected, ReviewRejected) as exc:
        _refuse(str(exc))
    source = WebullReadOnlySource()
    try:
        source.connect(mode="read_only_preflight")
    except Exception as exc:
        _refuse(str(exc))
    print(json.dumps({"status": "connected", "authenticated": source.authenticated, "live_routing": False}, sort_keys=True))


def cmd_discover(args: argparse.Namespace) -> None:
    """Bounded read-only discovery. Freezes shortlist aggregates only. Not GO."""
    if not args.authorize_read_only:
        _refuse("discovery requires --authorize-read-only and mode=read_only_discovery session auth")
    from optionsbeta.activation.discovery import discover_shortlist, freeze_shortlist
    from optionsbeta.activation.retention import evaluate_permissions, genuine_execution_permitted
    from optionsbeta.activation.scope import SHORTLIST_SIZE

    try:
        auth = require_session_authorization(authorization_path_from_env() or None, mode="read_only_discovery")
        require_dated_scope(now_ns=_now_ns(), shortlist=())
        parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
        permissions = evaluate_permissions()
        if not genuine_execution_permitted(permissions):
            _refuse(permissions.limitation)
    except (AuthorizationRejected, ScopeRejected, ReviewRejected) as exc:
        _refuse(str(exc))
    shortlist_path = Path(os.environ.get("OPTIONSBETA_SHORTLIST_PATH") or ".local/shortlist.txt")
    existing = load_frozen_shortlist(shortlist_path)
    if len(existing) == SHORTLIST_SIZE:
        print(
            json.dumps(
                {
                    "status": "preserved",
                    "shortlist_count": len(existing),
                    "shortlist_path": str(shortlist_path),
                    "session_id": auth.session_id,
                    "go": False,
                    "live_routing": False,
                    "note": "existing frozen shortlist identity preserved; discovery did not overwrite",
                },
                sort_keys=True,
            )
        )
        return
    source = WebullReadOnlySource(clock_domain_id="real-operator", context_bars=256)
    try:
        source.connect(mode="read_only_discovery")
        runtime = source._runtime
        if runtime is None:
            _refuse("discovery runtime is unavailable")
        discovery = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if runtime.universe is not None:
                discovery = discover_shortlist(runtime, now_ns=_now_ns())
                break
            time.sleep(0.5)
        if discovery is None:
            _refuse("discovery did not produce a contract universe")
        frozen = freeze_shortlist(shortlist_path, discovery)
        print(
            json.dumps(
                {
                    "status": "discovered",
                    "shortlist_frozen": frozen.frozen,
                    "shortlist_count": len(frozen.shortlist),
                    "shortlist_path": str(shortlist_path),
                    "session_id": auth.session_id,
                    "go": False,
                    "live_routing": False,
                    "note": "discovery aggregates only; not readiness GO and not full-load preflight",
                },
                sort_keys=True,
            )
        )
    except Exception as exc:
        _refuse(str(exc))
    finally:
        source.disconnect()


def cmd_preflight(args: argparse.Namespace) -> None:
    if not args.authorize_read_only:
        _refuse("preflight requires --authorize-read-only and a later per-session authorization file")
    from optionsbeta.activation.full_preflight import (
        SUSTAINED_BATCHES_REQUIRED,
        SustainedPreflight,
        run_full_load_preflight,
        warm_models,
        write_full_preflight_json,
    )
    from optionsbeta.activation.risk_diagnostic import run_risk_diagnostic
    from optionsbeta.market_data.webull_contracts import EXPIRY
    from optionsbeta.activation.retention import (
        attestation_path_from_env,
        evaluate_permissions,
        genuine_execution_permitted,
    )
    from optionsbeta.activation.review import (
        git_tree_clean,
        preflight_path_from_env,
        write_preflight_report,
    )
    from optionsbeta.activation.scope import DATED_SCOPE_ID, SHORTLIST_SIZE
    from datetime import datetime, timezone

    report_path = Path(preflight_path_from_env() or ".local/preflight_report.txt")
    detail_path = report_path.with_suffix(".full.json")
    failed_path = report_path.with_suffix(".failed.json")

    def _fail(message: str, *, detail: dict[str, object] | None = None) -> None:
        payload = {"status": "NO-GO", "reason": message, "live_routing": False, "go": False}
        if detail:
            payload["detail"] = detail
        failed_path.parent.mkdir(parents=True, exist_ok=True)
        failed_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        # Never leave a success report from a failed attempt.
        if report_path.is_file():
            report_path.unlink()
        if detail_path.is_file():
            detail_path.unlink()
        print(json.dumps(payload, sort_keys=True))
        raise SystemExit(2)

    try:
        auth = require_session_authorization(authorization_path_from_env() or None, mode="read_only_preflight")
        parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
        permissions = evaluate_permissions()
        if not genuine_execution_permitted(permissions):
            _fail(permissions.limitation)
        inputs = load_verified_inputs(inputs_path_from_env() or None)
        shortlist_path = Path(os.environ.get("OPTIONSBETA_SHORTLIST_PATH") or ".local/shortlist.txt")
        shortlist = load_frozen_shortlist(shortlist_path)
        require_dated_scope(now_ns=_now_ns(), shortlist=shortlist)
        if len(shortlist) != SHORTLIST_SIZE:
            _fail(
                "full-load preflight requires a preexisting frozen five-contract shortlist; "
                "run operator discover --authorize-read-only under mode=read_only_discovery first"
            )
        if not git_tree_clean():
            _fail("preflight requires a clean git tree for digest-bound SHA binding")
    except SystemExit:
        raise
    except (AuthorizationRejected, ScopeRejected, ReviewRejected, InputsRejected, Exception) as exc:
        _fail(str(exc))

    config = load_config("config/system.yaml")
    forecasting = config.forecasting.model_copy(update={"enabled": True})
    kronos, chronos, model_reasons = warm_models(forecasting, models_root=Path.cwd(), load_models=True)
    if model_reasons or kronos is None or chronos is None:
        _fail("both Kronos and Chronos must load before sampling current frames", detail={"reasons": list(model_reasons)})

    source = WebullReadOnlySource(
        clock_domain_id="real-operator",
        context_bars=256,
        shortlist=shortlist,
    )
    try:
        source.connect(mode="read_only_preflight")
        runtime = source._runtime
        if runtime is None:
            _fail("preflight runtime is unavailable")
        # Preserve frozen shortlist identity — never overwrite during full-load preflight.
        source.shortlist = shortlist
        from optionsbeta.activation.warmup import WarmupState

        WARMUP_SETTLE_S = 60.0
        sample = None
        warmup = None
        # Ingest continuously until READY or the authorized deadline; never force GO.
        deadline_ns = int(auth.expires_utc.timestamp() * 1_000_000_000)
        ingest_started = time.monotonic()
        while _now_ns() < deadline_ns:
            source.require_authorized_session()
            candidate = source.sample(now_ns=_now_ns(), now_mono_ns=time.monotonic_ns())
            warmup = source.warmup_status(now_ns=_now_ns(), min_option_points=forecasting.min_context_bars)
            # Initial candle loading can lag the first sample; zero bars are not yet a session verdict.
            settled = (
                warmup.underlying_bars > 0
                or warmup.minutes_to_close == 0
                or time.monotonic() - ingest_started >= WARMUP_SETTLE_S
            )
            if warmup.state is WarmupState.SESSION_INSUFFICIENT and settled:
                _fail(
                    "SESSION_INSUFFICIENT: same-session M1 warmup cannot complete before close",
                    detail={
                        "warmup": warmup.dump(),
                        "field_presence": getattr(source, "field_presence_report", lambda: {})(),
                    },
                )
            if warmup.ready and candidate is not None and len(candidate.request.candles) >= forecasting.context_bars:
                observed = {candidate.contract.instrument_id, *(c.contract.instrument_id for c in candidate.cycle_candidates)}
                if observed == set(shortlist):
                    sample = candidate
                    break
            time.sleep(0.5)
        if sample is None:
            _fail(
                "preflight warmup did not reach READY covering the frozen five-contract shortlist before the authorized deadline",
                detail={
                    "warmup": None if warmup is None else warmup.dump(),
                    "field_presence": getattr(source, "field_presence_report", lambda: {})(),
                },
            )
        clock = runtime.clock if hasattr(runtime, "clock") else SystemClock()
        risk = run_risk_diagnostic(fees=inputs.fees, now_ns=_now_ns())
        if not risk.passed:
            _fail("routing-disabled risk/OMS diagnostic did not pass", detail={"risk_diagnostic": risk.dump()})
        batches = []
        while len(batches) < SUSTAINED_BATCHES_REQUIRED:
            if sample is None:
                if _now_ns() >= deadline_ns:
                    break
                source.require_authorized_session()
                candidate = source.sample(now_ns=_now_ns(), now_mono_ns=time.monotonic_ns())
                if candidate is not None and {
                    candidate.contract.instrument_id,
                    *(c.contract.instrument_id for c in candidate.cycle_candidates),
                } == set(shortlist):
                    sample = candidate
                else:
                    time.sleep(0.5)
                    continue
            batch = run_full_load_preflight(
                sample,
                forecasting=forecasting,
                pricing=inputs.pricing,
                fees=inputs.fees,
                clock=clock,
                config=config,
                shortlist=shortlist,
                models_root=Path.cwd(),
                load_models=True,
                attestation_path=attestation_path_from_env() or None,
                inputs_path=inputs.source_path,
                git_head=current_git_head(),
                kronos=kronos,
                chronos=chronos,
                models_already_warm=True,
                risk_diagnostic=risk,
            )
            batches.append(batch)
            sample = None
            if not batch.success:
                break
        # Sequential batches: no queue, so backlog is structurally zero here.
        sustained = SustainedPreflight(batches=tuple(batches), max_backlog=0)
        full = batches[-1] if batches else None
        if full is None or not sustained.success:
            if full is not None:
                write_full_preflight_json(failed_path, full)
            if report_path.is_file():
                report_path.unlink()
            if detail_path.is_file():
                detail_path.unlink()
            _fail(
                "strict full-load preflight did not complete 5/5 valid batches",
                detail={
                    "sustained": sustained.metrics(),
                    "warmup": None if warmup is None else warmup.dump(),
                    "field_presence": getattr(source, "field_presence_report", lambda: {})(),
                    "last_batch": None
                    if full is None
                    else {
                        "load_ok": full.load_ok,
                        "health_ok": full.health_ok,
                        "pipeline_ok": full.pipeline_ok,
                        "completed_contracts": full.completed_contracts,
                        "abstention_class": full.abstention_class,
                        "decision_kind": full.decision_kind,
                        "reasons": list(full.reasons),
                        "measurements": full.measurements,
                    },
                },
            )
        assert full is not None
        from optionsbeta.market_data.sessions import market_date

        executed_ns = _now_ns()
        report = write_preflight_report(
            report_path,
            {
                "git_head": current_git_head(),
                "scope": DATED_SCOPE_ID,
                "session_id": auth.session_id,
                "load_ok": True,
                "health_ok": True,
                "executed_utc": datetime.fromtimestamp(executed_ns / 1_000_000_000, tz=timezone.utc)
                .isoformat()
                .replace("+00:00", "Z"),
                "shortlist_digest": full.digests["shortlist_digest"],
                "inputs_digest": full.digests["inputs_digest"],
                "attestation_digest": full.digests["attestation_digest"],
                "tree_clean": git_tree_clean(),
                "config_digest": full.digests["config_digest"],
                "pipeline_ok": full.pipeline_ok,
                "completed_contracts": full.completed_contracts,
                "abstention_class": full.abstention_class,
                "decision_kind": full.decision_kind,
                "session_date": market_date(executed_ns).isoformat(),
                "expiry": EXPIRY.isoformat(),
                "frame_digest": full.digests["frame_digest"],
                "decision_digest": full.digests["decision_digest"],
                "sustained_valid_batches": sustained.complete_valid_batches,
                "risk_exercised": risk.exercised,
            },
        )
        write_full_preflight_json(detail_path, full)
        if failed_path.is_file():
            failed_path.unlink()
        print(
            json.dumps(
                {
                    "status": "preflighted",
                    "success": True,
                    "shortlist_frozen": True,
                    "shortlist_count": len(shortlist),
                    "completed_contracts": full.completed_contracts,
                    "load_ok": report.load_ok,
                    "health_ok": report.health_ok,
                    "pipeline_ok": full.pipeline_ok,
                    "routing_disabled": True,
                    "context_bars": full.context_bars,
                    "decision_kind": full.decision_kind,
                    "abstention_class": full.abstention_class,
                    "measurements": full.measurements,
                    "sustained": sustained.metrics(),
                    "warmup": None if warmup is None else warmup.dump(),
                    "field_presence": getattr(source, "field_presence_report", lambda: {})(),
                    "risk_diagnostic": risk.dump(),
                    "report_path": report.path,
                    "full_report_path": str(detail_path),
                    "authorization_basis": full.authorization_basis,
                    "policy_amendment": full.policy_amendment,
                    "next_scope_procedure": next_dated_monthly_procedure(),
                    "live_routing": False,
                },
                sort_keys=True,
            )
        )
    except SystemExit:
        raise
    except Exception as exc:
        _fail(str(exc))
    finally:
        source.disconnect()


def cmd_paper(args: argparse.Namespace) -> None:
    if args.gated:
        os.environ["OPTIONSBETA_GATED_RUNTIME"] = "1"
        os.environ["OPTIONSBETA_REAL_RUNTIME"] = "1"
        from optionsbeta.dashboard.__main__ import main as dashboard_main

        dashboard_main()
        return
    packet = build_readiness_packet()
    if not packet.go:
        _refuse("; ".join(packet.blockers) or "first paper session remains NO-GO", extra={"blockers": list(packet.blockers)})
    try:
        require_session_authorization(authorization_path_from_env() or None, mode="paper_session")
        require_dated_scope(now_ns=_now_ns(), shortlist=load_frozen_shortlist(os.environ.get("OPTIONSBETA_SHORTLIST_PATH")))
        load_verified_inputs(inputs_path_from_env() or None)
        parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
    except (AuthorizationRejected, ScopeRejected, InputsRejected, ReviewRejected) as exc:
        _refuse(str(exc))
    os.environ["OPTIONSBETA_REAL_RUNTIME"] = "1"
    os.environ["OPTIONSBETA_PAPER_SESSION"] = "1"
    from optionsbeta.dashboard.__main__ import main as dashboard_main

    dashboard_main()


def _owner_or_refuse(action: str) -> dict[str, object]:
    try:
        return owner_snapshot()
    except OwnerUnavailable as exc:
        _refuse(f"{action} requires the authoritative owner: {exc}")
        raise


def cmd_stop(_args: argparse.Namespace) -> None:
    try:
        result = owner_command(
            {
                "command_id": f"operator-stop-{time.time_ns()}",
                "kind": "graceful_stop",
                "reason": "operator graceful stop",
            }
        )
    except OwnerUnavailable as exc:
        _refuse(f"stop requires the authoritative owner: {exc}")
        return
    print(json.dumps({"status": result.get("status"), "action": "graceful_stop", "ack": result, "live_routing": False}, sort_keys=True))
    if result.get("status") != "applied":
        raise SystemExit(1)


def cmd_emergency(_args: argparse.Namespace) -> None:
    try:
        result = owner_command(
            {
                "command_id": f"operator-emergency-{time.time_ns()}",
                "kind": "emergency_stop",
                "reason": "operator emergency",
            }
        )
    except OwnerUnavailable as exc:
        _refuse(f"emergency requires the authoritative owner: {exc}")
        return
    print(json.dumps({"status": result.get("status"), "action": "emergency_stop", "ack": result, "live_routing": False}, sort_keys=True))
    if result.get("status") != "applied":
        raise SystemExit(1)


def cmd_recover(_args: argparse.Namespace) -> None:
    try:
        ack = owner_command(
            {
                "command_id": f"operator-recover-{time.time_ns()}",
                "kind": "session_recover",
                "reason": "operator recover",
            }
        )
    except OwnerUnavailable as exc:
        _refuse(f"recover requires the authoritative owner: {exc}")
        return
    snapshot = _owner_or_refuse("recover")
    session = snapshot.get("session") if isinstance(snapshot.get("session"), dict) else {}
    resources = snapshot.get("resources") if isinstance(snapshot.get("resources"), dict) else {}
    applied = ack.get("applied") if isinstance(ack.get("applied"), dict) else {}
    reconciled = bool(applied.get("reconciled") or session.get("reconciled"))
    recovery_required = bool(resources.get("recovery_required") or applied.get("recovery_required"))
    ready = ack.get("status") == "applied" and reconciled and not recovery_required
    print(
        json.dumps(
            {
                "status": "reconciled" if ready else "NOT_READY",
                "action": "recover",
                "ack": ack,
                "engine_readiness": snapshot.get("engine_readiness"),
                "paper_readiness": snapshot.get("paper_readiness"),
                "recovery_required": recovery_required,
                "reconciled": reconciled,
                "ledger": snapshot.get("ledger"),
                "positions": snapshot.get("positions"),
                "orders": snapshot.get("orders"),
                "blocking_reasons": snapshot.get("blocking_reasons"),
                "live_routing": False,
                "snapshot_version": snapshot.get("snapshot_version"),
            },
            sort_keys=True,
        )
    )
    if not ready:
        raise SystemExit(1)


def cmd_report(_args: argparse.Namespace) -> None:
    packet = build_readiness_packet()
    session_report: dict[str, object]
    try:
        snapshot = owner_snapshot()
        session = snapshot.get("session") if isinstance(snapshot.get("session"), dict) else {}
        resources = snapshot.get("resources") if isinstance(snapshot.get("resources"), dict) else {}
        session_report = {
            "owner_available": True,
            "engine_readiness": snapshot.get("engine_readiness"),
            "paper_readiness": snapshot.get("paper_readiness"),
            "source_readiness": snapshot.get("source_readiness"),
            "reconciled": session.get("reconciled"),
            "recovery_required": resources.get("recovery_required"),
            "ledger": snapshot.get("ledger"),
            "positions": snapshot.get("positions"),
            "orders": snapshot.get("orders"),
            "supervisor": snapshot.get("supervisor"),
            "blocking_reasons": snapshot.get("blocking_reasons"),
        }
    except OwnerUnavailable:
        session_report = {"owner_available": False, "reason": "authoritative owner is unavailable"}
    payload = packet.dump()
    payload["session_report"] = session_report
    print(json.dumps(payload, indent=2, sort_keys=True))
    raise SystemExit(0 if packet.go and session_report.get("owner_available") else 1)


def cmd_collect_gate(_args: argparse.Namespace) -> None:
    config = load_config("config/system.yaml")
    fence = make_fence(Path(config.storage.sqlite_path).with_suffix(".catalog.json"))
    gate = RealCollectorGate(
        collection_enabled=config.storage.collection.enabled,
        allow_real_market_persistence=config.storage.allow_real_market_persistence,
        session_max_seconds=config.storage.collection.session_max_seconds,
        authorization_path=authorization_path_from_env(),
        fence=fence,
    )
    try:
        require_real_collection(gate, mode="read_only_preflight")
    except RealCollectorError as exc:
        _refuse(str(exc))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="optionsbeta.operator")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("readiness")
    dashboard = sub.add_parser("dashboard")
    dashboard.add_argument("--gated", action="store_true")
    entitlement = sub.add_parser("entitlement")
    entitlement.add_argument("--authorize-metadata-only", action="store_true")
    warmup = sub.add_parser("warmup")
    warmup.add_argument("--authorize-read-only", action="store_true")
    discover = sub.add_parser("discover")
    discover.add_argument("--authorize-read-only", action="store_true")
    preflight = sub.add_parser("preflight")
    preflight.add_argument("--authorize-read-only", action="store_true")
    paper = sub.add_parser("paper")
    paper.add_argument("--gated", action="store_true")
    sub.add_parser("stop")
    sub.add_parser("emergency")
    sub.add_parser("recover")
    sub.add_parser("report")
    sub.add_parser("collect-gate")
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    commands = {
        "readiness": cmd_readiness,
        "dashboard": cmd_dashboard,
        "entitlement": cmd_entitlement,
        "warmup": cmd_warmup,
        "discover": cmd_discover,
        "preflight": cmd_preflight,
        "paper": cmd_paper,
        "stop": cmd_stop,
        "emergency": cmd_emergency,
        "recover": cmd_recover,
        "report": cmd_report,
        "collect-gate": cmd_collect_gate,
    }
    commands[args.command](args)


if __name__ == "__main__":
    main()
