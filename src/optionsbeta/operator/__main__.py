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
    if not args.authorize_metadata_only:
        _refuse(
            "entitlement probe requires --authorize-metadata-only and a per-session "
            "authorization file with mode entitlement_metadata"
        )
    from optionsbeta.activation.entitlement import (
        entitlement_report_path_from_env,
        run_metadata_only_probe,
    )
    from optionsbeta.activation.retention import evaluate_permissions

    try:
        auth = require_session_authorization(authorization_path_from_env() or None, mode="entitlement_metadata")
        parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
    except (AuthorizationRejected, ReviewRejected) as exc:
        _refuse(str(exc))
    source = WebullReadOnlySource()
    try:
        source.connect(mode="entitlement_metadata")
        output = Path(entitlement_report_path_from_env() or ".local/webull_entitlement.json")
        report = run_metadata_only_probe(
            http_client=source._http_client,
            session_id=auth.session_id,
            git_head=current_git_head(),
            environment=source.environment,
            output_path=output,
        )
        permissions = evaluate_permissions(entitlement=report)
        print(
            json.dumps(
                {
                    "status": "probed",
                    "authenticated": source.authenticated,
                    "probe_kind": "metadata_only",
                    "report_path": report.path,
                    "fields_available": list(report.fields_available),
                    "fields_unavailable": list(report.fields_unavailable),
                    "transient_processing_established": permissions.transient_processing_established,
                    "operational_records_established": permissions.operational_records_established,
                    "limitation": permissions.limitation,
                    "live_routing": False,
                    "market_observations": False,
                },
                sort_keys=True,
            )
        )
        if not permissions.transient_processing_established or not permissions.operational_records_established:
            raise SystemExit(1)
    except Exception as exc:
        _refuse(str(exc))
    finally:
        source.disconnect()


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


def cmd_preflight(args: argparse.Namespace) -> None:
    if not args.authorize_read_only:
        _refuse("preflight requires --authorize-read-only and a later per-session authorization file")
    from optionsbeta.activation.inputs import inputs_path_from_env, load_verified_inputs
    from optionsbeta.activation.retention import evaluate_permissions, genuine_execution_permitted
    from optionsbeta.activation.review import (
        content_digest,
        git_tree_clean,
        preflight_path_from_env,
        write_preflight_report,
    )
    from optionsbeta.activation.scope import DATED_SCOPE_ID
    from datetime import datetime, timezone

    try:
        auth = require_session_authorization(authorization_path_from_env() or None, mode="read_only_preflight")
        _discovery_or_scope(require_frozen=False)
        parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
        permissions = evaluate_permissions()
        if not genuine_execution_permitted(permissions):
            _refuse(permissions.limitation)
        inputs = load_verified_inputs(inputs_path_from_env() or None)
    except (AuthorizationRejected, ScopeRejected, ReviewRejected, Exception) as exc:
        _refuse(str(exc))
    source = WebullReadOnlySource(clock_domain_id="real-operator", context_bars=256)
    try:
        source.connect(mode="read_only_preflight")
        from optionsbeta.activation.discovery import discover_shortlist, freeze_shortlist

        runtime = source._runtime
        if runtime is None:
            _refuse("preflight runtime is unavailable")
        discovery = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if runtime.universe is not None:
                discovery = discover_shortlist(runtime, now_ns=_now_ns())
                break
            time.sleep(0.5)
        if discovery is None:
            _refuse("discovery did not produce a contract universe")
        path = Path(os.environ.get("OPTIONSBETA_SHORTLIST_PATH") or ".local/shortlist.txt")
        frozen = freeze_shortlist(path, discovery)
        source.shortlist = frozen.shortlist
        load_ok = False
        health_ok = False
        sample_deadline = time.monotonic() + 30
        while time.monotonic() < sample_deadline:
            coverage = runtime.measure()
            if coverage.clock_ok and len(coverage.observational) >= 1:
                health_ok = True
            candles = runtime.candles("AAPL")
            if health_ok and len(candles) >= 256:
                load_ok = True
                break
            time.sleep(0.5)
        if not load_ok or not health_ok:
            _refuse("preflight load or health checks did not pass")
        config = load_config("config/system.yaml")
        entitlement = permissions.entitlement
        report_path = Path(preflight_path_from_env() or ".local/preflight_report.txt")
        report = write_preflight_report(
            report_path,
            {
                "git_head": current_git_head(),
                "scope": DATED_SCOPE_ID,
                "session_id": auth.session_id,
                "load_ok": True,
                "health_ok": True,
                "executed_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "shortlist_digest": content_digest({"shortlist": list(frozen.shortlist)}),
                "inputs_digest": content_digest({"path": inputs.source_path, "fee_version": inputs.fees.version}),
                "entitlement_digest": content_digest({"path": entitlement.path if entitlement else ""}),
                "tree_clean": git_tree_clean(),
                "config_digest": content_digest(config.model_dump(mode="json")),
            },
        )
        print(
            json.dumps(
                {
                    "status": "preflighted",
                    "shortlist_frozen": frozen.frozen,
                    "shortlist_count": len(frozen.shortlist),
                    "load_ok": report.load_ok,
                    "health_ok": report.health_ok,
                    "report_path": report.path,
                    "next_scope_procedure": next_dated_monthly_procedure(),
                    "live_routing": False,
                },
                sort_keys=True,
            )
        )
    except Exception as exc:
        _refuse(str(exc))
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
