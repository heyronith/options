"""One command per explicit operator mode. No authenticated collection without later approval."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from optionsbeta.activation.authorization import AuthorizationRejected, authorization_path_from_env, require_session_authorization
from optionsbeta.activation.inputs import InputsRejected, inputs_path_from_env, load_verified_inputs
from optionsbeta.activation.readiness import build_readiness_packet, write_readiness_packet
from optionsbeta.activation.scope import ScopeRejected, load_frozen_shortlist, require_dated_scope
from optionsbeta.config import load_config
from optionsbeta.core.clock import SystemClock
from optionsbeta.dashboard.security import LOOPBACK_HOSTS
from optionsbeta.execution.real_source import WebullReadOnlySource
from optionsbeta.storage.factory import make_fence
from optionsbeta.storage.real_collect import RealCollectorError, RealCollectorGate, require_real_collection


def _refuse(message: str, *, code: int = 2) -> None:
    print(json.dumps({"status": "NO-GO", "reason": message}, sort_keys=True))
    raise SystemExit(code)


def _now_ns() -> int:
    return SystemClock().utc_now_ns()


def cmd_readiness(_args: argparse.Namespace) -> None:
    packet = build_readiness_packet()
    write_readiness_packet(packet, Path(".local/readiness.json"))
    print(json.dumps(packet.dump(), indent=2, sort_keys=True))
    raise SystemExit(0 if packet.go else 1)


def cmd_dashboard(_args: argparse.Namespace) -> None:
    config = load_config("config/system.yaml")
    if config.dashboard.bind_host not in LOOPBACK_HOSTS:
        _refuse("dashboard bind host must be loopback")
    if config.execution.live_trading_enabled or config.execution.order_submission_enabled:
        _refuse("live or broker order submission is disabled")
    os.environ["OPTIONSBETA_REAL_RUNTIME"] = "1"
    from optionsbeta.dashboard.__main__ import main as dashboard_main

    dashboard_main()


def cmd_warmup(_args: argparse.Namespace) -> None:
    try:
        require_dated_scope(now_ns=_now_ns(), shortlist=load_frozen_shortlist(os.environ.get("OPTIONSBETA_SHORTLIST_PATH")))
    except ScopeRejected as exc:
        _refuse(str(exc))
    source = WebullReadOnlySource()
    try:
        source.connect(mode="read_only_preflight")
    except Exception as exc:
        _refuse(str(exc))


def cmd_preflight(args: argparse.Namespace) -> None:
    if not args.authorize_read_only:
        _refuse("preflight requires --authorize-read-only and a later per-session authorization file")
    try:
        require_session_authorization(authorization_path_from_env() or None, mode="read_only_preflight")
        require_dated_scope(now_ns=_now_ns(), shortlist=load_frozen_shortlist(os.environ.get("OPTIONSBETA_SHORTLIST_PATH")))
    except (AuthorizationRejected, ScopeRejected) as exc:
        _refuse(str(exc))
    source = WebullReadOnlySource()
    try:
        source.connect(mode="read_only_preflight")
    except Exception as exc:
        _refuse(str(exc))


def cmd_paper(_args: argparse.Namespace) -> None:
    try:
        require_session_authorization(authorization_path_from_env() or None, mode="paper_session")
        require_dated_scope(now_ns=_now_ns(), shortlist=load_frozen_shortlist(os.environ.get("OPTIONSBETA_SHORTLIST_PATH")))
        load_verified_inputs(inputs_path_from_env() or None)
    except (AuthorizationRejected, ScopeRejected, InputsRejected) as exc:
        _refuse(str(exc))
    _refuse("first paper session remains NO-GO until independent activation review and explicit dated owner authorization")


def cmd_stop(_args: argparse.Namespace) -> None:
    print(json.dumps({"status": "applied", "action": "graceful_stop_requested", "live_routing": False}, sort_keys=True))


def cmd_emergency(_args: argparse.Namespace) -> None:
    print(json.dumps({"status": "applied", "action": "emergency_stop_requested", "live_routing": False}, sort_keys=True))


def cmd_recover(_args: argparse.Namespace) -> None:
    config = load_config("config/system.yaml")
    path = Path(config.storage.sqlite_path)
    print(
        json.dumps(
            {
                "status": "NOT_READY",
                "action": "recover",
                "sqlite_present": path.exists(),
                "live_routing": False,
                "reason": "recovery inspects durable operational state; new entries stay halted until reconciled",
            },
            sort_keys=True,
        )
    )


def cmd_report(_args: argparse.Namespace) -> None:
    packet = build_readiness_packet()
    print(json.dumps(packet.dump(), indent=2, sort_keys=True))
    raise SystemExit(0 if packet.go else 1)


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
    sub.add_parser("dashboard")
    sub.add_parser("warmup")
    preflight = sub.add_parser("preflight")
    preflight.add_argument("--authorize-read-only", action="store_true")
    sub.add_parser("paper")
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
