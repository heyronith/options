"""One command per explicit operator mode. Commands talk to the live owner."""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from collections.abc import Callable
from pathlib import Path
from typing import NoReturn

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
    from optionsbeta.activation.scope import MAX_MONITORED_CONTRACTS, MIN_READY_FOR_ENTRY, require_rule_scope

    shortlist = load_frozen_shortlist(os.environ.get("OPTIONSBETA_SHORTLIST_PATH"))
    if require_frozen:
        require_rule_scope(now_ns=_now_ns(), shortlist=shortlist)
        if len(shortlist) < MIN_READY_FOR_ENTRY or len(shortlist) > MAX_MONITORED_CONTRACTS:
            raise ScopeRejected(
                f"AAPL monitored membership of {MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS} is not frozen"
            )
        return
    require_rule_scope(now_ns=_now_ns(), shortlist=shortlist)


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


def _screening_cash_from_ledger() -> Decimal | None:
    """Remaining entry budget from the durable paper ledger.

    With no ledger yet, the approved initial paper capital is $100 and the
    per-trade cap is $50. An existing ledger that cannot be read leaves cash
    unknown, and dynamic screening abstains.
    """
    import sqlite3

    path = Path(".local/real-operator/session.sqlite")
    initial = min(Decimal("100.00"), Decimal("50.00"))
    if not path.is_file():
        return initial
    try:
        connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            rows = connection.execute(
                "SELECT payload_json FROM event_journal WHERE kind = 'phase7_snapshot' ORDER BY id DESC"
            ).fetchall()
        finally:
            connection.close()
    except sqlite3.Error:
        return None
    for (payload_json,) in rows:
        try:
            payload = json.loads(str(payload_json))
        except ValueError:
            continue
        ledger = payload.get("ledger") if isinstance(payload, dict) else None
        if not isinstance(ledger, dict) or "settled_cash" not in ledger:
            continue
        if ledger.get("unknown_settlement"):
            return None
        settled = Decimal(str(ledger["settled_cash"]))
        reserved = Decimal(str(ledger.get("reserved") or "0"))
        daily_loss = Decimal(str(ledger.get("daily_loss") or "0"))
        return max(
            Decimal("0"),
            min(settled - reserved, Decimal("50.00"), Decimal("50.00") - daily_loss),
        )
    # Journal exists without a ledger snapshot: cash is not established.
    return None


def _screened_marker_payload(shortlist: tuple[str, ...]) -> dict[str, object]:
    from optionsbeta.activation.review import content_digest
    from optionsbeta.activation.scope import RULE_SCOPE_ID
    from optionsbeta.market_data.sessions import market_date
    from optionsbeta.market_data.webull_contracts import RULE_REVISION

    session_id = None
    try:
        from optionsbeta.activation.authorization import parse_session_authorization

        session_id = parse_session_authorization(authorization_path_from_env() or None).session_id
    except AuthorizationRejected:
        session_id = None
    return {
        "status": "screened",
        "session_id": session_id,
        "session_date": market_date(_now_ns()).isoformat(),
        "scope": RULE_SCOPE_ID,
        "rule_revision": RULE_REVISION,
        "membership_digest": content_digest({"shortlist": list(shortlist)}),
        "shortlist": list(shortlist),
    }


def _write_screened_marker(path: Path, shortlist: tuple[str, ...]) -> None:
    path.write_text(json.dumps(_screened_marker_payload(shortlist), sort_keys=True) + "\n", encoding="utf-8")


def _screened_marker_matches(path: Path, shortlist: tuple[str, ...]) -> bool:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return isinstance(payload, dict) and payload == _screened_marker_payload(shortlist)


MONDAY_SESSION_DATE = date(2026, 12, 21)
MONDAY_HARD_CAP = datetime(2026, 12, 21, 20, 50, tzinfo=timezone.utc)


def _effective_deadline_ns(*expiries: datetime) -> int:
    """Minimum of the approved authorization expiries and the Monday hard cap.

    The Monday cap applies to the 2026-12-21 session. An authorization for that
    session that extends past the cap is rejected. Later sessions use their own
    approved authorization expiry and are not cut off by a past Monday timestamp.
    """
    from optionsbeta.market_data.sessions import market_date

    if not expiries:
        raise AuthorizationRejected("authorization expiry is required for the session deadline")
    deadline = min(expiries)
    session_day = market_date(_now_ns())
    if session_day <= MONDAY_SESSION_DATE:
        # The effective deadline never extends past the cap. An authorization whose
        # expiry is later is bounded by the cap for this session.
        deadline = min(deadline, MONDAY_HARD_CAP)
    return int(deadline.timestamp() * 1_000_000_000)


def _require_deadline_open(*expiries: datetime) -> int:
    deadline_ns = _effective_deadline_ns(*expiries)
    if _now_ns() >= deadline_ns:
        raise AuthorizationRejected("effective session deadline has already passed")
    return deadline_ns


def captured_after_epoch_changed(source: object, epoch_before: object) -> bool:
    captured_after = getattr(source, "capture_epoch", None)
    return captured_after is not None and tuple(epoch_before) != tuple(captured_after)  # type: ignore[arg-type]


def _startup_stop_kind() -> str | None:
    from optionsbeta.dashboard.session_host import STARTUP_STOP

    return STARTUP_STOP.get("kind")


DISCOVERY_WINDOW_S = 180.0


def _discovery_refuse(message: str, **extra: object) -> NoReturn:
    payload = {"connected": False, "phase": "discovery", "shortlist_frozen": False}
    payload.update(extra)
    _refuse(message, extra=payload)


def _load_discovery_credentials() -> str:
    """Make local Webull credentials available to the source without logging their values."""
    names = ("WEBULL_APP_KEY", "WEBULL_APP_SECRET")
    if all(os.environ.get(name) for name in names):
        return "process_environment"
    path = Path(".env")
    if not path.is_file():
        _discovery_refuse("credential failure: Webull credentials are missing from the process environment and local .env")
    from optionsbeta.market_data.local_config import local_values
    from optionsbeta.market_data.sdk import ProviderError

    try:
        values = local_values(path)
    except ProviderError:
        _discovery_refuse(
            "credential failure: local .env could not be read as a private credential file containing the Webull credential names"
        )
    for name in names:
        if not os.environ.get(name):
            os.environ[name] = values[name]
    if not all(os.environ.get(name) for name in names):
        _discovery_refuse("credential failure: Webull credentials are incomplete")
    return "local_env_file"


def _discovery_time_check(auth, *, option_points_required: int) -> int:
    from optionsbeta.market_data.sessions import market_date, regular_session

    session_day = market_date(_now_ns())
    if session_day <= MONDAY_SESSION_DATE and auth.expires_utc > MONDAY_HARD_CAP:
        _discovery_refuse("discovery authorization expiry must be no later than 2026-12-21T20:50:00Z")
    try:
        deadline_ns = _require_deadline_open(auth.expires_utc)
    except AuthorizationRejected as exc:
        _discovery_refuse(str(exc))
    session = regular_session(session_day)
    if session is None:
        _discovery_refuse("discovery requires a regular market session")
    now_ns = _now_ns()
    usable_start = max(now_ns, session.open_ns)
    usable_end = min(deadline_ns, session.close_ns)
    required_ns = option_points_required * 60 * 1_000_000_000 + DIAGNOSTIC_SHUTDOWN_HEADROOM_NS
    if usable_end - usable_start < required_ns:
        _discovery_refuse(
            "insufficient regular-session time remains before the effective deadline for "
            f"{option_points_required} contiguous option minutes and the 5-minute shutdown headroom"
        )
    return deadline_ns


def _discovery_warmup_time_remains(deadline_ns: int, *, option_points_required: int) -> bool:
    from optionsbeta.market_data.sessions import market_date, regular_session

    session = regular_session(market_date(_now_ns()))
    if session is None:
        return False
    now_ns = _now_ns()
    usable_end = min(deadline_ns, session.close_ns)
    required_ns = option_points_required * 60 * 1_000_000_000 + DIAGNOSTIC_SHUTDOWN_HEADROOM_NS
    return usable_end - max(now_ns, session.open_ns) >= required_ns


def _process_resource_aggregates() -> dict[str, object]:
    import resource
    import sys

    usage = resource.getrusage(resource.RUSAGE_SELF)
    rss = int(usage.ru_maxrss)
    # macOS reports ru_maxrss in bytes; Linux reports kilobytes.
    rss_bytes = rss if sys.platform == "darwin" else rss * 1024
    return {
        "cpu_user_s": round(float(usage.ru_utime), 3),
        "cpu_system_s": round(float(usage.ru_stime), 3),
        "max_rss_bytes": rss_bytes,
    }


def _capture_owner_discovery(source, runtime) -> dict[str, object] | None:
    """Read a coherent discovery snapshot on the runtime owner loop."""
    import asyncio
    import concurrent.futures

    loop = getattr(source, "_loop", None)
    capture = getattr(runtime, "atomic_discovery_aggregates", None)
    if loop is None or capture is None or not getattr(loop, "is_running", lambda: False)():
        return None

    async def _read() -> dict[str, object]:
        return await capture()

    future = asyncio.run_coroutine_threadsafe(_read(), loop)
    try:
        snapshot = future.result(timeout=5)
    except (concurrent.futures.TimeoutError, concurrent.futures.CancelledError, RuntimeError, OSError):
        future.cancel()
        return None
    return dict(snapshot) if isinstance(snapshot, dict) else None


_PUBLIC_DISCOVERY_FORBIDDEN_KEYS = frozenset(
    {
        "membership_ids",
        "instrument_id",
        "instrument_ids",
        "option_symbol",
        "option_symbols",
        "epoch",
    }
)


def _opaque_chain_epoch(value: object) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    return None


def _public_discovery_payload(value: object) -> object:
    """Strip identity-bearing fields from public discovery diagnostics."""
    if isinstance(value, dict):
        payload: dict[str, object] = {}
        for key, item in value.items():
            if key in _PUBLIC_DISCOVERY_FORBIDDEN_KEYS:
                continue
            if key == "chain_epoch":
                payload[key] = _opaque_chain_epoch(item)
                continue
            payload[key] = _public_discovery_payload(item)
        return payload
    if isinstance(value, (list, tuple)):
        return [_public_discovery_payload(item) for item in value]
    return value


def _genuine_discovery_runtime(runtime: object) -> bool:
    return runtime is not None and callable(getattr(runtime, "atomic_discovery_aggregates", None))


def _unavailable_discovery_aggregates(
    *,
    attempts: int,
    elapsed_s: float,
    last: dict[str, object],
    chain_elapsed_s: float | None = None,
    search_elapsed_s: float | None = None,
    reason: str = "owner_capture_unavailable",
) -> dict[str, object]:
    return {
        "aggregates_status": "unavailable",
        "aggregates_reason": reason,
        "attempts": attempts,
        "elapsed_s": round(elapsed_s, 1),
        "chain_elapsed_s": None if chain_elapsed_s is None else round(chain_elapsed_s, 3),
        "search_elapsed_s": None if search_elapsed_s is None else round(search_elapsed_s, 3),
        "search_budget_s": DISCOVERY_WINDOW_S,
        "search_version": None,
        "capture_ns": None,
        "capture_mono_ns": None,
        "chain_epoch": None,
        "chain_contracts": None,
        "membership_generation": None,
        "probe_coverage": {},
        "probe_count": None,
        "option_poll_count": None,
        "probe_polls": None,
        "option_rows_received": None,
        "normalized_adapter_rows": None,
        "poll_retries": None,
        "quota_waits": None,
        "service_latency_ns": {"count": 0, "p50_ns": None, "p95_ns": None, "max_ns": None},
        "poll_transport_failure": None,
        "option_quote_count": last.get("option_quote_count", 0),
        "rejection_categories": last.get("rejection_categories", {}),
        "last_outcome": last.get("outcome", "not_started"),
        "universe_failure": None,
        "screening_abstention": None,
        "resources": _process_resource_aggregates(),
        "search": {},
        "current": {
            "status": "unknown",
            "reason": reason,
            "current_snapshot": {},
            "current_screen_quotes": None,
        },
        "historical_screen": None,
        "row_coverage_note": (
            "Coverage.returned is normalized adapter rows, not raw HTTP rows. "
            "Rejected batches are not claimed as raw provider coverage."
        ),
        "conversion_note": (
            "poll rows are cumulative; current screen quotes are the fresh snapshot. "
            "A missing screening BBO is not evidence that the contract was illiquid."
        ),
    }


def _discovery_aggregates(
    runtime,
    *,
    attempts: int,
    elapsed_s: float,
    last: dict[str, object],
    chain_elapsed_s: float | None = None,
    search_elapsed_s: float | None = None,
    time_to_freeze_s: float | None = None,
    owner_snapshot: dict[str, object] | None = None,
) -> dict[str, object]:
    owner = dict(owner_snapshot or {})
    if not owner:
        if _genuine_discovery_runtime(runtime):
            return _unavailable_discovery_aggregates(
                attempts=attempts,
                elapsed_s=elapsed_s,
                last=last,
                chain_elapsed_s=chain_elapsed_s,
                search_elapsed_s=search_elapsed_s,
            )
        universe = getattr(runtime, "universe", None) if runtime is not None else None
        coverage = dict((getattr(runtime, "probe_coverage", {}) if runtime is not None else {}) or {})
        failure = getattr(runtime, "discovery_failure", None) if runtime is not None else None
        poller = getattr(runtime, "poller", None) if runtime is not None else None
        history = tuple(getattr(poller, "history", ()) or ())
        probe_ids = set(getattr(runtime, "_probe_ids", ()) or ()) if runtime is not None else set()
        probe_symbols = set()
        if poller is not None:
            probe_symbols = {
                contract.option_symbol
                for contract in getattr(poller, "contracts", {}).values()
                if contract.instrument_id in probe_ids
            }
        probe_polls = sum(
            1
            for report in history
            if probe_symbols.intersection(getattr(report, "requested", ()) or ())
        )
        transport_failure = getattr(poller, "transport_failure", None)
        retries = sum(max(0, int(getattr(report, "attempts", 1) or 1) - 1) for report in history)
        services = tuple(int(getattr(report, "service_ns", 0) or 0) for report in history)
        budgets = getattr(runtime, "budgets", None) if runtime is not None else None
        search_obj = getattr(runtime, "search", None) if runtime is not None else None
        search = dict(search_obj.diagnostics()) if search_obj is not None else {}
        if time_to_freeze_s is not None:
            search["time_to_freeze_s"] = round(time_to_freeze_s, 3)
            search["frozen"] = int(last.get("shortlist_count") or search.get("eligible") or 0)
        search = dict(_public_discovery_payload(search) or {})
        return {
            "aggregates_status": "off_loop_fixture",
            "attempts": attempts,
            "elapsed_s": round(elapsed_s, 1),
            "chain_elapsed_s": None if chain_elapsed_s is None else round(chain_elapsed_s, 3),
            "search_elapsed_s": None if search_elapsed_s is None else round(search_elapsed_s, 3),
            "search_budget_s": DISCOVERY_WINDOW_S,
            "search_version": None if not search else search.get("search_version"),
            "capture_ns": None,
            "capture_mono_ns": None,
            "chain_epoch": _opaque_chain_epoch(search.get("chain_epoch")),
            "chain_contracts": 0 if universe is None else len(universe.contracts),
            "membership_generation": None
            if runtime is None
            else getattr(runtime, "membership_generation", None),
            "probe_coverage": coverage,
            "probe_count": len(probe_ids),
            "option_poll_count": len(history),
            "probe_polls": probe_polls,
            "option_rows_received": sum(len(getattr(report, "received", ()) or ()) for report in history),
            "normalized_adapter_rows": sum(int(getattr(report, "returned", 0) or 0) for report in history),
            "poll_retries": retries,
            "quota_waits": 0 if budgets is None else int(getattr(budgets, "waits", 0) or 0),
            "service_latency_ns": {
                "count": len(services),
                "p50_ns": None if not services else sorted(services)[max(0, (len(services) - 1) // 2)],
                "p95_ns": None
                if not services
                else sorted(services)[min(len(services) - 1, int(round(0.95 * (len(services) - 1))))],
                "max_ns": None if not services else max(services),
            },
            "poll_transport_failure": None
            if transport_failure is None
            else str(getattr(transport_failure, "value", transport_failure)),
            "option_quote_count": last.get("option_quote_count", 0),
            "rejection_categories": last.get("rejection_categories", {}),
            "last_outcome": last.get("outcome", "not_started"),
            "universe_failure": None if failure is None else str(getattr(failure, "value", failure)),
            "screening_abstention": None
            if runtime is None
            else getattr(runtime, "screening_abstention", None),
            "resources": _process_resource_aggregates(),
            "search": search,
            "current": {
                "status": "unknown",
                "reason": "owner_capture_unavailable",
                "current_snapshot": {},
                "current_screen_quotes": None,
            },
            "historical_screen": None,
            "row_coverage_note": (
                "Coverage.returned is normalized adapter rows, not raw HTTP rows. "
                "Rejected batches are not claimed as raw provider coverage."
            ),
            "conversion_note": (
                "poll rows are cumulative; current screen quotes are the fresh snapshot. "
                "A missing screening BBO is not evidence that the contract was illiquid."
            ),
        }
    search = dict(_public_discovery_payload(dict(owner.get("search") or {})) or {})
    owner_epoch = _opaque_chain_epoch(owner.get("chain_epoch"))
    search_epoch = _opaque_chain_epoch(search.get("chain_epoch"))
    if owner_epoch is not None and search_epoch is not None and search_epoch != owner_epoch:
        search = {"chain_epoch": owner_epoch, "stale_diagnostics_discarded": True}
    if time_to_freeze_s is not None:
        search["time_to_freeze_s"] = round(time_to_freeze_s, 3)
        search["frozen"] = int(last.get("shortlist_count") or search.get("eligible") or 0)
    latency = owner.get("service_latency_ns")
    current = dict(_public_discovery_payload(dict(owner.get("current") or {})) or {})
    historical = owner.get("historical_screen")
    return {
        "aggregates_status": owner.get("aggregates_status") or "current",
        "attempts": attempts,
        "elapsed_s": round(elapsed_s, 1),
        "chain_elapsed_s": None if chain_elapsed_s is None else round(chain_elapsed_s, 3),
        "search_elapsed_s": None if search_elapsed_s is None else round(search_elapsed_s, 3),
        "search_budget_s": DISCOVERY_WINDOW_S,
        "search_version": None if not search else search.get("search_version"),
        "capture_ns": owner.get("capture_ns"),
        "capture_mono_ns": owner.get("capture_mono_ns"),
        "chain_epoch": owner_epoch if owner_epoch is not None else search_epoch,
        "chain_contracts": owner.get("chain_contracts"),
        "membership_generation": owner.get("membership_generation"),
        "probe_coverage": dict(owner.get("probe_coverage") or {}),
        "probe_count": owner.get("probe_count"),
        "option_poll_count": owner.get("option_poll_count"),
        "probe_polls": owner.get("probe_polls"),
        "option_rows_received": owner.get("identity_validated_rows"),
        "normalized_adapter_rows": owner.get("normalized_adapter_rows"),
        "poll_retries": owner.get("poll_retries"),
        "quota_waits": owner.get("quota_waits"),
        "service_latency_ns": latency
        if isinstance(latency, dict)
        else {"count": 0, "p50_ns": None, "p95_ns": None, "max_ns": None},
        "poll_transport_failure": owner.get("poll_transport_failure"),
        "option_quote_count": last.get("option_quote_count", 0),
        "rejection_categories": last.get("rejection_categories", {}),
        "last_outcome": last.get("outcome", "not_started"),
        "universe_failure": owner.get("universe_failure"),
        "screening_abstention": owner.get("screening_abstention"),
        "resources": _process_resource_aggregates(),
        "search": search,
        "current": current,
        "historical_screen": None
        if not historical
        else _public_discovery_payload(dict(historical)),
        "row_coverage_note": owner.get("row_coverage_note")
        or (
            "Coverage.returned is normalized adapter rows, not raw HTTP rows. "
            "Rejected batches are not claimed as raw provider coverage."
        ),
        "conversion_note": (
            "poll rows are cumulative; current screen quotes are the fresh snapshot. "
            "A missing screening BBO is not evidence that the contract was illiquid."
        ),
    }


def cmd_discover(args: argparse.Namespace) -> None:
    """Bounded read-only discovery. Freezes shortlist aggregates only. Not GO."""
    if not args.authorize_read_only:
        _refuse("discovery requires --authorize-read-only and mode=read_only_discovery session auth")
    from optionsbeta.activation.discovery import discover_shortlist, freeze_shortlist
    from optionsbeta.activation.retention import evaluate_permissions, genuine_execution_permitted
    from optionsbeta.activation.scope import (
        MAX_MONITORED_CONTRACTS,
        MIN_READY_FOR_ENTRY,
        require_rule_scope,
    )

    try:
        auth = require_session_authorization(authorization_path_from_env() or None, mode="read_only_discovery")
        _require_deadline_open(auth.expires_utc)
        require_rule_scope(now_ns=_now_ns(), shortlist=())
        parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
        permissions = evaluate_permissions()
        if not genuine_execution_permitted(permissions):
            _refuse(permissions.limitation)
    except (AuthorizationRejected, ScopeRejected, ReviewRejected) as exc:
        _refuse(str(exc))
    shortlist_path = Path(os.environ.get("OPTIONSBETA_SHORTLIST_PATH") or ".local/shortlist.txt")
    existing = load_frozen_shortlist(shortlist_path)
    screened_marker = shortlist_path.with_suffix(shortlist_path.suffix + ".screened")
    if (
        MIN_READY_FOR_ENTRY <= len(existing) <= MAX_MONITORED_CONTRACTS
        and screened_marker.is_file()
        and _screened_marker_matches(screened_marker, existing)
    ):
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
    import asyncio
    import concurrent.futures

    from optionsbeta.activation.inputs import InputsRejected, inputs_path_from_env, load_verified_inputs

    config = load_config("config/system.yaml")
    if (
        config.execution.live_trading_enabled
        or config.execution.order_submission_enabled
        or config.execution.paper_submission_enabled
        or config.storage.allow_real_market_persistence
    ):
        _discovery_refuse("discovery requires order submission, live trading, and market-data persistence to stay disabled")
    credential_source = _load_discovery_credentials()
    try:
        inputs = load_verified_inputs(inputs_path_from_env() or None)
    except InputsRejected as exc:
        _discovery_refuse(f"verified inputs unavailable before discovery connection: {exc}")
    fees = inputs.fees
    cash = _screening_cash_from_ledger()
    if cash is None:
        _discovery_refuse("screening budget is unknown or unavailable; discovery will not connect")
    effective_deadline_ns = _discovery_time_check(auth, option_points_required=config.forecasting.min_context_bars)

    source = WebullReadOnlySource(
        authorization_path=authorization_path_from_env() or None,
        clock_domain_id="real-operator",
        context_bars=256,
        screening_fees=fees,
        screening_cash=cash,
    )
    started = time.monotonic()
    attempts = 0
    last: dict[str, object] = {"outcome": "not_started"}
    runtime = None
    connected = False
    last_progress: float | None = None
    try:
        try:
            source.connect(mode="read_only_discovery")
            connected = True
        except Exception as exc:
            _refuse(
                f"source, authentication, or transport fault during discovery connection: {exc}",
                extra={
                    "phase": "discovery",
                    "connected": False,
                    "shortlist_frozen": False,
                    "credential_source": credential_source,
                },
            )
        runtime = source._runtime
        if runtime is None:
            _refuse("discovery runtime is unavailable")
        discovery = None
        deadline: float | None = None
        search_started: float | None = None
        stop_reason = "discovery deadline expired before screened membership was available"
        while deadline is None or time.monotonic() < deadline:
            if _now_ns() >= effective_deadline_ns:
                stop_reason = "effective session deadline reached during discovery"
                break
            if not _discovery_warmup_time_remains(
                effective_deadline_ns, option_points_required=config.forecasting.min_context_bars
            ):
                stop_reason = (
                    "insufficient regular-session time remains during discovery for "
                    f"{config.forecasting.min_context_bars} contiguous option minutes and the 5-minute shutdown headroom"
                )
                break
            if getattr(source, "_runtime_error", None):
                stop_reason = f"source fault during discovery: {source._runtime_error}"
                break
            try:
                source.require_authorized_session()
            except Exception as exc:
                stop_reason = f"authorization fault during discovery: {exc}"
                break
            now = time.monotonic()
            if last_progress is None or now - last_progress >= 5:
                last_progress = now
                _emit(
                    "discovery_progress",
                    **_discovery_aggregates(
                        runtime,
                        attempts=attempts,
                        elapsed_s=now - started,
                        last=last,
                        chain_elapsed_s=None if search_started is None else search_started - started,
                        search_elapsed_s=None if search_started is None else now - search_started,
                        owner_snapshot=_capture_owner_discovery(source, runtime),
                    ),
                    entries_enabled=False,
                )
            if runtime.universe is None:
                last = {"outcome": "waiting_for_contract_universe"}
                time.sleep(0.5)
                continue
            if deadline is None:
                search_started = time.monotonic()
                deadline = search_started + DISCOVERY_WINDOW_S
            loop = source._loop
            if loop is None:
                stop_reason = "discovery runtime loop is unavailable"
                break

            async def _discover_on_loop():
                return discover_shortlist(
                    runtime,
                    now_ns=_now_ns(),
                    now_mono_ns=runtime.clock.monotonic_ns(),
                    fees=fees,
                    cash=cash,
                )

            attempts += 1
            future = asyncio.run_coroutine_threadsafe(_discover_on_loop(), loop)
            try:
                candidate = future.result(timeout=10)
            except ScopeRejected as exc:
                message = str(exc)
                if "underlying observation unavailable" in message:
                    outcome = "missing_underlying_observation"
                elif "admitted zero" in message:
                    outcome = "no_eligible_contracts"
                elif "identity" in message:
                    outcome = "unverified_contract_identity"
                else:
                    outcome = "screening_rejected"
                last = {
                    "outcome": outcome,
                    "detail": message,
                    "option_quote_count": last.get("option_quote_count", 0),
                    "rejection_categories": last.get("rejection_categories", {}),
                }
                if "rejection categories:" in message:
                    categories: dict[str, int] = {}
                    for item in message.split("rejection categories:", 1)[1].split(","):
                        name, _, count = item.strip().partition("=")
                        if name and count.isdigit():
                            categories[name] = int(count)
                    last["rejection_categories"] = categories
                if "option quotes=" in message:
                    count_text = message.split("option quotes=", 1)[1].split(";", 1)[0].strip()
                    if count_text.isdigit():
                        last["option_quote_count"] = int(count_text)
                time.sleep(0.5)
                continue
            except concurrent.futures.TimeoutError:
                future.cancel()
                stop_reason = "discovery screening timed out on the runtime loop"
                break
            last = {
                "outcome": candidate.outcome,
                "option_quote_count": candidate.option_quote_count,
                "rejection_categories": dict(candidate.rejection_categories),
                "shortlist_count": len(candidate.shortlist),
            }
            if candidate.screened and len(candidate.shortlist) >= MIN_READY_FOR_ENTRY:
                discovery = candidate
                break
            time.sleep(0.5)
        finished = time.monotonic()
        aggregates = _discovery_aggregates(
            runtime,
            attempts=attempts,
            elapsed_s=finished - started,
            last=last,
            chain_elapsed_s=None if search_started is None else search_started - started,
            search_elapsed_s=None if search_started is None else finished - search_started,
            time_to_freeze_s=None
            if discovery is None or search_started is None
            else finished - search_started,
            owner_snapshot=_capture_owner_discovery(source, runtime),
        )
        if discovery is None:
            detail = last.get("detail")
            _refuse(
                stop_reason
                + "; discovery freeze requires screened membership from option BBOs; "
                "unscreened nearest-strike membership is not frozen",
                extra={
                    "phase": "discovery",
                    "shortlist_frozen": False,
                    "discovery": aggregates,
                    "last_detail": detail,
                    "screening_fee_version": fees.version,
                    "screening_budget": str(cash),
                    "credential_source": credential_source,
                    "go": False,
                },
            )
        frozen = freeze_shortlist(shortlist_path, discovery)
        _write_screened_marker(screened_marker, frozen.shortlist)
        print(
            json.dumps(
                {
                    "status": "discovered",
                    "shortlist_frozen": frozen.frozen,
                    "shortlist_screened": frozen.screened,
                    "rejected_count": frozen.rejected_count,
                    "shortlist_count": len(frozen.shortlist),
                    "shortlist_path": str(shortlist_path),
                    "session_id": auth.session_id,
                    "go": False,
                    "live_routing": False,
                    "discovery": aggregates,
                    "screening_fee_version": fees.version,
                    "screening_budget": str(cash),
                    "credential_source": credential_source,
                    "note": "screened discovery aggregates only; not readiness GO and not full-load preflight",
                },
                sort_keys=True,
            )
        )
    except SystemExit:
        raise
    except Exception as exc:
        _refuse(
            str(exc),
            extra={
                "phase": "discovery",
                "shortlist_frozen": False,
                "discovery": _discovery_aggregates(
                    runtime,
                    attempts=attempts,
                    elapsed_s=time.monotonic() - started,
                    last=last,
                    owner_snapshot=_capture_owner_discovery(source, runtime),
                ),
            },
        )
    finally:
        try:
            source.disconnect()
        except Exception as exc:
            _emit("cleanup_failed", errors=[f"source disconnect failed: {exc}"])


PREFLIGHT_POLL_S = 0.5
WARMUP_SETTLE_S = 60.0
DUPLICATE_ARRIVAL_WAIT_S = 60.0
SESSION_STATUS_INTERVAL_S = 30.0
PREFLIGHT_RETRY_VERSION = "preflight_retry_v3_20261231"
PREFLIGHT_RETRY_MAX_S = 120.0
PREFLIGHT_RETRY_MAX_ATTEMPTS = 20
PREFLIGHT_RETRY_HEADROOM_S = 8.0
_TERMINAL_PREFLIGHT_MARKERS = (
    "authentication",
    "authorization",
    "clock fault",
    "clock moved backwards",
    "source fault",
    "disconnected",
    "startup stop",
    "deadline",
    "runtime thread",
)
_RECOVERABLE_PREFLIGHT_REASONS = frozenset(
    {
        "unavailable post-compute book",
        "missing post-compute size",
        "missing post-compute implied volatility",
        "stale post-compute books",
        "post-compute observational skew exceeds 1 s",
        "post-compute membership or continuity epoch changed",
        "post-compute entry eligibility or ready set changed",
        "post-compute capture is missing an admitted contract",
        "post-compute source capture timed out",
        "post-compute book capture is unavailable",
        "post-compute refresh exhausted the remaining decision budget",
        "fresh post-compute quote capture is unavailable",
        "fresh post-compute quote is unavailable",
        "fresh post-compute quote capture is unavailable for this admitted contract",
        "fresh post-compute books are not observationally fresh within 2 s",
        "fresh post-compute observational skew exceeds 1 s",
        "fresh post-compute option book is not two-sided",
        "fresh post-compute implied volatility was not observed",
        "fresh post-compute implied volatility is unavailable",
        "post-compute capture membership does not match the full admitted membership",
        "post-compute series continuity or membership epoch changed",
        "observed contracts do not match the admitted monitored membership for this cycle",
        "input observation age at capture exceeds 2 s",
        "observed iv is missing",
        "observed iv required",
        "observational freshness exceeds 2 s",
        "current books are not observationally fresh",
        "two-sided contemporaneous book and sizes required",
        "forecast request exceeded the 2 s freshness gate",
        "stale forecast publications dropped",
        "stale pricing publications dropped",
        "original forecast validity expired before post-compute validation",
        "consumable crr pricing batch required",
        "complete unexpired forecast batch required",
        "membership, ready set, or continuity epoch changed",
        "missing sample",
        "empty ready set",
        "ready-set filter failure",
        "post-compute underlying or implied-volatility change invalidates the input-dependent prediction",
    }
)
_RECOVERABLE_PREFLIGHT_PREFIXES = (
    "complete healthy per-contract forecast/pricing required",
    "fresh post-compute quote capture failed:",
    "decision computation exceeded the ",
)


def _emit(status: str, **fields: object) -> None:
    print(json.dumps({"status": status, **fields, "live_routing": False}, sort_keys=True), flush=True)


def _ready_ids(
    source: object,
    *,
    now_ns: int,
    min_option_points: int,
    fallback: tuple[str, ...],
    warmup_ready: bool = False,
    view: object | None = None,
) -> tuple[str, ...]:
    """Prefer membership_health ready set; stubs without it use fallback once session warmup is READY.

    Pass ``view`` from the same sample capture so ready grading matches the cycle frame.
    """
    health_fn = getattr(source, "membership_health", None)
    if health_fn is not None:
        kwargs: dict[str, object] = {"now_ns": now_ns, "min_option_points": min_option_points}
        if view is not None:
            kwargs["view"] = view
        health = health_fn(**kwargs)
        return tuple(health.ready_ids)
    return fallback if warmup_ready else ()


def _preflight_paths() -> tuple[Path, Path, Path]:
    from optionsbeta.activation.review import preflight_path_from_env

    report_path = Path(preflight_path_from_env() or ".local/preflight_report.txt")
    return report_path, report_path.with_suffix(".full.json"), report_path.with_suffix(".failed.json")


def _safe_exception_detail(exc: BaseException, *, stage: str) -> dict[str, object]:
    """Sanitized exception identity for a failed preflight artifact.

    Records stage, exception type, and code location only. Traceback locals,
    secrets, market values, and instrument identifiers are omitted.
    """
    location = "unknown"
    tb = exc.__traceback__
    last = None
    while tb is not None:
        last = tb
        tb = tb.tb_next
    if last is not None:
        code = last.tb_frame.f_code
        location = f"{Path(code.co_filename).name}:{code.co_name}:{last.tb_lineno}"
    return {
        "stage": stage,
        "exception_type": type(exc).__name__,
        "location": location,
    }


def _preflight_fail(message: str, *, detail: dict[str, object] | None = None) -> NoReturn:
    report_path, detail_path, failed_path = _preflight_paths()
    payload: dict[str, object] = {"status": "NO-GO", "reason": message, "live_routing": False, "go": False}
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


def _preflight_gates(*, write_failure: bool = True):
    """read_only_preflight auth, review, attestation, verified inputs, frozen shortlist, clean tree."""

    def fail(message: str) -> NoReturn:
        if write_failure:
            _preflight_fail(message)
        _refuse(message, extra={"phase": "diagnostic", "entries_enabled": False, "preflight_report_written": False})

    from optionsbeta.activation.retention import evaluate_permissions, genuine_execution_permitted
    from optionsbeta.activation.review import git_tree_clean
    from optionsbeta.activation.scope import (
        MAX_MONITORED_CONTRACTS,
        MIN_READY_FOR_ENTRY,
        require_rule_scope,
    )

    try:
        auth = require_session_authorization(authorization_path_from_env() or None, mode="read_only_preflight")
        _require_deadline_open(auth.expires_utc)
        parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
        permissions = evaluate_permissions()
        if not genuine_execution_permitted(permissions):
            fail(permissions.limitation)
        inputs = load_verified_inputs(inputs_path_from_env() or None)
        shortlist_path = Path(os.environ.get("OPTIONSBETA_SHORTLIST_PATH") or ".local/shortlist.txt")
        shortlist = load_frozen_shortlist(shortlist_path)
        require_rule_scope(now_ns=_now_ns(), shortlist=shortlist)
        if len(shortlist) < MIN_READY_FOR_ENTRY or len(shortlist) > MAX_MONITORED_CONTRACTS:
            fail(
                f"full-load preflight requires a frozen membership of "
                f"{MIN_READY_FOR_ENTRY}–{MAX_MONITORED_CONTRACTS} contracts; "
                "run operator discover --authorize-read-only under mode=read_only_discovery first"
            )
        if not git_tree_clean():
            fail("preflight requires a clean git tree for digest-bound SHA binding")
    except SystemExit:
        raise
    except (AuthorizationRejected, ScopeRejected, ReviewRejected, InputsRejected, Exception) as exc:
        fail(str(exc))
    return auth, inputs, shortlist


def _warm_models_or_fail(forecasting, *, write_failure: bool = True):
    from optionsbeta.activation.full_preflight import warm_models

    kronos, chronos, model_reasons = warm_models(forecasting, models_root=Path.cwd(), load_models=True)
    if model_reasons or kronos is None or chronos is None:
        if not write_failure:
            _refuse(
                "both Kronos and Chronos must load before sampling current frames",
                extra={
                    "phase": "diagnostic",
                    "reasons": list(model_reasons),
                    "entries_enabled": False,
                    "preflight_report_written": False,
                },
            )
        _preflight_fail(
            "both Kronos and Chronos must load before sampling current frames",
            detail={"reasons": list(model_reasons)},
        )
    return kronos, chronos


def cmd_preflight(args: argparse.Namespace) -> None:
    if not args.authorize_read_only:
        _refuse("preflight requires --authorize-read-only and a later per-session authorization file")
    auth, inputs, shortlist = _preflight_gates()
    config = load_config("config/system.yaml")
    forecasting = config.forecasting.model_copy(update={"enabled": True})
    kronos, chronos = _warm_models_or_fail(forecasting)

    source = WebullReadOnlySource(
        clock_domain_id="real-operator",
        context_bars=256,
        shortlist=shortlist,
    )
    try:
        source.connect(mode="read_only_preflight")
        payload = _preflight_on_source(
            source,
            auth=auth,
            inputs=inputs,
            shortlist=shortlist,
            config=config,
            forecasting=forecasting,
            kronos=kronos,
            chronos=chronos,
        )
        print(json.dumps(payload, sort_keys=True))
    except SystemExit:
        raise
    except Exception as exc:
        _preflight_fail(str(exc), detail=_safe_exception_detail(exc, stage="preflight"))
    finally:
        source.disconnect()


DIAGNOSTIC_SHUTDOWN_HEADROOM_NS = 5 * 60 * 1_000_000_000


def _diagnostic_refuse(message: str) -> NoReturn:
    _refuse(
        message,
        extra={
            "phase": "diagnostic",
            "entries_enabled": False,
            "preflight_report_written": False,
            "connected": False,
        },
    )


def _require_diagnostic_preconditions(auth, shortlist: tuple[str, ...], *, option_points_required: int) -> Decimal:
    """Check marker, authorization window, remaining warmup time, and screening budget before connection."""
    from optionsbeta.market_data.sessions import market_date, regular_session

    shortlist_path = Path(os.environ.get("OPTIONSBETA_SHORTLIST_PATH") or ".local/shortlist.txt")
    marker = shortlist_path.with_suffix(shortlist_path.suffix + ".screened")
    if not marker.is_file():
        _diagnostic_refuse("diagnostic requires the screened membership marker written by Monday discovery")
    if not _screened_marker_matches(marker, shortlist):
        _diagnostic_refuse(
            "screened membership marker does not match the current session id, session date, rule scope, "
            "rule revision, and membership digest"
        )

    session_day = market_date(_now_ns())
    if session_day <= MONDAY_SESSION_DATE and auth.expires_utc > MONDAY_HARD_CAP:
        _diagnostic_refuse("diagnostic authorization expiry must be no later than 2026-12-21T20:50:00Z")
    try:
        deadline_ns = _require_deadline_open(auth.expires_utc)
    except AuthorizationRejected as exc:
        _diagnostic_refuse(str(exc))

    session = regular_session(session_day)
    now_ns = _now_ns()
    if session is None:
        _diagnostic_refuse("diagnostic requires a regular market session")
    usable_start = max(now_ns, session.open_ns)
    usable_end = min(deadline_ns, session.close_ns)
    required_ns = option_points_required * 60 * 1_000_000_000 + DIAGNOSTIC_SHUTDOWN_HEADROOM_NS
    if usable_end - usable_start < required_ns:
        _diagnostic_refuse(
            "insufficient regular-session time remains before the effective deadline for "
            f"{option_points_required} contiguous option minutes and the 5-minute shutdown headroom"
        )

    cash = _screening_cash_from_ledger()
    if cash is None:
        _diagnostic_refuse("screening budget is unknown or unavailable; diagnostic will not connect")
    return cash


def cmd_diagnose(args: argparse.Namespace) -> None:
    """Routing-disabled capacity diagnostic on the production source and pipeline.

    Failed batches are recorded and sampling continues. No preflight success
    report is written, and no paper owner is started.
    """
    if not args.authorize_read_only:
        _refuse("diagnose requires --authorize-read-only and a read_only_preflight session authorization file")
    if not 1 <= args.rounds <= 20:
        _refuse("diagnose rounds must be between 1 and 20")
    auth, inputs, shortlist = _preflight_gates(write_failure=False)
    config = load_config("config/system.yaml")
    if (
        config.execution.live_trading_enabled
        or config.execution.order_submission_enabled
        or config.execution.paper_submission_enabled
    ):
        _refuse("live, broker, or paper order submission is disabled for the diagnostic")
    if config.storage.allow_real_market_persistence:
        _refuse("real market-data persistence must remain disabled for the diagnostic")
    forecasting = config.forecasting.model_copy(update={"enabled": True})
    screening_cash = _require_diagnostic_preconditions(
        auth, shortlist, option_points_required=forecasting.min_context_bars
    )
    kronos, chronos = _warm_models_or_fail(forecasting, write_failure=False)
    from optionsbeta.activation.retention import attestation_path_from_env
    from optionsbeta.activation.risk_diagnostic import run_risk_diagnostic
    from optionsbeta.operator.diagnostic import run_capacity_diagnostic

    # Recheck after model loading, immediately before constructing and connecting the source.
    try:
        auth = require_session_authorization(authorization_path_from_env() or None, mode="read_only_preflight")
    except AuthorizationRejected as exc:
        _diagnostic_refuse(str(exc))
    screening_cash = _require_diagnostic_preconditions(
        auth, shortlist, option_points_required=forecasting.min_context_bars
    )
    source = WebullReadOnlySource(
        authorization_path=authorization_path_from_env() or None,
        clock_domain_id="real-operator",
        context_bars=256,
        shortlist=shortlist,
        screening_fees=inputs.fees,
        screening_cash=screening_cash,
    )
    try:
        source.connect(mode="read_only_preflight")
        source.require_authorized_session()
        _emit("diagnostic_connected", authenticated=source.authenticated, entries_enabled=False)
        risk = run_risk_diagnostic(fees=inputs.fees, now_ns=_now_ns())
        payload = run_capacity_diagnostic(
            source,
            forecasting=forecasting,
            pricing=inputs.pricing,
            fees=inputs.fees,
            config=config,
            clock=SystemClock(),
            shortlist=shortlist,
            kronos=kronos,
            chronos=chronos,
            git_head=current_git_head(),
            inputs_path=str(inputs.source_path),
            attestation_path=attestation_path_from_env() or None,
            deadline_ns=_effective_deadline_ns(auth.expires_utc),
            rounds=args.rounds,
            emit=_emit,
            risk_diagnostic=risk,
        )
        payload["session_id"] = auth.session_id
        payload["git_head"] = current_git_head()
        payload["risk_diagnostic_passed"] = risk.passed
        payload["screening_budget"] = str(screening_cash)
        payload["screening_fee_version"] = inputs.fees.version
        print(json.dumps(payload, sort_keys=True), flush=True)
    except SystemExit:
        raise
    except Exception as exc:
        _refuse(str(exc), extra={"phase": "diagnostic", "entries_enabled": False})
    finally:
        try:
            source.disconnect()
        except Exception as exc:
            _emit("cleanup_failed", errors=[f"source disconnect failed: {exc}"])


def _postcompute_refresh(
    source,
    admitted,
    ready: tuple[str, ...],
    min_option_points: int,
    *,
    admitted_epoch: tuple[object, ...] | None = None,
    admission_mono_ns: int | None = None,
    admission_utc_ns: int | None = None,
    clock=None,
):
    """Capture fresh books after computation without rebuilding forecast frames."""
    from optionsbeta.execution.postcompute_capture import wait_for_fresh_capture

    utc = (lambda: clock.utc_now_ns()) if clock is not None else _now_ns
    mono = (lambda: clock.monotonic_ns()) if clock is not None else time.monotonic_ns
    capture = wait_for_fresh_capture(
        source,
        admitted,
        ready=ready,
        min_option_points=min_option_points,
        admitted_epoch=admitted_epoch,
        admission_mono_ns=mono() if admission_mono_ns is None else admission_mono_ns,
        admission_utc_ns=utc() if admission_utc_ns is None else admission_utc_ns,
        clock_utc_ns=utc,
        clock_mono_ns=mono,
        poll_s=PREFLIGHT_POLL_S,
    )
    source.last_postcompute_capture = capture
    return capture


def _preflight_blob(batch) -> str:
    reasons = " ".join(str(item).lower() for item in getattr(batch, "reasons", ()) or ())
    refresh = " ".join(
        str(item).lower()
        for item in (getattr(batch, "measurements", {}) or {}).get("postcompute_refresh_reasons") or ()
    )
    abstention = str(getattr(batch, "abstention_class", "") or "").lower()
    return f"{reasons} {refresh} {abstention}"


def _preflight_terminal(batch) -> bool:
    return any(marker in _preflight_blob(batch) for marker in _TERMINAL_PREFLIGHT_MARKERS)


def _preflight_causes(batch) -> tuple[str, ...]:
    reasons = tuple(str(item).strip() for item in (getattr(batch, "reasons", ()) or ()) if str(item).strip())
    refresh = tuple(
        str(item).strip()
        for item in ((getattr(batch, "measurements", {}) or {}).get("postcompute_refresh_reasons") or ())
        if str(item).strip()
    )
    return reasons + refresh


def _cause_is_recoverable(cause: str) -> bool:
    lowered = cause.strip().lower()
    if not lowered:
        return False
    if any(marker in lowered for marker in _TERMINAL_PREFLIGHT_MARKERS):
        return False
    if lowered in _RECOVERABLE_PREFLIGHT_REASONS:
        return True
    return any(lowered.startswith(prefix) for prefix in _RECOVERABLE_PREFLIGHT_PREFIXES)


def _preflight_recoverable(batch) -> bool:
    if _preflight_terminal(batch):
        return False
    causes = _preflight_causes(batch)
    if not causes:
        return False
    return all(_cause_is_recoverable(cause) for cause in causes)


def _retry_budget_reason(
    *,
    retry_attempts: int,
    retry_started: float | None,
    deadline_ns: int,
) -> str | None:
    remaining_deadline_s = max(0.0, (deadline_ns - _now_ns()) / 1_000_000_000)
    if remaining_deadline_s < PREFLIGHT_RETRY_HEADROOM_S:
        return "insufficient authorized deadline headroom"
    if retry_attempts >= PREFLIGHT_RETRY_MAX_ATTEMPTS:
        return "preflight retry attempt cap reached"
    if retry_started is not None and time.monotonic() - retry_started >= PREFLIGHT_RETRY_MAX_S:
        return "preflight retry time cap reached"
    return None


def _preflight_on_source(
    source,
    *,
    auth,
    inputs,
    shortlist: tuple[str, ...],
    config,
    forecasting,
    kronos,
    chronos,
    on_warmup: Callable[[object], None] | None = None,
) -> dict[str, object]:
    """Warmup to READY then SUSTAINED_BATCHES_REQUIRED strict full-load batches. Never disconnects."""
    from optionsbeta.activation.full_preflight import (
        SUSTAINED_BATCHES_REQUIRED,
        SustainedPreflight,
        filter_frame_to_ready,
        run_full_load_preflight,
        write_full_preflight_json,
    )
    from optionsbeta.activation.risk_diagnostic import run_risk_diagnostic
    from optionsbeta.activation.retention import attestation_path_from_env
    from optionsbeta.activation.review import git_tree_clean, write_preflight_report
    from optionsbeta.activation.scope import RULE_SCOPE_ID, eligible_expiry_window
    from optionsbeta.activation.warmup import WarmupState
    from optionsbeta.market_data.sessions import market_date
    from datetime import datetime, timezone

    report_path, detail_path, failed_path = _preflight_paths()
    _fail = _preflight_fail
    runtime = source._runtime
    if runtime is None:
        _fail("preflight runtime is unavailable")
    # Initial membership from discovery; owner-loop screening may replace it afterwards.
    if not getattr(source, "shortlist", ()):
        source.shortlist = shortlist
    sample = None
    warmup = None
    # Ingest continuously until READY or the authorized deadline; never force GO.
    deadline_ns = _effective_deadline_ns(auth.expires_utc)
    ingest_started = time.monotonic()
    from optionsbeta.dashboard.session_host import STARTUP_STOP

    while _now_ns() < deadline_ns:
        if STARTUP_STOP.get("kind"):
            _fail("startup stop requested during warmup")
        source.require_authorized_session()
        candidate = source.sample(now_ns=_now_ns(), now_mono_ns=time.monotonic_ns())
        warmup = source.warmup_status(now_ns=_now_ns(), min_option_points=forecasting.min_context_bars)
        if on_warmup is not None:
            on_warmup(warmup)
        # Initial candle loading can lag; UNKNOWN/unavailable tails are not terminal shortfall.
        settled = (
            (warmup.underlying_known and warmup.underlying_bars > 0)
            or warmup.minutes_to_close == 0
            or time.monotonic() - ingest_started >= WARMUP_SETTLE_S
        )
        if warmup.state is WarmupState.SESSION_INSUFFICIENT and settled and warmup.underlying_known:
            _fail(
                "SESSION_INSUFFICIENT: M1 warmup (same-session live option points) cannot complete before close",
                detail={
                    "warmup": warmup.dump(),
                    "field_presence": getattr(source, "field_presence_report", lambda: {})(),
                },
            )
        ready = _ready_ids(
            source,
            now_ns=_now_ns(),
            min_option_points=forecasting.min_context_bars,
            fallback=shortlist,
            warmup_ready=bool(warmup.ready),
        )
        if (
            warmup.ready
            and ready
            and candidate is not None
            and len(candidate.request.candles) >= forecasting.context_bars
        ):
            observed = {
                candidate.contract.instrument_id,
                *(c.contract.instrument_id for c in candidate.cycle_candidates),
            }
            # Nonempty ready set must be covered; cold siblings may remain outside this cycle.
            if set(ready).issubset(observed):
                sample = candidate
                break
        time.sleep(PREFLIGHT_POLL_S)
    if sample is None:
        _fail(
            "preflight warmup did not reach READY with a nonempty ready set before the authorized deadline",
            detail={
                "warmup": None if warmup is None else warmup.dump(),
                "field_presence": getattr(source, "field_presence_report", lambda: {})(),
            },
        )
    clock = runtime.clock if hasattr(runtime, "clock") else SystemClock()
    try:
        risk = run_risk_diagnostic(fees=inputs.fees, now_ns=_now_ns())
    except Exception as exc:
        _fail(
            "routing-disabled risk/OMS diagnostic failed",
            detail=_safe_exception_detail(exc, stage="risk_diagnostic"),
        )
    if not risk.passed:
        _fail("routing-disabled risk/OMS diagnostic did not pass", detail={"risk_diagnostic": risk.dump()})
    batches = []
    batch_epochs: list[tuple[object, ...] | None] = []
    duplicate_since: float | None = None
    duplicate_evaluations = 0
    retry_attempts = 0
    retry_started: float | None = None
    retry_log: list[dict[str, object]] = []
    # Every batch takes its own sample. The warmup-loop sample is never reused because
    # warmup/health captures after it replace last_view; the ready set must be graded
    # from the capture behind the frame being scored.
    sample = None

    def _record_retry(reason: str, *, success: bool = False, extra: dict[str, object] | None = None) -> None:
        nonlocal retry_attempts, retry_started
        retry_attempts += 1
        if retry_started is None:
            retry_started = time.monotonic()
        payload: dict[str, object] = {
            "attempt": retry_attempts,
            "success": success,
            "reason": reason,
            "success_streak": len(batches),
            "retry_attempts": retry_attempts,
        }
        if extra:
            payload.update(extra)
        retry_log.append(payload)

    def _fail_retry_budget(reason: str, batch: object | None = None) -> None:
        if batch is not None:
            write_full_preflight_json(failed_path, batch)
        retry_elapsed = None if retry_started is None else round(time.monotonic() - retry_started, 3)
        _fail(
            "strict full-load preflight retry budget exhausted",
            detail={
                "retry_version": PREFLIGHT_RETRY_VERSION,
                "retry_attempts": retry_attempts,
                "retry_elapsed_s": retry_elapsed,
                "retry_reason": reason,
                "retry_log": retry_log,
                "success_streak": len(batches),
                "warmup": None if warmup is None else warmup.dump(),
                "last_batch": None
                if batch is None
                else {
                    "completed_contracts": getattr(batch, "completed_contracts", None),
                    "abstention_class": getattr(batch, "abstention_class", None),
                    "reasons": list(getattr(batch, "reasons", ()) or ()),
                    "measurements": getattr(batch, "measurements", None),
                },
            },
        )

    while len(batches) < SUSTAINED_BATCHES_REQUIRED:
        if _now_ns() >= deadline_ns:
            break
        if _startup_stop_kind():
            _fail(f"startup stop requested during preflight batches: {_startup_stop_kind()}")
        budget_reason = _retry_budget_reason(
            retry_attempts=retry_attempts,
            retry_started=retry_started,
            deadline_ns=deadline_ns,
        )
        if budget_reason is not None:
            _fail_retry_budget(budget_reason)
        source.require_authorized_session()
        sample = source.sample(now_ns=_now_ns(), now_mono_ns=time.monotonic_ns())
        recorded_epoch = getattr(source, "_frame_epochs", {}).get(id(sample)) if sample is not None else None
        sample_epoch = None
        if recorded_epoch is not None and recorded_epoch[0] is sample:
            sample_epoch = tuple(recorded_epoch[1])
        elif getattr(source, "capture_epoch", None) is not None:
            sample_epoch = tuple(source.capture_epoch)
        ready = _ready_ids(
            source,
            now_ns=_now_ns(),
            min_option_points=forecasting.min_context_bars,
            fallback=shortlist,
            warmup_ready=True,
            view=getattr(source, "last_view", None),
        )
        if sample is None or not ready:
            batches = []
            batch_epochs = []
            _record_retry("missing sample" if sample is None else "empty ready set")
            budget_reason = _retry_budget_reason(
                retry_attempts=retry_attempts,
                retry_started=retry_started,
                deadline_ns=deadline_ns,
            )
            if budget_reason is not None:
                _fail_retry_budget(budget_reason)
            time.sleep(PREFLIGHT_POLL_S)
            continue
        try:
            cycle_frame = filter_frame_to_ready(sample, ready)
        except ValueError:
            batches = []
            batch_epochs = []
            _record_retry("ready-set filter failure")
            budget_reason = _retry_budget_reason(
                retry_attempts=retry_attempts,
                retry_started=retry_started,
                deadline_ns=deadline_ns,
            )
            if budget_reason is not None:
                _fail_retry_budget(budget_reason)
            time.sleep(PREFLIGHT_POLL_S)
            continue
        from optionsbeta.activation.full_preflight import frame_capture_epoch, remember_filtered_epoch

        remember_filtered_epoch(source, sample, cycle_frame)
        admitted_epoch = frame_capture_epoch(source, cycle_frame)
        epoch_before = getattr(source, "capture_epoch", None)
        batch = run_full_load_preflight(
            cycle_frame,
            forecasting=forecasting,
            pricing=inputs.pricing,
            fees=inputs.fees,
            clock=clock,
            config=config,
            shortlist=ready,
            membership_shortlist=tuple(getattr(source, "shortlist", ()) or shortlist),
            models_root=Path.cwd(),
            load_models=True,
            attestation_path=attestation_path_from_env() or None,
            inputs_path=inputs.source_path,
            git_head=current_git_head(),
            kronos=kronos,
            chronos=chronos,
            models_already_warm=True,
            risk_diagnostic=risk,
            refresh_frame=lambda admitted=cycle_frame, admitted_epoch=admitted_epoch, **kwargs: _postcompute_refresh(
                source,
                admitted,
                ready,
                forecasting.min_context_bars,
                admitted_epoch=admitted_epoch,
                admission_mono_ns=kwargs.get("admission_mono_ns"),
                admission_utc_ns=kwargs.get("admission_utc_ns"),
                clock=kwargs.get("clock"),
            ),
        )
        if sample_epoch is not None:
            from optionsbeta.activation.review import content_digest

            batch.digests["epoch_digest"] = content_digest(
                {
                    "contract_epoch": batch.digests.get("epoch_digest"),
                    "capture_epoch": [list(item) if isinstance(item, tuple) else item for item in sample_epoch],
                }
            )
        from optionsbeta.dashboard.session_host import STARTUP_STOP

        if STARTUP_STOP.get("kind"):
            _fail("startup stop requested during preflight batches")
        if not batch.success and _preflight_terminal(batch):
            write_full_preflight_json(failed_path, batch)
            _fail(
                "strict full-load preflight stopped on a terminal fault",
                detail={
                    "retry_version": PREFLIGHT_RETRY_VERSION,
                    "retry_attempts": retry_attempts,
                    "retry_log": retry_log,
                    "success_streak": len(batches),
                    "last_batch": {
                        "completed_contracts": batch.completed_contracts,
                        "abstention_class": batch.abstention_class,
                        "reasons": list(batch.reasons),
                        "measurements": batch.measurements,
                    },
                },
            )
        digest_changed = bool(
            batches
            and (
                batch.digests.get("shortlist_digest") != batches[-1].digests.get("shortlist_digest")
                or batch.digests.get("ready_set_digest") != batches[-1].digests.get("ready_set_digest")
                or batch.digests.get("epoch_digest") != batches[-1].digests.get("epoch_digest")
                or (batch_epochs and sample_epoch != batch_epochs[-1])
            )
        )
        epoch_changed = epoch_before is not None and captured_after_epoch_changed(source, epoch_before)
        if digest_changed or epoch_changed:
            if not batch.success and not _preflight_recoverable(batch):
                write_full_preflight_json(failed_path, batch)
                _fail(
                    "strict full-load preflight stopped on a non-recoverable fault",
                    detail={
                        "retry_version": PREFLIGHT_RETRY_VERSION,
                        "retry_attempts": retry_attempts,
                        "retry_log": retry_log,
                        "success_streak": len(batches),
                        "last_batch": {
                            "completed_contracts": batch.completed_contracts,
                            "abstention_class": batch.abstention_class,
                            "reasons": list(batch.reasons),
                            "measurements": batch.measurements,
                        },
                    },
                )
            batches = []
            batch_epochs = []
            _record_retry(
                "membership, ready set, or continuity epoch changed",
                extra={"reason_count": len(batch.reasons)},
            )
            budget_reason = _retry_budget_reason(
                retry_attempts=retry_attempts,
                retry_started=retry_started,
                deadline_ns=deadline_ns,
            )
            if budget_reason is not None:
                _fail_retry_budget(budget_reason, batch)
            time.sleep(PREFLIGHT_POLL_S)
            continue
        arrival = str(batch.digests.get("arrival_digest") or "")
        if batch.success and arrival and any(str(item.digests.get("arrival_digest") or "") == arrival for item in batches):
            # Repeated identical observation: wait boundedly for a genuinely distinct arrival.
            if duplicate_since is None:
                duplicate_since = time.monotonic()
            duplicate_evaluations += 1
            retry_log.append(
                {
                    "attempt": retry_attempts,
                    "success": True,
                    "reason": "duplicate arrival",
                    "success_streak": len(batches),
                    "duplicate": True,
                }
            )
            if (
                time.monotonic() - duplicate_since >= DUPLICATE_ARRIVAL_WAIT_S
                or len(batches) + duplicate_evaluations >= SUSTAINED_BATCHES_REQUIRED
            ):
                batches.append(batch)
                batch_epochs.append(sample_epoch)
                budget_reason = _retry_budget_reason(
                    retry_attempts=retry_attempts,
                    retry_started=retry_started,
                    deadline_ns=deadline_ns,
                )
                if budget_reason is not None:
                    _fail_retry_budget(budget_reason, batch)
                break
            budget_reason = _retry_budget_reason(
                retry_attempts=retry_attempts,
                retry_started=retry_started,
                deadline_ns=deadline_ns,
            )
            if budget_reason is not None:
                _fail_retry_budget(budget_reason, batch)
            time.sleep(PREFLIGHT_POLL_S)
            continue
        duplicate_since = None
        sample = None
        if not batch.success:
            if not _preflight_recoverable(batch):
                write_full_preflight_json(failed_path, batch)
                _fail(
                    "strict full-load preflight stopped on a non-recoverable fault",
                    detail={
                        "retry_version": PREFLIGHT_RETRY_VERSION,
                        "retry_attempts": retry_attempts,
                        "retry_log": retry_log,
                        "success_streak": len(batches),
                        "last_batch": {
                            "completed_contracts": batch.completed_contracts,
                            "abstention_class": batch.abstention_class,
                            "reasons": list(batch.reasons),
                            "measurements": batch.measurements,
                        },
                    },
                )
            batches = []
            batch_epochs = []
            _record_retry(
                "recoverable scored batch failure",
                extra={
                    "reason_count": len(batch.reasons),
                    "refresh_reason_count": len(batch.measurements.get("postcompute_refresh_reasons") or ()),
                    "wall_latency_ns": batch.measurements.get("wall_latency_ns"),
                },
            )
            budget_reason = _retry_budget_reason(
                retry_attempts=retry_attempts,
                retry_started=retry_started,
                deadline_ns=deadline_ns,
            )
            if budget_reason is not None:
                _fail_retry_budget(budget_reason, batch)
            time.sleep(PREFLIGHT_POLL_S)
            continue
        batches.append(batch)
        batch_epochs.append(sample_epoch)
        retry_log.append(
            {
                "attempt": retry_attempts,
                "success": True,
                "reason": "scored batch accepted",
                "success_streak": len(batches),
            }
        )
        budget_reason = _retry_budget_reason(
            retry_attempts=retry_attempts,
            retry_started=retry_started,
            deadline_ns=deadline_ns,
        )
        if budget_reason is not None:
            _fail_retry_budget(budget_reason, batch)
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
            f"strict full-load preflight did not complete {SUSTAINED_BATCHES_REQUIRED}/{SUSTAINED_BATCHES_REQUIRED} valid batches",
            detail={
                "retry_version": PREFLIGHT_RETRY_VERSION,
                "retry_attempts": retry_attempts,
                "retry_log": retry_log,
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
    current_membership = tuple(getattr(source, "shortlist", ()) or shortlist)
    if current_membership and current_membership != tuple(shortlist):
        membership_path = Path(os.environ.get("OPTIONSBETA_SHORTLIST_PATH") or ".local/shortlist.txt")
        membership_path.parent.mkdir(parents=True, exist_ok=True)
        membership_path.write_text("\n".join(current_membership) + "\n", encoding="utf-8")
        _write_screened_marker(membership_path.with_suffix(membership_path.suffix + ".screened"), current_membership)
        shortlist = current_membership
    executed_ns = _now_ns()
    report = write_preflight_report(
        report_path,
        {
            "git_head": current_git_head(),
            "scope": RULE_SCOPE_ID,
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
            "expiry": eligible_expiry_window(now_ns=executed_ns)[1].isoformat(),
            "frame_digest": full.digests["frame_digest"],
            "decision_digest": full.digests["decision_digest"],
            "sustained_valid_batches": sustained.complete_valid_batches,
            "risk_exercised": risk.exercised,
        },
    )
    write_full_preflight_json(detail_path, full)
    if failed_path.is_file():
        failed_path.unlink()
    return {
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
    }


def _warmup_progress(*, slot: object | None = None, source: object | None = None) -> Callable[[object], None]:
    """Print warmup aggregates and push them to the STARTING dashboard owner."""
    last: dict[str, object] = {"state": None, "mono": None}

    def _hook(warmup) -> None:
        now = time.monotonic()
        state = warmup.state.value
        if state == last["state"] and last["mono"] is not None and now - float(last["mono"]) < SESSION_STATUS_INTERVAL_S:
            return
        last.update(state=state, mono=now)
        _emit("warming", **_warmup_aggregates(warmup))
        owner = getattr(slot, "owner", None) if slot is not None else None
        apply = getattr(owner, "apply_warmup", None)
        if apply is not None:
            apply(warmup)
        health_fn = getattr(source, "membership_health", None)
        update = getattr(owner, "update_phase", None)
        if health_fn is not None and update is not None:
            try:
                health = health_fn(now_ns=_now_ns(), view=getattr(source, "last_view", None))
                dumped = health.dump()
                contracts = list(dumped.get("contracts") or [])
                update(
                    str(getattr(owner, "_phase", "WARMUP")),
                    contracts=contracts,
                    iv_points={str(item["instrument_id"]): int(item["iv_points"]) for item in contracts},
                    mid_points={str(item["instrument_id"]): int(item["mid_points"]) for item in contracts},
                    ready_count=len(dumped.get("ready_ids") or []),
                    source_health=getattr(source, "health_status", lambda: None)(),
                )
            except Exception as exc:
                update(str(getattr(owner, "_phase", "WARMUP")), warmup_reasons=[f"membership health unavailable: {exc}"])

    return _hook


def _warmup_aggregates(warmup) -> dict[str, object]:
    counts = [count for _, count in warmup.option_points]
    return {
        "warmup_state": warmup.state.value,
        "underlying_bars": warmup.underlying_bars,
        "underlying_source": warmup.underlying_source,
        "context_bars_required": warmup.context_bars_required,
        "option_points_min": min(counts, default=0),
        "option_points_max": max(counts, default=0),
        "option_points_required": warmup.option_points_required,
        "contracts": len(counts),
        "minutes_to_close": warmup.minutes_to_close,
        "earliest_ready_utc_ns": warmup.earliest_ready_utc_ns,
        "reasons": list(warmup.reasons),
    }


def _paper_authorization(path: str):
    try:
        return require_session_authorization(path or None, mode="paper_session")
    except AuthorizationRejected:
        return None


class _MembershipChangedWhileWaiting(SourceRejected):
    """Membership changed after preflight; the earlier report cannot authorize the new set."""


def _await_paper_authorization(
    source,
    *,
    paper_path: str,
    forecasting,
    poll_s: float,
    deadline_ns: int | None = None,
    preflight_membership: tuple[str, ...] | None = None,
    on_warmup=None,
):
    """Keep sampling (series stay contiguous) until a valid paper_session file appears.

    Orders stay disabled: no owner or OMS exists in this phase. The bound
    read-only authorization must remain valid while waiting; expiry fails closed.
    """
    _emit(
        "preflighted_awaiting_paper",
        orders_enabled=False,
        paper_authorization_path_set=bool(paper_path),
        poll_seconds=poll_s,
    )
    last_poll: float | None = None
    last_status = time.monotonic()
    while True:
        now = time.monotonic()
        from optionsbeta.dashboard.session_host import STARTUP_STOP

        if STARTUP_STOP.get("kind"):
            raise SourceRejected("startup stop requested while awaiting paper authorization")
        if deadline_ns is not None and _now_ns() >= deadline_ns:
            raise SourceRejected("effective session deadline reached while awaiting paper authorization")
        source.sample(now_ns=_now_ns(), now_mono_ns=time.monotonic_ns())
        view = getattr(source, "last_view", None)
        if (
            preflight_membership is not None
            and view is not None
            and getattr(view, "dynamic_membership", False)
            and tuple(getattr(view, "membership_ids", ()) or ()) != tuple(preflight_membership)
        ):
            raise _MembershipChangedWhileWaiting(
                "membership changed while awaiting paper authorization; preflight must be revalidated"
            )
        if last_poll is None or now - last_poll >= poll_s:
            last_poll = now
            paper = _paper_authorization(paper_path)
            if paper is not None:
                return paper
        try:
            source.require_authorized_session()
        except SourceRejected:
            # The same path may have just been rewritten to paper_session.
            paper = _paper_authorization(paper_path)
            if paper is not None:
                return paper
            raise
        if now - last_status >= SESSION_STATUS_INTERVAL_S:
            last_status = now
            warmup = source.warmup_status(now_ns=_now_ns(), min_option_points=forecasting.min_context_bars)
            _emit("preflighted_awaiting_paper", orders_enabled=False, **_warmup_aggregates(warmup))
            if on_warmup is not None:
                on_warmup(warmup)
        time.sleep(PREFLIGHT_POLL_S)


def _start_paper_owner(source, *, paper_path: str, config, inputs, shortlist, forecasting, kronos, chronos):
    """Readiness GO, then rebind the live source to paper_session and start the owner on it."""
    from optionsbeta.activation.retention import retention_mode_from_env
    from optionsbeta.dashboard.__main__ import REAL_RUNTIME_ROOT
    from optionsbeta.execution.real_owner import RealRuntimeOwner
    from optionsbeta.execution.real_source import REAL_SOURCE

    os.environ["OPTIONSBETA_SESSION_AUTHORIZATION_PATH"] = paper_path
    packet = build_readiness_packet()
    write_readiness_packet(packet, Path(".local/readiness.json"))
    if not packet.go:
        _refuse(
            "; ".join(packet.blockers) or "first paper session remains NO-GO",
            extra={"blockers": list(packet.blockers), "phase": "paper_handoff"},
        )
    require_session_authorization(paper_path or None, mode="paper_session")
    require_dated_scope(now_ns=_now_ns(), shortlist=shortlist)
    parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
    paper = source.rebind_authorization(mode="paper_session", authorization_path=paper_path)
    os.environ["OPTIONSBETA_REAL_RUNTIME"] = "1"
    os.environ["OPTIONSBETA_PAPER_SESSION"] = "1"
    os.environ["OPTIONSBETA_FORECAST_WEIGHTS"] = "1"
    real_path = REAL_RUNTIME_ROOT / "session.sqlite"
    real_path.parent.mkdir(parents=True, exist_ok=True)
    owner = RealRuntimeOwner(
        real_path,
        fees=inputs.fees,
        config=config,
        paper_submission_enabled=True,
        shadow=False,
        clock=SystemClock(),
        clock_domain_id="real-operator",
        load_models=True,
        pricing=inputs.pricing,
        forecasting=forecasting,
        provenance_mode=REAL_SOURCE,
        retention_mode=retention_mode_from_env(),
        source=source,
        kronos=kronos,
        chronos=chronos,
    )
    try:
        owner.start()
    except Exception:
        owner.close()
        raise
    _emit(
        "paper_session_started",
        session_authorization_bound=paper.session_id is not None,
        paper_routing="simulated_paper",
        broker_order_submission=False,
        trading_start_latched=False,
        note="simulated paper routing only; entries require an explicit dashboard trading_start",
    )
    return owner


def cmd_session(args: argparse.Namespace) -> None:
    """One process: dashboard from STARTING -> models -> preflight -> paper auth -> paper owner.

    Dashboard HTTP starts before Webull authentication/models so the operator has a
    live STARTING view. Auth files remain separate; no automatic trading on startup.
    """
    if not args.authorize_read_only:
        _refuse("session requires --authorize-read-only and a read_only_preflight session authorization file")
    config = load_config("config/system.yaml")
    if config.dashboard.bind_host not in LOOPBACK_HOSTS:
        _refuse("dashboard bind host must be loopback")
    if config.execution.live_trading_enabled or config.execution.order_submission_enabled:
        _refuse("live or broker order submission is disabled")
    from optionsbeta.dashboard.session_host import OwnerSlot, StartingOwner, start_dashboard_thread

    from optionsbeta.dashboard.session_host import STARTUP_STOP

    STARTUP_STOP["kind"] = None
    slot = OwnerSlot(StartingOwner())
    _dash_thread, dash_server = start_dashboard_thread(slot, config=config)
    import threading

    heartbeat_stop = threading.Event()

    def _startup_heartbeat() -> None:
        while not heartbeat_stop.wait(0.5):
            owner = slot.owner
            touch = getattr(owner, "touch_heartbeat", None)
            if isinstance(owner, StartingOwner) and touch is not None:
                touch()

    heartbeat_thread = threading.Thread(target=_startup_heartbeat, name="optionsbeta-startup-heartbeat", daemon=True)
    heartbeat_thread.start()
    _ = _dash_thread
    preflight_auth_path = authorization_path_from_env()
    paper_path = (args.paper_authorization or os.environ.get("OPTIONSBETA_PAPER_AUTHORIZATION_PATH", "").strip() or "")
    if not paper_path or not preflight_auth_path:
        dash_server.should_exit = True
        _refuse(
            "session requires distinct OPTIONSBETA_SESSION_AUTHORIZATION_PATH and "
            "--paper-authorization / OPTIONSBETA_PAPER_AUTHORIZATION_PATH"
        )
    if Path(paper_path).resolve() == Path(preflight_auth_path).resolve():
        dash_server.should_exit = True
        _refuse("paper authorization path must be distinct from the read-only preflight authorization path")
    starting = slot.owner
    if isinstance(starting, StartingOwner):
        starting.update_phase("STARTING", auth_pending=True, models_warm=False)
    _emit("STARTING", phase="gates", dashboard=True)
    auth, inputs, shortlist = _preflight_gates()
    # Recheck authorization/deadline after gates and before source start.
    auth = require_session_authorization(preflight_auth_path or None, mode="read_only_preflight")
    try:
        _require_deadline_open(auth.expires_utc)
    except AuthorizationRejected as exc:
        dash_server.should_exit = True
        _refuse(str(exc))
    if isinstance(starting, StartingOwner):
        starting.update_phase(
            "MODELS",
            auth_pending=False,
            shortlist_count=len(shortlist),
            config={
                "tickers": list(config.universe.tickers),
                "dashboard_bind_host": config.dashboard.bind_host,
                "dashboard_bind_port": config.dashboard.bind_port,
                "live_trading_enabled": config.execution.live_trading_enabled,
            },
        )
    _emit("STARTING", phase="models", shortlist_count=len(shortlist))
    forecasting = config.forecasting.model_copy(update={"enabled": True})
    kronos, chronos = _warm_models_or_fail(forecasting)
    from optionsbeta.dashboard.session_host import STARTUP_STOP

    if STARTUP_STOP.get("kind"):
        dash_server.should_exit = True
        _refuse(f"startup stop requested during model load: {STARTUP_STOP['kind']}")
    if isinstance(starting, StartingOwner):
        starting.update_phase("CONNECTING", models_warm=True)
    source = WebullReadOnlySource(
        authorization_path=preflight_auth_path or None,
        clock_domain_id="real-operator",
        context_bars=256,
        shortlist=shortlist,
        screening_fees=inputs.fees,
        screening_cash=_screening_cash_from_ledger(),
    )
    owner = None
    preflighted = False
    try:
        source.connect(mode="read_only_preflight")
        # Auth must remain valid after in-app challenge and before sampling.
        source.require_authorized_session()
        _emit("connected", phase="warmup", authenticated=source.authenticated, models_warm=True)
        if isinstance(starting, StartingOwner):
            starting.update_phase("WARMUP", authenticated=True, models_warm=True)
        while True:
            payload = _preflight_on_source(
                source,
                auth=auth,
                inputs=inputs,
                shortlist=tuple(getattr(source, "shortlist", ()) or shortlist),
                config=config,
                forecasting=forecasting,
                kronos=kronos,
                chronos=chronos,
                on_warmup=_warmup_progress(slot=slot, source=source),
            )
            preflighted = True
            print(json.dumps(payload, sort_keys=True), flush=True)
            if isinstance(starting, StartingOwner):
                starting.update_phase(
                    "AWAITING_PAPER",
                    preflight_pending=False,
                    paper_authorization_pending=True,
                )
            preflight_membership = tuple(getattr(source, "shortlist", ()) or shortlist)
            try:
                source.require_authorized_session()
                _await_paper_authorization(
                    source,
                    paper_path=paper_path,
                    forecasting=forecasting,
                    poll_s=args.poll_seconds,
                    deadline_ns=_effective_deadline_ns(auth.expires_utc),
                    preflight_membership=preflight_membership,
                    on_warmup=_warmup_progress(slot=slot, source=source),
                )
                view = getattr(source, "last_view", None)
                if (
                    view is not None
                    and getattr(view, "dynamic_membership", False)
                    and tuple(getattr(view, "membership_ids", ()) or ()) != preflight_membership
                ):
                    raise _MembershipChangedWhileWaiting("membership changed before paper handoff")
                shortlist = preflight_membership
                break
            except _MembershipChangedWhileWaiting as exc:
                source.require_authorized_session()
                preflighted = False
                _emit("preflight_revalidation", reason=str(exc))
                if isinstance(starting, StartingOwner):
                    starting.update_phase("PREFLIGHT_REVALIDATION")
        if STARTUP_STOP.get("kind"):
            raise SourceRejected(f"startup stop requested before paper handoff: {STARTUP_STOP['kind']}")
        owner = _start_paper_owner(
            source,
            paper_path=paper_path,
            config=config,
            inputs=inputs,
            shortlist=shortlist,
            forecasting=forecasting,
            kronos=kronos,
            chronos=chronos,
        )
        slot.attach(owner)
    except SystemExit:
        dash_server.should_exit = True
        raise
    except Exception as exc:
        dash_server.should_exit = True
        if not preflighted:
            _preflight_fail(str(exc), detail=_safe_exception_detail(exc, stage="session_preflight"))
        _refuse(str(exc), extra={"phase": "awaiting_paper" if owner is None else "paper_session"})
    finally:
        if owner is None:
            try:
                source.disconnect()
            except Exception as exc:
                _emit("cleanup_failed", errors=[f"source disconnect failed: {exc}"])
    # Keep the already-running dashboard; do not restart HTTP/models/data.
    # Stop at the authorization deadline, with exit headroom, and honor startup stop requests.
    expiries = [auth.expires_utc]
    paper_auth = _paper_authorization(paper_path)
    if paper_auth is not None:
        expiries.append(paper_auth.expires_utc)
    deadline_ns = _effective_deadline_ns(*expiries)
    headroom_ns = 5 * 60 * 1_000_000_000
    graceful_requested = False
    stop_attempts = 0
    stop_acknowledged = False
    cleanup_errors: list[str] = []
    try:
        while not dash_server.should_exit:
            starting_owner = slot.owner
            stop_kind = getattr(starting_owner, "stop_requested", None)
            now_ns = _now_ns()
            if stop_kind in {"graceful_stop", "emergency_stop"}:
                _emit("stopping", reason=stop_kind)
                break
            if owner is not None:
                latched = _paper_stop_latched(owner)
                if latched is not None and not _exposure_status(owner).get("unresolved"):
                    _emit("stopping", reason=latched, exposure=_exposure_status(owner))
                    break
            if owner is not None and now_ns >= deadline_ns - headroom_ns and not stop_acknowledged:
                graceful_requested = True
                stop_attempts += 1
                kind = "graceful_stop" if stop_attempts < 3 else "emergency_stop"
                command_id = "deadline-graceful-stop" if kind == "graceful_stop" else "deadline-emergency-stop"
                try:
                    result = owner.submit_command(
                        {
                            "command_id": command_id,
                            "kind": kind,
                            "reason": "authorization deadline exit headroom",
                        }
                    )
                    status = result.get("status") if isinstance(result, dict) else getattr(result, "status", None)
                    if status == "applied":
                        stop_acknowledged = True
                        _emit("stopping", reason="authorization deadline exit headroom", ack=status, kind=kind)
                    else:
                        _emit(
                            "stop_not_applied",
                            reason="authorization deadline exit headroom",
                            ack=status,
                            kind=kind,
                            attempt=stop_attempts,
                        )
                except Exception as exc:
                    _emit(
                        "stop_not_applied",
                        reason=str(exc) or "stop command failed",
                        kind=kind,
                        attempt=stop_attempts,
                    )
            if now_ns >= deadline_ns:
                _emit(
                    "stopping",
                    reason="authorization deadline",
                    stop_acknowledged=stop_acknowledged,
                    exposure=_exposure_status(owner),
                )
                break
            try:
                source.require_authorized_session()
            except SourceRejected:
                _emit("stopping", reason="session authorization no longer valid")
                break
            time.sleep(0.5)
    finally:
        heartbeat_stop.set()
        heartbeat_thread.join(timeout=2)
        if heartbeat_thread.is_alive():
            cleanup_errors.append("startup heartbeat thread did not stop within 2s")
        dash_server.should_exit = True
        if owner is not None:
            exposure = _exposure_status(owner)
            if exposure.get("unresolved"):
                _emit("unresolved_exposure", **exposure)
            try:
                owner.close()
            except Exception as exc:
                cleanup_errors.append(f"owner close failed: {exc}")
        try:
            source.disconnect()
        except Exception as exc:
            cleanup_errors.append(f"source disconnect failed: {exc}")
        _dash_thread.join(timeout=5)
        if _dash_thread.is_alive():
            cleanup_errors.append("dashboard thread did not stop within 5s")
        if cleanup_errors:
            _emit("cleanup_failed", errors=cleanup_errors)


def _paper_stop_latched(owner: object) -> str | None:
    copy_snapshot = getattr(owner, "copy_snapshot", None)
    if copy_snapshot is None:
        return None
    try:
        snapshot = copy_snapshot()
    except Exception:
        return None
    session = snapshot.get("session") if isinstance(snapshot, dict) else None
    if not isinstance(session, dict):
        return None
    if session.get("emergency_latched"):
        return "emergency_stop"
    if session.get("graceful_latched"):
        return "graceful_stop"
    return None


def _exposure_status(owner: object | None) -> dict[str, object]:
    """Operational exposure at shutdown. Unresolved positions are reported, never called liquidated."""
    if owner is None:
        return {"unresolved": False, "positions": [], "orders": []}
    snapshot = None
    copy_snapshot = getattr(owner, "copy_snapshot", None)
    if copy_snapshot is not None:
        try:
            snapshot = copy_snapshot()
        except Exception as exc:
            return {"unresolved": True, "reason": f"exposure snapshot unavailable: {exc}"}
    if not isinstance(snapshot, dict):
        return {"unresolved": True, "reason": "exposure snapshot unavailable"}
    positions = [
        item
        for item in list(snapshot.get("positions") or [])
        if isinstance(item, dict) and int(item.get("quantity") or 0) > 0
    ]
    orders = [
        item
        for item in list(snapshot.get("orders") or [])
        if isinstance(item, dict) and not bool(item.get("terminal", False))
    ]
    ledger = snapshot.get("ledger") if isinstance(snapshot.get("ledger"), dict) else {}
    return {
        "unresolved": bool(positions or orders),
        "positions": positions,
        "orders": orders,
        "reserved": ledger.get("reserved"),
        "settled_cash": ledger.get("settled_cash"),
    }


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
    diagnose = sub.add_parser("diagnose")
    diagnose.add_argument("--authorize-read-only", action="store_true")
    diagnose.add_argument("--rounds", type=int, default=5)
    session = sub.add_parser("session")
    session.add_argument("--authorize-read-only", action="store_true")
    session.add_argument(
        "--paper-authorization",
        default=None,
        help="paper_session authorization path to poll (default: OPTIONSBETA_PAPER_AUTHORIZATION_PATH or the session path)",
    )
    session.add_argument("--poll-seconds", type=float, default=5.0)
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
        "diagnose": cmd_diagnose,
        "session": cmd_session,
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
