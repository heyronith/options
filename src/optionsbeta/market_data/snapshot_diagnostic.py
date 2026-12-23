"""Sanitized option-snapshot stage diagnostic.

This module records bounded reason codes around the accepted snapshot path.
It does not change request construction, decoding, normalization, or identity
validation. Output contains counts and stable codes only.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from optionsbeta.activation.authorization import (
    AuthorizationRejected,
    authorization_path_from_env,
    require_session_authorization,
)
from optionsbeta.activation.retention import (
    RetentionRejected,
    attestation_path_from_env,
    evaluate_permissions,
    genuine_execution_permitted,
)
from optionsbeta.activation.review import (
    ReviewRejected,
    current_git_head,
    git_tree_clean,
    parse_activation_review,
    review_path_from_env,
)
from optionsbeta.activation.scope import (
    MAX_DTE,
    MIN_DTE,
    ScopeRejected,
    _validate_contract,
    require_rule_scope,
)
from optionsbeta.broker.webull_read_only import (
    OPTIONS_SNAPSHOT_PATH,
    BrokerDataError,
    IncompleteSnapshotBatchError,
    WebullReadOnlyAdapter,
    _normalize_snapshot,
)
from optionsbeta.config import UniverseConfig, load_config
from optionsbeta.core.clock import SystemClock
from optionsbeta.core.schemas import OptionContract, OptionQuote
from optionsbeta.market_data.discovery import Discovery
from optionsbeta.market_data.local_config import local_values
from optionsbeta.market_data.probe import HOSTS, _clients
from optionsbeta.market_data.rate_limit import Budgets, Endpoint
from optionsbeta.market_data.sdk import Failure, ProviderError, WebullHTTP, classify
from optionsbeta.market_data.sessions import in_session, market_date, regular_session
from optionsbeta.market_data.state import identity
from optionsbeta.market_data.webull_contracts import ContractRequest
from optionsbeta.market_data.webull_stream import snapshot_ids

DIAGNOSTIC_MODE = "read_only_snapshot_diagnostic"
HARD_CAP = datetime(2026, 12, 23, 20, 50, tzinfo=timezone.utc)
AUTH_WAIT_S = 480
WARMUP_S = 60
CLEANUP_RESERVE_S = 15
UNCERTAIN_TRANSPORT = frozenset(
    {
        Failure.TIMEOUT.value,
        Failure.NETWORK.value,
        Failure.UNAVAILABLE.value,
        Failure.OVERLOAD.value,
    }
)
SNAPSHOT_FIELDS = (
    "instrument_id",
    "symbol",
    "quote_time",
    "bid",
    "ask",
    "bid_size",
    "ask_size",
    "price",
    "volume",
    "open_interest",
    "last_trade_time",
    "imp_vol",
    "delta",
    "gamma",
    "theta",
    "vega",
    "rho",
)
TYPE_NAMES = ("null", "bool", "int", "decimal", "float", "str", "list", "dict", "other")
ERROR_PREFIXES = (
    ("missing or invalid string field: ", "missing_or_invalid_string"),
    ("invalid numeric field: ", "invalid_numeric"),
    ("invalid integer field: ", "invalid_integer"),
    ("missing timestamp field: ", "missing_timestamp"),
    ("invalid timestamp field: ", "invalid_timestamp"),
    ("fractional timestamp field: ", "fractional_timestamp"),
)
ERROR_MESSAGES = {
    "option snapshot response must be an array": ("envelope", "not_array", None),
    "option snapshot records must be objects": ("envelope", "record_not_object", None),
    "option snapshot failed schema validation": ("normalization", "schema_validation", None),
    "provider returned a symbol that was not requested": ("adapter_identity", "unrequested_symbol", None),
    "provider returned a duplicate option symbol": ("adapter_identity", "duplicate_symbol", None),
    "provider returned a duplicate instrument identifier": (
        "adapter_identity",
        "duplicate_instrument_id",
        None,
    ),
    "option symbol changed instrument identity": ("adapter_identity", "symbol_identity_changed", None),
    "instrument identifier changed symbol identity": (
        "adapter_identity",
        "instrument_identity_changed",
        None,
    ),
    "identity cache exhausted": ("adapter_identity", "identity_cache_exhausted", None),
}
FORBIDDEN_OUTPUT = re.compile(
    r"(AAPL\d{6}[CP]\d{8}|WEBULL_APP_|BEGIN |account[_-]?id|Bearer )",
    re.IGNORECASE,
)


def value_type(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, Decimal):
        return "decimal"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "str"
    if isinstance(value, list):
        return "list"
    if isinstance(value, dict):
        return "dict"
    return "other"


def top_level_count(body: object) -> int | None:
    if isinstance(body, (list, dict)):
        return len(body)
    return None


def _empty_type_counts() -> dict[str, int]:
    return {name: 0 for name in TYPE_NAMES}


def inspect_snapshot_body(
    body: object,
    requested_symbols: Sequence[str],
    chain_ids: Mapping[str, str],
) -> dict[str, object]:
    """Classify a decoded snapshot body with counts and reason codes only."""
    requested = tuple(requested_symbols)
    requested_set = set(requested)
    report: dict[str, object] = {
        "top_level_type": value_type(body),
        "top_level_count": top_level_count(body),
        "record_object_count": 0,
        "record_non_object_count": 0,
        "unknown_field_count": 0,
        "field_present": {name: 0 for name in SNAPSHOT_FIELDS},
        "field_types": {name: _empty_type_counts() for name in SNAPSHOT_FIELDS},
        "requested_count": len(requested),
        "returned_count": 0,
        "missing_count": len(requested),
        "duplicate_symbol_count": 0,
        "unrequested_symbol_count": 0,
        "duplicate_instrument_count": 0,
        "chain_identity_mismatch_count": 0,
        "chain_identity_match_count": 0,
        "validation_stage": None,
        "validation_field": None,
        "validation_reason": None,
    }
    if not isinstance(body, list):
        report["validation_stage"] = "envelope"
        report["validation_reason"] = "not_array"
        return report

    returned_symbols: list[str] = []
    returned_ids: list[str] = []
    object_count = 0
    non_object = 0
    unknown_fields = 0
    present = Counter({name: 0 for name in SNAPSHOT_FIELDS})
    types = {name: Counter(_empty_type_counts()) for name in SNAPSHOT_FIELDS}

    for record in body:
        if not isinstance(record, Mapping):
            non_object += 1
            if report["validation_reason"] is None:
                report["validation_stage"] = "envelope"
                report["validation_reason"] = "record_not_object"
            continue
        object_count += 1
        unknown_fields += sum(1 for key in record if key not in SNAPSHOT_FIELDS)
        for name in SNAPSHOT_FIELDS:
            if name in record:
                types[name][value_type(record.get(name))] += 1
                if record.get(name) not in (None, ""):
                    present[name] += 1
            else:
                types[name]["null"] += 1
        if report["validation_reason"] is not None:
            continue
        try:
            quote = _normalize_snapshot(record)
        except BrokerDataError as exc:
            stage, reason, field = classify_broker_error(exc)
            if reason == "schema_validation":
                field, reason = schema_reason(record)
            report["validation_stage"] = stage
            report["validation_field"] = field
            report["validation_reason"] = reason
            continue
        returned_symbols.append(quote.symbol)
        returned_ids.append(quote.instrument_id)
        if quote.symbol not in requested_set:
            report["validation_stage"] = "adapter_identity"
            report["validation_reason"] = "unrequested_symbol"
        elif quote.symbol in returned_symbols[:-1]:
            report["validation_stage"] = "adapter_identity"
            report["validation_reason"] = "duplicate_symbol"
        elif quote.instrument_id in returned_ids[:-1]:
            report["validation_stage"] = "adapter_identity"
            report["validation_reason"] = "duplicate_instrument_id"
        elif quote.symbol in chain_ids and chain_ids[quote.symbol] != quote.instrument_id:
            report["chain_identity_mismatch_count"] = int(report["chain_identity_mismatch_count"]) + 1
            if report["validation_reason"] is None:
                report["validation_stage"] = "poller_identity"
                report["validation_reason"] = "chain_instrument_mismatch"
        elif quote.symbol in chain_ids:
            report["chain_identity_match_count"] = int(report["chain_identity_match_count"]) + 1

    unique_symbols = set(returned_symbols)
    report["record_object_count"] = object_count
    report["record_non_object_count"] = non_object
    report["unknown_field_count"] = unknown_fields
    report["field_present"] = dict(present)
    report["field_types"] = {name: dict(counts) for name, counts in types.items()}
    report["returned_count"] = len(returned_symbols)
    report["missing_count"] = sum(1 for symbol in requested if symbol not in unique_symbols)
    report["duplicate_symbol_count"] = len(returned_symbols) - len(unique_symbols)
    report["unrequested_symbol_count"] = sum(1 for symbol in returned_symbols if symbol not in requested_set)
    report["duplicate_instrument_count"] = len(returned_ids) - len(set(returned_ids))
    if report["validation_reason"] is None and report["missing_count"]:
        report["validation_stage"] = "adapter_identity"
        report["validation_reason"] = "incomplete_batch"
    return report


def classify_broker_error(error: BrokerDataError) -> tuple[str, str, str | None]:
    message = str(error)
    mapped = ERROR_MESSAGES.get(message)
    if mapped is not None:
        return mapped
    for prefix, reason in ERROR_PREFIXES:
        if message.startswith(prefix):
            field = message[len(prefix) :]
            if field not in SNAPSHOT_FIELDS:
                field = "unknown_field"
            return "normalization", reason, field
    return "normalization", "broker_data_error", None


def schema_reason(record: Mapping[str, Any]) -> tuple[str | None, str]:
    from optionsbeta.broker.webull_read_only import _optional_decimal

    try:
        bid = _optional_decimal(record, "bid")
        ask = _optional_decimal(record, "ask")
        delta = _optional_decimal(record, "delta")
    except BrokerDataError:
        return None, "schema_validation"
    if bid is not None and ask is not None and ask < bid:
        return "ask", "ask_below_bid"
    if delta is not None and not Decimal("-1") <= delta <= Decimal("1"):
        return "delta", "delta_out_of_range"
    try:
        _normalize_snapshot(record)
    except BrokerDataError:
        return None, "schema_validation"
    except ValidationError:
        return None, "schema_validation"
    return None, "schema_validation"


def bounded_probe_contracts(
    contracts: Sequence[OptionContract],
    *,
    limit: int = 20,
) -> tuple[OptionContract, ...]:
    """Same first-window probe selection used by discovery, without membership."""
    candidates = [contract for contract in contracts if contract.underlying == "AAPL"]
    if limit <= 0 or not candidates:
        return ()
    by_expiry: dict[int, list[OptionContract]] = {}
    for contract in candidates:
        by_expiry.setdefault(contract.expiration_timestamp_ns, []).append(contract)
    for group in by_expiry.values():
        group.sort(key=lambda item: (item.strike, item.instrument_id))
    expiries = sorted(by_expiry)
    ordered: list[OptionContract] = []
    depth = 0
    while len(ordered) < len(candidates):
        added = False
        for expiry in expiries:
            group = by_expiry[expiry]
            if not group:
                continue
            slots = max(1, min(len(group), limit))
            index = (depth * max(1, len(group) // slots)) % len(group)
            candidate = group[index]
            if candidate not in ordered:
                ordered.append(candidate)
                added = True
        if not added:
            for expiry in expiries:
                for candidate in by_expiry[expiry]:
                    if candidate not in ordered:
                        ordered.append(candidate)
            break
        depth += 1
        if depth > len(candidates):
            break
    return tuple(ordered[:limit])


def scoped_universe_config() -> UniverseConfig:
    return UniverseConfig(
        tickers=("AAPL",),
        directions=("CALL", "PUT"),
        min_dte=MIN_DTE,
        max_dte=MAX_DTE,
    )


def validate_diagnostic_contracts(
    contracts: Sequence[OptionContract],
    *,
    now_ns: int,
) -> None:
    if not contracts:
        raise ScopeRejected("diagnostic chain has no eligible AAPL contracts")
    if len(contracts) > 20:
        raise ScopeRejected("diagnostic probe batch cannot exceed 20 contracts")
    for contract in contracts:
        _validate_contract(contract, now_ns=now_ns)


def select_spot_contract(
    contracts: Sequence[OptionContract],
    spot: Decimal,
) -> OptionContract:
    if not contracts:
        raise ValueError("no eligible chain contract")
    return min(
        contracts,
        key=lambda item: (abs(item.strike - spot), item.expiration_timestamp_ns, item.option_symbol),
    )


def fallback_contract(contracts: Sequence[OptionContract]) -> OptionContract:
    if not contracts:
        raise ValueError("no eligible chain contract")
    return min(
        contracts,
        key=lambda item: (item.expiration_timestamp_ns, item.strike, item.option_symbol),
    )


def probe_batch_including(
    probes: Sequence[OptionContract],
    chosen: OptionContract,
) -> tuple[tuple[OptionContract, ...], bool]:
    batch = list(probes[:20])
    if chosen in batch:
        return tuple(batch), False
    if not batch:
        return (chosen,), True
    batch[-1] = chosen
    return tuple(batch), True


class DiagnosticStopped(Exception):
    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True, slots=True)
class DiagnosticWindow:
    deadline_utc: datetime
    session_open_ns: int
    session_close_ns: int


def effective_window(auth_expiry: datetime, now_ns: int) -> DiagnosticWindow:
    session = regular_session(market_date(now_ns))
    if session is None or not session.contains(now_ns):
        raise DiagnosticStopped("snapshot diagnostic requires an open regular session")
    close = datetime.fromtimestamp(session.close_ns / 1_000_000_000, timezone.utc)
    deadline = min(auth_expiry, HARD_CAP, close)
    if datetime.fromtimestamp(now_ns / 1_000_000_000, timezone.utc) >= deadline:
        raise DiagnosticStopped("snapshot diagnostic deadline has passed")
    return DiagnosticWindow(deadline, session.open_ns, session.close_ns)


class DeadlineGuard:
    def __init__(
        self,
        window: DiagnosticWindow,
        *,
        now_ns,
        revalidate=None,
        cleanup_reserve_s: float = CLEANUP_RESERVE_S,
    ) -> None:
        self.window = window
        self._now_ns = now_ns
        self._revalidate = revalidate
        self.cleanup_reserve_s = cleanup_reserve_s

    def remaining_s(self) -> float:
        now = datetime.fromtimestamp(self._now_ns() / 1_000_000_000, timezone.utc)
        return (self.window.deadline_utc - now).total_seconds()

    def check(self, *, reserve_cleanup: bool = True, require_warmup: bool = False) -> None:
        now_ns = self._now_ns()
        if not in_session(now_ns):
            raise DiagnosticStopped("snapshot diagnostic requires an open regular session")
        now = datetime.fromtimestamp(now_ns / 1_000_000_000, timezone.utc)
        if now >= self.window.deadline_utc:
            raise DiagnosticStopped("snapshot diagnostic deadline has passed")
        remaining = self.remaining_s()
        needed = self.cleanup_reserve_s + (WARMUP_S if require_warmup else 0)
        if reserve_cleanup and remaining <= needed:
            raise DiagnosticStopped("insufficient time remains for diagnostic cleanup")
        if self._revalidate is not None:
            self._revalidate()


async def wait_http_idle(http: WebullHTTP, timeout: float) -> bool:
    pending = set(getattr(http, "_pending", ()))
    if not pending:
        return True
    _, stuck = await asyncio.wait(pending, timeout=timeout)
    return not stuck


@dataclass
class SnapshotSink:
    recording: bool = False
    request_construction: str | None = None
    requested_count: int | None = None
    http_status: int | None = None
    provider_category: str | None = None
    decode: str | None = None
    body: object | None = field(default=None, repr=False)

    def begin(self, requested_count: int) -> None:
        self.recording = True
        self.request_construction = "pending"
        self.requested_count = requested_count
        self.http_status = None
        self.provider_category = None
        self.decode = None
        self.body = None

    def finish(self) -> None:
        self.recording = False
        self.body = None

    def note_request(self, path: str, params: Mapping[str, str]) -> None:
        if not self.recording:
            return
        symbols = params.get("symbols", "").split(",") if params.get("symbols") else []
        ok = (
            path == OPTIONS_SNAPSHOT_PATH
            and set(params) == {"symbols", "category"}
            and params.get("category") == "US_OPTION"
            and 1 <= len(symbols) <= 20
            and len(symbols) == len(set(symbols))
            and all(identity(symbol) for symbol in symbols)
        )
        self.request_construction = "ok" if ok else "rejected"
        self.requested_count = len(symbols)

    def note_request_rejected(self) -> None:
        if self.recording:
            self.request_construction = "rejected"

    def note_status(self, status: int) -> None:
        if self.recording:
            self.http_status = status

    def note_provider(self, category: str) -> None:
        if self.recording:
            self.provider_category = category

    def note_decode_ok(self, body: object) -> None:
        if self.recording:
            self.decode = "ok"
            self.body = body

    def note_decode_failed(self) -> None:
        if self.recording:
            self.decode = "failed"
            self.body = None


class RecordingResponse:
    def __init__(self, inner: Any, sink: SnapshotSink) -> None:
        self._inner = inner
        self._sink = sink
        self.status_code = inner.status_code

    def json(self, *, parse_float: type[Decimal]) -> object:
        self._sink.note_status(self.status_code)
        try:
            body = self._inner.json(parse_float=parse_float)
        except Exception:
            self._sink.note_decode_failed()
            raise
        self._sink.note_decode_ok(body)
        return body

    def close(self) -> None:
        self._inner.close()


class RecordingClient:
    def __init__(self, inner: Any, sink: SnapshotSink) -> None:
        self._inner = inner
        self._sink = sink

    def bind_sink(self, sink: SnapshotSink) -> None:
        self._sink = sink

    def set_token(self, token: str) -> None:
        self._inner.set_token(token)

    def get_token(self) -> object:
        getter = getattr(self._inner, "get_token", None)
        return None if getter is None else getter()

    def get_response(self, request: Any) -> Any:
        sink = self._sink
        try:
            response = self._inner.get_response(request)
        except Exception as exc:
            sink.note_provider(classify(exc).value)
            status = getattr(exc, "get_http_status", lambda: None)()
            if isinstance(status, int):
                sink.note_status(status)
            raise
        sink.note_status(getattr(response, "status_code", 0))
        if sink.recording:
            return RecordingResponse(response, sink)
        return response


class DiagnosticTransport:
    def __init__(self, http: WebullHTTP, sink: SnapshotSink) -> None:
        self._http = http
        self._sink = sink

    def bind_sink(self, sink: SnapshotSink) -> None:
        self._sink = sink

    async def get_json(self, path: str, params: Mapping[str, str]) -> object:
        sink = self._sink
        sink.note_request(path, params)
        try:
            return await self._http.get_json(path, params)
        except ValueError:
            sink.note_request_rejected()
            raise
        except ProviderError as exc:
            sink.note_provider(exc.kind.value)
            raise


def sanitized_call_report(
    *,
    label: str,
    sink: SnapshotSink,
    inspection: Mapping[str, object] | None,
    adapter_failure: str | None,
    admitted_count: int,
    poller_mismatch_count: int,
) -> dict[str, object]:
    report = {
        "label": label,
        "request_construction": sink.request_construction,
        "requested_count": sink.requested_count,
        "http_status": sink.http_status,
        "provider_category": sink.provider_category,
        "decode": sink.decode,
        "adapter_failure": adapter_failure,
        "admitted_count": admitted_count,
        "poller_identity_mismatch_count": poller_mismatch_count,
        "inspection": None if inspection is None else dict(inspection),
    }
    assert_sanitized(report)
    return report


def assert_sanitized(payload: object) -> None:
    text = json.dumps(payload, sort_keys=True, default=str)
    if FORBIDDEN_OUTPUT.search(text):
        raise ValueError("diagnostic output failed sanitization")
    if isinstance(payload, Mapping):
        blocked = {"symbols", "token", "account_id", "body", "quote", "quotes"}
        if blocked.intersection(payload):
            raise ValueError("diagnostic output contains a forbidden key")
        for key, value in payload.items():
            if key in {"symbol", "instrument_id", "bid", "ask", "price"} and not isinstance(
                value, (int, dict)
            ):
                raise ValueError("diagnostic output contains a raw market field")
            assert_sanitized(value)
    elif isinstance(payload, list):
        for item in payload:
            assert_sanitized(item)


async def observe_snapshot_call(
    *,
    label: str,
    adapter: WebullReadOnlyAdapter,
    budgets: Budgets,
    sink: SnapshotSink,
    symbols: Sequence[str],
    chain_ids: Mapping[str, str],
    guard: DeadlineGuard | None = None,
) -> dict[str, object]:
    sink.begin(len(symbols))
    adapter_failure = None
    admitted = 0
    poller_mismatch = 0
    quotes: tuple[OptionQuote, ...] = ()

    async def send() -> tuple[OptionQuote, ...]:
        if guard is not None:
            guard.check()
        return await adapter.get_option_snapshots(tuple(symbols))

    try:
        try:
            quotes = await budgets.call(Endpoint.OPTIONS, send)
            admitted = len(quotes)
            poller_mismatch = sum(
                1
                for quote in quotes
                if quote.symbol not in chain_ids or quote.instrument_id != chain_ids[quote.symbol]
            )
            if poller_mismatch:
                adapter_failure = Failure.MALFORMED.value
                admitted = 0
        except IncompleteSnapshotBatchError as exc:
            adapter_failure = Failure.INCOMPLETE.value
            quotes = exc.quotes
            admitted = 0
            poller_mismatch = sum(
                1
                for quote in quotes
                if quote.symbol not in chain_ids or quote.instrument_id != chain_ids[quote.symbol]
            )
        except ProviderError as exc:
            adapter_failure = exc.kind.value
        except (BrokerDataError, ValueError) as exc:
            adapter_failure = classify(exc).value
        inspection = None if sink.body is None else inspect_snapshot_body(sink.body, symbols, chain_ids)
        return sanitized_call_report(
            label=label,
            sink=sink,
            inspection=inspection,
            adapter_failure=adapter_failure,
            admitted_count=admitted,
            poller_mismatch_count=poller_mismatch,
        )
    finally:
        sink.finish()


def _refuse(message: str, **extra: object) -> None:
    payload = {"status": "NO-GO", "reason": message, "live_routing": False, "go": False, **extra}
    assert_sanitized(payload)
    print(json.dumps(payload, sort_keys=True))
    raise SystemExit(2)


def _load_credentials() -> str:
    names = ("WEBULL_APP_KEY", "WEBULL_APP_SECRET")
    if all(os.environ.get(name) for name in names):
        return "process_environment"
    configured = os.environ.get("OPTIONSBETA_CREDENTIAL_FILE", "").strip()
    path = Path(configured) if configured else Path(".env")
    if not path.is_file():
        _refuse("credential failure: Webull credentials are missing")
    try:
        values = local_values(path)
    except ProviderError:
        _refuse("credential failure: credential file could not be read")
    for name in names:
        if not os.environ.get(name):
            os.environ[name] = values[name]
    if not all(os.environ.get(name) for name in names):
        _refuse("credential failure: Webull credentials are incomplete")
    return "credential_file"


def _revalidate_review_and_auth() -> None:
    require_session_authorization(
        authorization_path_from_env() or None,
        mode=DIAGNOSTIC_MODE,
    )
    parse_activation_review(review_path_from_env() or None, git_head=current_git_head())


def _require_gates(*, authorize: bool) -> DiagnosticWindow:
    if not authorize:
        _refuse("snapshot diagnostic requires --authorize-read-only")
    clock = SystemClock()
    permissions = None
    try:
        auth = require_session_authorization(
            authorization_path_from_env() or None,
            mode=DIAGNOSTIC_MODE,
        )
        parse_activation_review(review_path_from_env() or None, git_head=current_git_head())
        permissions = evaluate_permissions(attestation_path=attestation_path_from_env() or None)
        require_rule_scope(now_ns=clock.utc_now_ns(), shortlist=())
        window = effective_window(auth.expires_utc, clock.utc_now_ns())
    except (AuthorizationRejected, ReviewRejected, RetentionRejected, ScopeRejected, DiagnosticStopped) as exc:
        _refuse(str(exc) if not isinstance(exc, DiagnosticStopped) else exc.reason)
    if permissions is None:
        _refuse("snapshot diagnostic permissions are unavailable")
    if not genuine_execution_permitted(permissions):
        _refuse(permissions.limitation)
    if not git_tree_clean():
        _refuse("snapshot diagnostic requires a clean git tree")
    if auth.expires_utc > HARD_CAP:
        _refuse("snapshot diagnostic authorization expiry must be no later than 2026-12-23T20:50:00Z")
    config = load_config("config/system.yaml")
    if (
        config.execution.live_trading_enabled
        or config.execution.order_submission_enabled
        or config.execution.paper_submission_enabled
        or config.storage.allow_real_market_persistence
    ):
        _refuse("order submission, live trading, and market-data persistence must stay disabled")
    guard = DeadlineGuard(window, now_ns=clock.utc_now_ns, revalidate=_revalidate_review_and_auth)
    try:
        guard.check(require_warmup=True)
    except (AuthorizationRejected, ReviewRejected, DiagnosticStopped) as exc:
        _refuse(exc.reason if isinstance(exc, DiagnosticStopped) else str(exc))
    return window


async def guarded_call(guard: DeadlineGuard, budgets: Budgets, endpoint: Endpoint, operation):
    async def send():
        guard.check()
        return await operation()

    guard.check()
    return await budgets.call(endpoint, send)


async def _verify_session(http: WebullHTTP, budgets: Budgets, guard: DeadlineGuard) -> str:
    guard.check(require_warmup=True)
    await budgets.warmup()
    needs_app = await guarded_call(guard, budgets, Endpoint.CONFIG, http.check_config)
    if not needs_app:
        guard.check()
        _revalidate_review_and_auth()
        return "session_verified_no_app_check"
    pending = await guarded_call(guard, budgets, Endpoint.LOGIN, http.verify_session)
    if pending:
        print('{"status":"verification_pending"}', flush=True)
    wait_s = min(AUTH_WAIT_S, max(0.0, guard.remaining_s() - guard.cleanup_reserve_s))
    deadline = asyncio.get_running_loop().time() + wait_s
    while pending:
        guard.check()
        if asyncio.get_running_loop().time() >= deadline:
            raise ProviderError(Failure.AUTHENTICATION)
        await budgets.sleep(5)
        pending = await guarded_call(
            guard,
            budgets,
            Endpoint.VERIFY,
            partial(http.verify_session, pending),
        )
    guard.check()
    _revalidate_review_and_auth()
    return "session_verified"


async def run_diagnostic(window: DiagnosticWindow) -> dict[str, object]:
    clock = SystemClock()
    guard = DeadlineGuard(window, now_ns=clock.utc_now_ns, revalidate=_revalidate_review_and_auth)
    budgets = Budgets(clock, environment="production")
    idle_sink = SnapshotSink()
    http_plain, _stream = _clients("production", "AAPL", "US_STOCK", budgets, os.getenv)
    recording = RecordingClient(http_plain._client, idle_sink)
    http = WebullHTTP(recording)
    transport = DiagnosticTransport(http, idle_sink)
    adapter = WebullReadOnlyAdapter(transport)
    result: dict[str, object] = {
        "status": "completed",
        "go": False,
        "live_routing": False,
        "environment": "production",
        "git_head": current_git_head(),
        "chain_contract_count": 0,
        "probe_count": 0,
        "selection": None,
        "liquidity": "unverified",
        "batch_replaced_one": False,
        "stock_snapshot": None,
        "authentication": None,
        "single": None,
        "batch": None,
        "scope_min_dte": MIN_DTE,
        "scope_max_dte": MAX_DTE,
    }

    def bind(sink: SnapshotSink) -> None:
        recording.bind_sink(sink)
        transport.bind_sink(sink)

    try:
        result["authentication"] = await _verify_session(http, budgets, guard)

        async def fetch(page: ContractRequest) -> object:
            return await guarded_call(guard, budgets, Endpoint.CONTRACTS, lambda: http.contracts(page))

        universe = await Discovery(scoped_universe_config(), fetch).refresh(clock.utc_now_ns())
        result["chain_contract_count"] = len(universe.contracts)
        if not universe.contracts:
            raise ProviderError(Failure.INCOMPLETE)
        for contract in universe.contracts:
            _validate_contract(contract, now_ns=clock.utc_now_ns())
        probes = bounded_probe_contracts(universe.contracts, limit=20)
        validate_diagnostic_contracts(probes, now_ns=clock.utc_now_ns())
        result["probe_count"] = len(probes)
        spot = None
        try:
            rows = await guarded_call(
                guard,
                budgets,
                Endpoint.STOCKS,
                lambda: http.stocks(("AAPL",), "US_STOCK"),
            )
            snapshot_ids(("AAPL",), rows)
            price = rows[0]["price"]
            if isinstance(price, str) and Decimal(price) > 0:
                spot = Decimal(price)
                result["stock_snapshot"] = "ok"
        except Exception as exc:
            result["stock_snapshot"] = classify(exc).value
        if spot is None:
            chosen = fallback_contract(universe.contracts)
            result["selection"] = "fallback_nearest_expiry_strike_symbol"
            if result["stock_snapshot"] is None:
                result["stock_snapshot"] = "unavailable"
        else:
            chosen = select_spot_contract(universe.contracts, spot)
            result["selection"] = "nearest_spot_full_chain"
        _validate_contract(chosen, now_ns=clock.utc_now_ns())
        batch, replaced = probe_batch_including(probes, chosen)
        validate_diagnostic_contracts(batch, now_ns=clock.utc_now_ns())
        result["batch_replaced_one"] = replaced
        chain_ids = {contract.option_symbol: contract.instrument_id for contract in universe.contracts}
        single_sink = SnapshotSink()
        bind(single_sink)
        guard.check()
        result["single"] = await observe_snapshot_call(
            label="single",
            adapter=adapter,
            budgets=budgets,
            sink=single_sink,
            symbols=(chosen.option_symbol,),
            chain_ids=chain_ids,
            guard=guard,
        )
        idle = await wait_http_idle(http, timeout=http._timeout)
        single = result["single"]
        uncertain = (
            not idle
            or (
                isinstance(single, dict)
                and single.get("adapter_failure") in UNCERTAIN_TRANSPORT
            )
        )
        if uncertain:
            result["status"] = "snapshot_failure_classified"
            result["batch"] = {"label": "batch", "skipped": "prior_transport_uncertain"}
        else:
            batch_sink = SnapshotSink()
            bind(batch_sink)
            guard.check()
            result["batch"] = await observe_snapshot_call(
                label="batch",
                adapter=adapter,
                budgets=budgets,
                sink=batch_sink,
                symbols=tuple(contract.option_symbol for contract in batch),
                chain_ids=chain_ids,
                guard=guard,
            )
            await wait_http_idle(http, timeout=http._timeout)
            batch_report = result["batch"]
            if (
                isinstance(single, dict)
                and isinstance(batch_report, dict)
                and single.get("adapter_failure") is None
                and batch_report.get("adapter_failure") is None
                and single.get("poller_identity_mismatch_count") == 0
                and batch_report.get("poller_identity_mismatch_count") == 0
            ):
                result["status"] = "snapshots_validated"
            else:
                result["status"] = "snapshot_failure_classified"
    except DiagnosticStopped as exc:
        result["status"] = "aborted"
        result["failure"] = exc.reason
    except Exception as exc:
        result["status"] = "aborted"
        result["failure"] = classify(exc).value
    finally:
        idle_sink.finish()
        recording.bind_sink(idle_sink)
        transport.bind_sink(idle_sink)
        try:
            guard.check(reserve_cleanup=False)
        except DiagnosticStopped:
            pass
        await http.close()
        await http_plain.close()
    assert_sanitized(result)
    return result


def run_cli(*, authorize: bool) -> None:
    window = _require_gates(authorize=authorize)
    credential_source = _load_credentials()
    previous = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        result = asyncio.run(run_diagnostic(window))
    except Exception as exc:
        _refuse("snapshot diagnostic aborted", failure=classify(exc).value)
    finally:
        logging.disable(previous)
    result["credential_source"] = credential_source
    result["note"] = "sanitized snapshot diagnostic only; not paper GO"
    assert_sanitized(result)
    print(json.dumps(result, sort_keys=True))
    if result.get("status") != "snapshots_validated":
        raise SystemExit(2)
