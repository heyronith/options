"""Authenticated loopback IPC to the authoritative dashboard owner."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from typing import Any

from optionsbeta.config import load_config


class OwnerUnavailable(RuntimeError):
    """The authoritative owner is not reachable."""


def _base_url() -> str:
    config = load_config("config/system.yaml")
    host = config.dashboard.bind_host
    if host == "localhost":
        host = "127.0.0.1"
    return f"http://{host}:{config.dashboard.bind_port}"


def _token() -> str:
    token = os.environ.get("OPTIONSBETA_DASHBOARD_TOKEN", "").strip()
    if not token:
        raise OwnerUnavailable("dashboard token is not configured")
    return token


def _request(method: str, path: str, *, body: dict[str, object] | None = None, csrf: str | None = None) -> dict[str, Any]:
    headers = {
        "Host": f"127.0.0.1:{load_config('config/system.yaml').dashboard.bind_port}",
        "Origin": _base_url(),
        "Authorization": f"Bearer {_token()}",
        "Accept": "application/json",
    }
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    if csrf is not None:
        headers["X-CSRF-Token"] = csrf
    request = urllib.request.Request(_base_url() + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=8) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
        raise OwnerUnavailable("authoritative owner is unavailable") from exc
    if not isinstance(payload, dict):
        raise OwnerUnavailable("owner response is malformed")
    return payload


def owner_snapshot() -> dict[str, Any]:
    return _request("GET", "/api/snapshot")


def owner_command(payload: dict[str, object]) -> dict[str, Any]:
    session = _request("GET", "/api/session")
    csrf = session.get("csrf")
    if not isinstance(csrf, str) or not csrf:
        raise OwnerUnavailable("owner csrf token is unavailable")
    return _request("POST", "/api/commands", body=payload, csrf=csrf)
