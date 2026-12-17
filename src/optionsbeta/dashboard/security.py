"""Local dashboard security. Loopback bind, token, Origin, Host, and CSRF."""

from __future__ import annotations

import os
import secrets
from dataclasses import dataclass, field


LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class DashboardAuthError(PermissionError):
    """Dashboard request failed a local security check."""


@dataclass
class DashboardSecurity:
    bind_host: str
    bind_port: int
    token: str | None
    csrf_tokens: set[str] = field(default_factory=set)

    def allowed_origins(self) -> frozenset[str]:
        hosts = ("127.0.0.1", "localhost")
        ports = {self.bind_port, 5173}
        return frozenset(f"http://{host}:{port}" for host in hosts for port in ports)

    def issue_csrf(self) -> str:
        token = secrets.token_urlsafe(32)
        self.csrf_tokens.add(token)
        if len(self.csrf_tokens) > 64:
            self.csrf_tokens = set(list(self.csrf_tokens)[-32:])
        return token

    def require_loopback_host(self, host_header: str | None) -> None:
        host = (host_header or "").split(":", 1)[0].strip().lower()
        if host not in LOOPBACK_HOSTS:
            raise DashboardAuthError("dashboard host must be loopback")

    def require_origin(self, origin: str | None, *, required: bool) -> None:
        if origin is None:
            if required:
                raise DashboardAuthError("origin is required")
            return
        if origin not in self.allowed_origins():
            raise DashboardAuthError("origin is not allowed")

    def require_read(self, *, authorization: str | None) -> None:
        expected = self.token if self.token is not None else os.environ.get("OPTIONSBETA_DASHBOARD_TOKEN")
        if not expected:
            raise DashboardAuthError("dashboard read token is not configured")
        prefix = "Bearer "
        if authorization is None or not authorization.startswith(prefix):
            raise DashboardAuthError("bearer token required")
        if not secrets.compare_digest(authorization[len(prefix) :], expected):
            raise DashboardAuthError("bearer token rejected")

    def require_mutation(self, *, authorization: str | None, csrf: str | None) -> None:
        expected = self.token if self.token is not None else os.environ.get("OPTIONSBETA_DASHBOARD_TOKEN")
        if not expected:
            raise DashboardAuthError("dashboard mutation token is not configured")
        prefix = "Bearer "
        if authorization is None or not authorization.startswith(prefix):
            raise DashboardAuthError("bearer token required")
        if not secrets.compare_digest(authorization[len(prefix) :], expected):
            raise DashboardAuthError("bearer token rejected")
        if csrf is None or csrf not in self.csrf_tokens:
            raise DashboardAuthError("csrf token rejected")

    def require_websocket(self, *, origin: str | None, host: str | None, token: str | None) -> None:
        self.require_loopback_host(host)
        self.require_origin(origin, required=True)
        expected = self.token if self.token is not None else os.environ.get("OPTIONSBETA_DASHBOARD_TOKEN")
        if not expected or token is None or not secrets.compare_digest(token, expected):
            raise DashboardAuthError("websocket token rejected")

    def require_websocket_transport(self, *, origin: str | None, host: str | None) -> None:
        self.require_loopback_host(host)
        self.require_origin(origin, required=True)
