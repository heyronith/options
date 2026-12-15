"""Minimal SQLite operational journal with durable ack and size caps."""

from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from optionsbeta.storage.budgets import (
    BudgetExceeded,
    StorageBudgets,
    ensure_free_space,
    ensure_path_within_cap,
)
from optionsbeta.storage.rights import Provenance, RightsFence, Sink

_MIGRATIONS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "20261215_001_init",
        (
            """
            CREATE TABLE system_state (
                key TEXT PRIMARY KEY NOT NULL,
                value TEXT NOT NULL,
                updated_ns INTEGER NOT NULL
            )
            """,
            """
            CREATE TABLE event_journal (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_key TEXT NOT NULL UNIQUE,
                kind TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                provenance TEXT NOT NULL,
                trust_token TEXT,
                created_ns INTEGER NOT NULL
            )
            """,
            """
            CREATE TABLE risk_decisions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                decision_id TEXT NOT NULL UNIQUE,
                payload_json TEXT NOT NULL,
                created_ns INTEGER NOT NULL
            )
            """,
            """
            CREATE TABLE accounts (
                account_id TEXT PRIMARY KEY NOT NULL,
                payload_json TEXT NOT NULL,
                updated_ns INTEGER NOT NULL
            )
            """,
            """
            CREATE TABLE capital_reservations (
                reservation_id TEXT PRIMARY KEY NOT NULL,
                payload_json TEXT NOT NULL,
                updated_ns INTEGER NOT NULL
            )
            """,
        ),
    ),
)


@dataclass(frozen=True, slots=True)
class JournalAck:
    event_key: str
    rowid: int
    created_ns: int


class OperationalJournalUnavailable(RuntimeError):
    """Operational journal cannot accept critical records."""


class SqliteOperationalStore:
    """Single-writer operational lane. Never drops critical records."""

    def __init__(
        self,
        path: Path,
        *,
        fence: RightsFence,
        budgets: StorageBudgets | None = None,
    ) -> None:
        self._path = Path(path)
        self._fence = fence
        self._budgets = budgets or StorageBudgets()
        self._conn: sqlite3.Connection | None = None

    @property
    def path(self) -> Path:
        return self._path

    def open(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        ensure_free_space(self._path.parent, self._budgets)
        self._conn = sqlite3.connect(self._path, isolation_level=None)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA temp_store=MEMORY")
        self._apply_migrations()
        self._enforce_size_cap()

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def __enter__(self) -> SqliteOperationalStore:
        self.open()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _require(self) -> sqlite3.Connection:
        if self._conn is None:
            raise OperationalJournalUnavailable("operational journal is not open")
        return self._conn

    def _apply_migrations(self) -> None:
        conn = self._require()
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                migration_id TEXT PRIMARY KEY NOT NULL,
                applied_ns INTEGER NOT NULL
            )
            """
        )
        applied = {
            row[0]
            for row in conn.execute("SELECT migration_id FROM schema_migrations").fetchall()
        }
        for migration_id, statements in _MIGRATIONS:
            if migration_id in applied:
                continue
            conn.execute("BEGIN IMMEDIATE")
            try:
                for statement in statements:
                    conn.execute(statement)
                conn.execute(
                    "INSERT INTO schema_migrations(migration_id, applied_ns) VALUES (?, ?)",
                    (migration_id, time.time_ns()),
                )
                conn.execute("COMMIT")
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

    def _enforce_size_cap(self) -> None:
        total = 0
        for candidate in (
            self._path,
            Path(f"{self._path}-wal"),
            Path(f"{self._path}-shm"),
        ):
            if candidate.exists():
                total += candidate.stat().st_size
        if total > self._budgets.sqlite_max_bytes:
            raise BudgetExceeded(
                f"sqlite aggregate size {total} exceeds cap {self._budgets.sqlite_max_bytes}"
            )

    def durable_append(
        self,
        *,
        event_key: str,
        kind: str,
        payload_json: str,
        provenance: Provenance,
        trust_token: str | None = None,
    ) -> JournalAck:
        """Persist one critical record and durable-ack before returning."""
        self._fence.allow_persist(provenance, Sink.SQLITE, trust_token=trust_token)
        conn = self._require()
        ensure_free_space(self._path.parent, self._budgets)
        created_ns = time.time_ns()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                INSERT INTO event_journal(
                    event_key, kind, payload_json, provenance, trust_token, created_ns
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    event_key,
                    kind,
                    payload_json,
                    provenance.value,
                    trust_token,
                    created_ns,
                ),
            )
            conn.execute("COMMIT")
            # synchronous=FULL makes COMMIT durable on this connection.
            conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            self._enforce_size_cap()
            return JournalAck(event_key=event_key, rowid=int(cur.lastrowid), created_ns=created_ns)
        except BudgetExceeded:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise OperationalJournalUnavailable(str(exc)) from exc

    def get_event(self, event_key: str) -> dict[str, Any] | None:
        conn = self._require()
        row = conn.execute(
            """
            SELECT event_key, kind, payload_json, provenance, trust_token, created_ns
            FROM event_journal WHERE event_key = ?
            """,
            (event_key,),
        ).fetchone()
        if row is None:
            return None
        return {
            "event_key": row[0],
            "kind": row[1],
            "payload_json": row[2],
            "provenance": row[3],
            "trust_token": row[4],
            "created_ns": row[5],
        }

    def set_state(self, key: str, value: str) -> None:
        conn = self._require()
        # system_state is operational metadata; treat as trusted-synthetic only via empty payload path
        # Callers must not store market observations here.
        if "bid" in value.lower() or "ask" in value.lower():
            raise RightsDeniedMarketShape("system_state must not store market bid/ask payloads")
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                INSERT INTO system_state(key, value, updated_ns) VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_ns=excluded.updated_ns
                """,
                (key, value, time.time_ns()),
            )
            conn.execute("COMMIT")
        except sqlite3.Error:
            conn.execute("ROLLBACK")
            raise


class RightsDeniedMarketShape(ValueError):
    """Defensive rejection of market-shaped operational state payloads."""
