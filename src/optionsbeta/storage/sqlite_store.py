"""Minimal SQLite operational journal with durable ack and preventive caps."""

from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

from optionsbeta.storage.budgets import (
    BudgetExceeded,
    DurableCommitPressure,
    StorageBudgets,
    ensure_free_space,
)
from optionsbeta.storage.operational_seal import (
    operational_journal_material,
    operational_state_material,
)
from optionsbeta.storage.rights import Provenance, RightsDenied, RightsFence, Sink, content_seal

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
                created_ns INTEGER NOT NULL,
                status TEXT NOT NULL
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

# Conservative page/WAL headroom multiplier for preventive reservation.
_WAL_HEADROOM = 8
_PAGE_SLACK = 8192


class JournalStatus(StrEnum):
    COMMITTED = "committed"
    FAILED = "failed"
    UNKNOWN = "unknown"


class OperationalStateKey(StrEnum):
    MODE = "mode"
    GENERATION = "generation"
    CHECKPOINT = "checkpoint"
    LAST_GAP = "last_gap"


_ALLOWED_STATE: dict[OperationalStateKey, set[str]] = {
    OperationalStateKey.MODE: {"offline_replay", "paper", "shadow"},
    OperationalStateKey.GENERATION: set(),
    OperationalStateKey.CHECKPOINT: set(),
    OperationalStateKey.LAST_GAP: set(),
}


@dataclass(frozen=True, slots=True)
class JournalAck:
    event_key: str
    rowid: int
    created_ns: int
    status: JournalStatus


class OperationalJournalUnavailable(RuntimeError):
    """Operational journal cannot accept critical records."""


class JournalConflict(OperationalJournalUnavailable):
    """Same event_key with different kind/payload — fail closed."""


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
        self._ownership = None
        self._owns_catalog = False
        self._owner_root = (self._path.parent / f".ops-{self._path.name}").resolve()

    @property
    def path(self) -> Path:
        return self._path

    def _bind_catalog_owner(self) -> None:
        from optionsbeta.storage.root_lock import acquire_root_ownership, owner_holds

        catalog = self._fence.catalog
        existing = catalog._owner_root
        if existing is not None and owner_holds(existing):
            self._owns_catalog = False
            if catalog.seal_count or catalog._dirty:
                catalog.flush()
            return
        self._ownership = acquire_root_ownership(self._owner_root)
        catalog.bind_owner(self._owner_root)
        self._owns_catalog = True
        if catalog.seal_count or catalog._dirty:
            catalog.flush()

    def open(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        ensure_free_space(self._path.parent, self._budgets, projected_write_bytes=_PAGE_SLACK)
        self._bind_catalog_owner()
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
        if self._owns_catalog:
            try:
                self._fence.catalog.flush()
            except Exception:
                pass
            self._fence.catalog.unbind_owner()
            if self._ownership is not None:
                from optionsbeta.storage.root_lock import release_root_ownership

                release_root_ownership(self._ownership)
                self._ownership = None
            self._owns_catalog = False

    def __enter__(self) -> SqliteOperationalStore:
        self.open()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _require(self) -> sqlite3.Connection:
        if self._conn is None:
            raise OperationalJournalUnavailable("operational journal is not open")
        return self._conn

    def _aggregate_size(self) -> int:
        total = 0
        for candidate in (
            self._path,
            Path(f"{self._path}-wal"),
            Path(f"{self._path}-shm"),
        ):
            if candidate.exists():
                total += candidate.stat().st_size
        return total

    def _enforce_size_cap(self) -> None:
        total = self._aggregate_size()
        if total > self._budgets.sqlite_max_bytes:
            raise BudgetExceeded(
                f"sqlite aggregate size {total} exceeds cap {self._budgets.sqlite_max_bytes}"
            )

    def _reserve_write(self, approx_bytes: int) -> None:
        projected = approx_bytes * _WAL_HEADROOM + _PAGE_SLACK
        ensure_free_space(
            self._path.parent,
            self._budgets,
            projected_write_bytes=projected,
        )
        if self._aggregate_size() + projected > self._budgets.sqlite_max_bytes:
            raise BudgetExceeded("sqlite write reservation would exceed cap")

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

    def durable_append(
        self,
        *,
        event_key: str,
        kind: str,
        payload_json: str,
        provenance: Provenance,
        trust_token: str | None = None,
    ) -> JournalAck:
        """Persist one critical record and durable-ack before returning.

        Reconciles by exact identity (key + kind + payload). Conflicting reuse
        fail-closes. Never downgrades a COMMITTED row to FAILED.
        """
        if len(payload_json) > 4096:
            raise ValueError("operational payload too large")
        material = operational_journal_material(
            kind=kind, payload_json=payload_json, provenance=provenance
        )
        if trust_token is None or content_seal(material) != trust_token:
            raise RightsDenied("operational journal seal does not match kind/payload")
        self._fence.allow_persist(provenance, Sink.SQLITE, trust_token=trust_token)
        conn = self._require()
        existing = self.get_event(event_key)
        if existing is not None:
            if existing["status"] == JournalStatus.COMMITTED.value:
                if (
                    existing["kind"] != kind
                    or existing["payload_json"] != payload_json
                ):
                    raise JournalConflict(
                        f"event_key {event_key!r} committed with different identity"
                    )
                return JournalAck(
                    event_key=event_key,
                    rowid=int(existing["id"]),
                    created_ns=int(existing["created_ns"]),
                    status=JournalStatus.COMMITTED,
                )
        self._reserve_write(len(payload_json) + 512)
        created_ns = time.time_ns()
        committed = False
        rowid = 0
        try:
            conn.execute("BEGIN IMMEDIATE")
            if existing is not None and existing["status"] == JournalStatus.FAILED.value:
                conn.execute("DELETE FROM event_journal WHERE event_key = ?", (event_key,))
            cur = conn.execute(
                """
                INSERT INTO event_journal(
                    event_key, kind, payload_json, provenance, trust_token, created_ns, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_key,
                    kind,
                    payload_json,
                    provenance.value,
                    trust_token,
                    created_ns,
                    JournalStatus.COMMITTED.value,
                ),
            )
            conn.execute("COMMIT")
            committed = True
            rowid = int(cur.lastrowid)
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
            self._record_failed_if_safe(
                event_key=event_key,
                kind=kind,
                payload_json=payload_json,
                provenance=provenance,
                trust_token=trust_token,
                created_ns=created_ns,
            )
            raise OperationalJournalUnavailable(str(exc)) from exc

        ack = JournalAck(
            event_key=event_key,
            rowid=rowid,
            created_ns=created_ns,
            status=JournalStatus.COMMITTED,
        )
        try:
            conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            self._enforce_size_cap()
        except BudgetExceeded as exc:
            # Durable commit already happened — report pressure distinctly.
            raise DurableCommitPressure(str(exc), durable=True) from exc
        if not committed:
            return JournalAck(
                event_key=event_key,
                rowid=-1,
                created_ns=created_ns,
                status=JournalStatus.UNKNOWN,
            )
        return ack

    def _record_failed_if_safe(
        self,
        *,
        event_key: str,
        kind: str,
        payload_json: str,
        provenance: Provenance,
        trust_token: str | None,
        created_ns: int,
    ) -> None:
        """Record FAILED only when no COMMITTED row exists for the key."""
        conn = self._require()
        try:
            current = self.get_event(event_key)
            if current is not None and current["status"] == JournalStatus.COMMITTED.value:
                return
            conn.execute("BEGIN IMMEDIATE")
            current = self.get_event(event_key)
            if current is not None and current["status"] == JournalStatus.COMMITTED.value:
                conn.execute("ROLLBACK")
                return
            conn.execute(
                """
                INSERT INTO event_journal(
                    event_key, kind, payload_json, provenance, trust_token, created_ns, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_key) DO UPDATE SET
                    status=excluded.status,
                    kind=excluded.kind,
                    payload_json=excluded.payload_json
                WHERE event_journal.status != 'committed'
                """,
                (
                    event_key,
                    kind,
                    payload_json,
                    provenance.value,
                    trust_token,
                    created_ns,
                    JournalStatus.FAILED.value,
                ),
            )
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass

    def list_events(self) -> tuple[dict[str, Any], ...]:
        conn = self._require()
        rows = conn.execute(
            """
            SELECT id, event_key, kind, payload_json, provenance, trust_token, created_ns, status
            FROM event_journal
            WHERE status = ?
            ORDER BY id ASC
            """,
            (JournalStatus.COMMITTED.value,),
        ).fetchall()
        return tuple(
            {
                "id": row[0],
                "event_key": row[1],
                "kind": row[2],
                "payload_json": row[3],
                "provenance": row[4],
                "trust_token": row[5],
                "created_ns": row[6],
                "status": row[7],
            }
            for row in rows
        )

    def get_event(self, event_key: str) -> dict[str, Any] | None:
        conn = self._require()
        row = conn.execute(
            """
            SELECT id, event_key, kind, payload_json, provenance, trust_token, created_ns, status
            FROM event_journal WHERE event_key = ?
            """,
            (event_key,),
        ).fetchone()
        if row is None:
            return None
        return {
            "id": row[0],
            "event_key": row[1],
            "kind": row[2],
            "payload_json": row[3],
            "provenance": row[4],
            "trust_token": row[5],
            "created_ns": row[6],
            "status": row[7],
        }

    def set_state(
        self,
        key: OperationalStateKey,
        value: str,
        *,
        provenance: Provenance,
        trust_token: str | None,
    ) -> None:
        """Typed bounded operational metadata only — never market payloads."""
        if not isinstance(key, OperationalStateKey):
            raise ValueError("system_state key must be OperationalStateKey")
        if not isinstance(value, str) or not value or len(value) > 64 or not value.isascii():
            raise ValueError("system_state value must be a short ASCII string")
        allowed = _ALLOWED_STATE[key]
        if allowed and value not in allowed:
            raise ValueError(f"invalid value for {key.value}")
        if key is OperationalStateKey.GENERATION and not value.isdigit():
            raise ValueError("generation must be digits")
        if any(token in value.lower() for token in ("bid", "ask", "quote", "strike", "option")):
            raise ValueError("system_state must not contain market-shaped tokens")
        material = operational_state_material(
            key=key.value, value=value, provenance=provenance
        )
        if trust_token is None or content_seal(material) != trust_token:
            raise RightsDenied("operational state seal does not match key/value")
        self._fence.allow_persist(provenance, Sink.SQLITE, trust_token=trust_token)
        self._reserve_write(len(value) + 128)
        conn = self._require()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                INSERT INTO system_state(key, value, updated_ns) VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_ns=excluded.updated_ns
                """,
                (key.value, value, time.time_ns()),
            )
            conn.execute("COMMIT")
            try:
                self._enforce_size_cap()
            except BudgetExceeded as exc:
                raise DurableCommitPressure(str(exc), durable=True) from exc
        except DurableCommitPressure:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def get_state(self, key: OperationalStateKey) -> str | None:
        conn = self._require()
        row = conn.execute(
            "SELECT value FROM system_state WHERE key = ?",
            (key.value,),
        ).fetchone()
        return None if row is None else str(row[0])
