"""Optional distributed task lease for cross-process duplicate-execution defense.

The in-process execution lock in ``RunTaskHandler`` prevents a single process
from running the same task twice concurrently. In a multi-process / multi-node
deployment that lock does not help: two workers could both pick up duplicate
RunTask messages for the same task and execute its side effect concurrently.

This module adds an opt-in, DB-backed lease so that across processes only one
worker executes a given task at a time. It is **disabled by default** — when off,
behavior is identical to before. It is a *window-narrowing* mechanism, not a
correctness guarantee: a worker can still crash after committing a side effect
but before releasing the lease (another worker then runs the task once the lease has expired),
so tasks with external side effects should still be idempotent.

A holder extends its leases every third of the TTL while their tasks run. A
holder that cannot extend a lease for two thirds of the TTL can lose it to
another worker. A worker that stops without releasing leaves each lease valid
for at most one TTL.

The lease table is created on demand (same pattern as the queue/DLQ tables), so
enabling the feature requires no migration.
"""

from __future__ import annotations

import sqlite3
import uuid
from typing import TYPE_CHECKING

from stabilize.persistence.factory import detect_backend
from stabilize.persistence.task_lease_renewal import LeaseRenewer
from stabilize.persistence.tenancy import refuse_foreign_row

if TYPE_CHECKING:
    from stabilize.persistence.borrow import EngineBorrower
    from stabilize.persistence.store import WorkflowStore


class TaskLeaseUnavailableError(RuntimeError):
    """Raised when leasing was requested but cannot be provided.

    Setting STABILIZE_TASK_LEASE asks for single-execution across processes.
    Substituting no leasing for the leasing that was asked for would let a task
    with external side effects run twice while the operator believed otherwise,
    so the request fails rather than degrades.
    """


SQLITE_NOW_MS = "CAST(ROUND((julianday('now') - 2440587.5) * 86400000.0) AS INTEGER)"
POSTGRES_NOW_MS = "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint"


class TaskLeaseManager:
    """Acquire/release short-lived leases on task execution across processes.

    Args:
        store: The workflow store (used for its connection/pool and backend).
        owner: Stable identifier for this worker/process. Defaults to a random
            per-instance id.
        ttl_seconds: How long a lease stays valid after its holder last extended it.
            The holder extends each lease it has acquired every third of this until
            it releases the lease or is closed, so the TTL bounds how long a lease
            outlives a holder that stopped without releasing it.
    """

    def __init__(
        self,
        store: WorkflowStore,
        owner: str | None = None,
        ttl_seconds: float = 300.0,
    ) -> None:
        self._store = store
        self.owner = owner or f"worker-{uuid.uuid4()}"
        self.ttl_ms = int(ttl_seconds * 1000)
        self._backend = detect_backend(getattr(store, "connection_string", "sqlite"))
        self._tenant: str = getattr(store, "tenant", "")
        self._ensure_table()
        self._renewer = LeaseRenewer(self.renew, ttl_seconds, self.owner)

    def close(self) -> None:
        """Stop extending held leases. They stay in the table and expire after the TTL."""
        self._renewer.close()

    # -- table management ---------------------------------------------------

    def _sqlite_connection(self) -> sqlite3.Connection:
        from stabilize.persistence.sqlite import SqliteWorkflowStore

        if not isinstance(self._store, SqliteWorkflowStore):
            raise TypeError(f"a sqlite task lease needs a SqliteWorkflowStore, not {type(self._store).__name__}")
        return self._store._get_connection()

    def _pool(self) -> EngineBorrower:
        from stabilize.persistence.postgres import PostgresWorkflowStore

        if not isinstance(self._store, PostgresWorkflowStore):
            raise TypeError(f"a postgres task lease needs a PostgresWorkflowStore, not {type(self._store).__name__}")
        engine: EngineBorrower = self._store._engine
        return engine

    def _ensure_table(self) -> None:
        if self._backend == "sqlite":
            conn = self._sqlite_connection()
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS task_leases (
                    task_id TEXT PRIMARY KEY,
                    owner TEXT NOT NULL,
                    acquired_at INTEGER NOT NULL,
                    expires_at INTEGER NOT NULL
                )
                """
            )
            conn.commit()
            from stabilize.persistence.sqlite.tenant_schema import ensure_tenant_schema

            ensure_tenant_schema(conn)
        else:
            pool = self._pool()
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT to_regclass('task_leases') IS NOT NULL AS present")
                    row = cur.fetchone()
                conn.commit()
            present = row["present"] if isinstance(row, dict) else (row[0] if row else False)
            if not present:
                raise TaskLeaseUnavailableError(
                    "the task_leases table does not exist on this connection's search_path; "
                    "run stabilize mg-up (0.33.2 or later) with the owner role to create it"
                )

    # -- lease operations ---------------------------------------------------

    def acquire(self, task_id: str) -> bool:
        """Atomically acquire the lease for a task.

        Returns True if this worker now holds the lease (either it was free, the
        previous lease had expired, or this worker already held it). Returns
        False if another worker holds a non-expired lease.
        """
        acquired = self._acquire_sqlite(task_id) if self._backend == "sqlite" else self._acquire_postgres(task_id)
        if acquired:
            self._renewer.hold(task_id)
        return acquired

    def renew(self, task_id: str) -> bool:
        """Extend a lease this worker holds to one TTL after its row is locked; False when it no longer holds it.

        PostgreSQL computes an UPDATE's SET values before it waits for the row lock, so the row is locked first.
        """
        if self._backend == "sqlite":
            conn = self._sqlite_connection()
            with conn:
                cursor = conn.execute(
                    f"UPDATE task_leases SET expires_at = {SQLITE_NOW_MS} + ? "
                    "WHERE task_id = ? AND owner = ? AND stabilize_tenant = ?",
                    (self.ttl_ms, task_id, self.owner, self._tenant),
                )
            return bool(cursor.rowcount == 1)
        pool = self._pool()
        held = "task_id = %(task_id)s AND owner = %(owner)s AND stabilize_tenant = %(tenant)s"
        row = {"ttl": self.ttl_ms, "task_id": task_id, "owner": self.owner, "tenant": pool.tenant}
        with pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT 1 FROM task_leases WHERE {held} FOR UPDATE", row)
                cur.execute(f"UPDATE task_leases SET expires_at = {POSTGRES_NOW_MS} + %(ttl)s WHERE {held}", row)
                renewed = cur.rowcount == 1
            conn.commit()
        return bool(renewed)

    def _acquire_sqlite(self, task_id: str) -> bool:
        conn = self._sqlite_connection()
        try:
            with conn:
                conn.execute(
                    "DELETE FROM task_leases "
                    f"WHERE task_id = ? AND (expires_at < {SQLITE_NOW_MS} OR owner = ?) AND stabilize_tenant = ?",
                    (task_id, self.owner, self._tenant),
                )
                conn.execute(
                    "INSERT INTO task_leases (task_id, owner, acquired_at, expires_at, stabilize_tenant) "
                    f"VALUES (?, ?, {SQLITE_NOW_MS}, {SQLITE_NOW_MS} + ?, ?)",
                    (task_id, self.owner, self.ttl_ms, self._tenant),
                )
        except sqlite3.IntegrityError:
            held = conn.execute("SELECT stabilize_tenant FROM task_leases WHERE task_id = ?", (task_id,)).fetchone()
            refuse_foreign_row("task_leases", task_id, held[0] if held else None, self._tenant)
            return False
        else:
            return True

    def _acquire_postgres(self, task_id: str) -> bool:
        pool = self._pool()
        with pool.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    INSERT INTO task_leases (task_id, owner, acquired_at, expires_at, stabilize_tenant)
                    VALUES (%(task_id)s, %(owner)s, {POSTGRES_NOW_MS}, {POSTGRES_NOW_MS} + %(ttl)s, %(tenant)s)
                    ON CONFLICT (task_id) DO UPDATE
                        SET owner = EXCLUDED.owner,
                            acquired_at = {POSTGRES_NOW_MS},
                            expires_at = {POSTGRES_NOW_MS} + %(ttl)s
                        WHERE (task_leases.expires_at < {POSTGRES_NOW_MS} OR task_leases.owner = %(owner)s)
                          AND task_leases.stabilize_tenant = EXCLUDED.stabilize_tenant
                    RETURNING owner
                    """,
                    {"task_id": task_id, "owner": self.owner, "ttl": self.ttl_ms, "tenant": pool.tenant},
                )
                row = cur.fetchone()
                if row is None:
                    cur.execute(
                        "SELECT stabilize_tenant AS owner FROM task_leases WHERE task_id = %(task_id)s",
                        {"task_id": task_id},
                    )
                    held = cur.fetchone()
                    refuse_foreign_row("task_leases", task_id, held["owner"] if held else None, pool.tenant)
            conn.commit()
        if row is None:
            return False
        # dict_row factory -> dict; be tolerant of tuple rows too.
        owner = row["owner"] if isinstance(row, dict) else row[0]
        return bool(owner == self.owner)

    def seconds_left(self, task_id: str) -> float:
        """Seconds until the lease on the task ends if nobody extends it; 0 when there is none."""
        if self._backend == "sqlite":
            row = (
                self._sqlite_connection()
                .execute(
                    f"SELECT expires_at - {SQLITE_NOW_MS} AS left_ms FROM task_leases "
                    "WHERE task_id = ? AND stabilize_tenant = ?",
                    (task_id, self._tenant),
                )
                .fetchone()
            )
        else:
            pool = self._pool()
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"SELECT expires_at - {POSTGRES_NOW_MS} AS left_ms FROM task_leases "
                        "WHERE task_id = %(task_id)s AND stabilize_tenant = %(tenant)s",
                        {"task_id": task_id, "tenant": pool.tenant},
                    )
                    row = cur.fetchone()
                conn.commit()
        if row is None:
            return 0.0
        left_ms = row["left_ms"] if isinstance(row, (dict, sqlite3.Row)) else row[0]
        return max(0.0, float(left_ms) / 1000.0)

    def release(self, task_id: str) -> None:
        """Release the lease for a task if this worker holds it."""
        self._renewer.drop(task_id)
        if self._backend == "sqlite":
            conn = self._sqlite_connection()
            with conn:
                conn.execute(
                    "DELETE FROM task_leases WHERE task_id = ? AND owner = ? AND stabilize_tenant = ?",
                    (task_id, self.owner, self._tenant),
                )
        else:
            pool = self._pool()
            with pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "DELETE FROM task_leases WHERE task_id = %(task_id)s AND owner = %(owner)s "
                        "AND stabilize_tenant = %(tenant)s",
                        {"task_id": task_id, "owner": self.owner, "tenant": pool.tenant},
                    )
                conn.commit()
