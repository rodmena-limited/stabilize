"""The PostgreSQL transaction's admission lock and the line of workflows waiting for a slot."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.persistence.pool_timeouts import ADMISSION_LOCK_TIMEOUT
from stabilize.persistence.store.waiting import Waiting, beside
from stabilize.queue.messages import StartWaitingWorkflows
from stabilize.queue.ownership import DEFAULT_TABLE

if TYPE_CHECKING:
    from stabilize.queue import Queue

ADMISSION_LOCK_CLASS = 0x5354424C

_MOVES = (
    "(is_canceled OR start_time_expiry < %(now)s OR COALESCE(max_concurrent_executions, 0) <= 0 "
    "OR max_concurrent_executions > %(running)s)"
)

_WAKE_SQL = """
    INSERT INTO {table} (message_id, message_type, payload, deliver_at, attempts, stabilize_tenant)
    SELECT gen_random_uuid()::text, 'StartWaitingWorkflows', %(payload)s::jsonb, NOW(), 0, %(tenant)s
    WHERE NOT EXISTS (
        SELECT 1 FROM {table}
        WHERE message_type = 'StartWaitingWorkflows' AND payload ->> 'pipeline_config_id' = %(c)s
          AND stabilize_tenant = %(tenant)s AND (locked_until IS NULL OR locked_until < NOW())
    )
"""


class PostgresAdmissionTransactionMixin:
    _conn: Any
    _tenant: str
    _queue: Queue | None

    def lock_admission(self, key: str) -> None:
        with self._conn.cursor() as cur:
            cur.execute(ADMISSION_LOCK_TIMEOUT)
            if self._tenant:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%(key)s, 0))",
                    {"key": f"admission\x1f{self._tenant}\x1f{key}"},
                )
            else:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(%(class_id)s, hashtext(%(key)s))",
                    {"class_id": ADMISSION_LOCK_CLASS, "key": key},
                )

    def count_running(self, pipeline_config_id: str) -> int:
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) AS n FROM pipeline_executions "
                "WHERE pipeline_config_id = %(c)s AND stabilize_tenant = %(tenant)s "
                "AND (status = 'RUNNING' OR (status = 'PAUSED' AND start_time IS NOT NULL))",
                {"c": pipeline_config_id, "tenant": self._tenant},
            )
            row = cur.fetchone()
        return int(row["n"] if isinstance(row, dict) else row[0])

    def buffered_ids(self, pipeline_config_id: str, queue_table: str | None = None) -> list[str]:
        scope = ""
        params: dict[str, Any] = {"c": pipeline_config_id, "tenant": self._tenant}
        if queue_table is not None:
            scope = " AND (queue_table = %(queue_table)s OR (%(own_default)s AND queue_table IS NULL))"
            params["queue_table"] = queue_table
            params["own_default"] = queue_table == "queue_messages"
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM pipeline_executions "
                "WHERE pipeline_config_id = %(c)s AND status = 'BUFFERED' "
                f"AND stabilize_tenant = %(tenant)s{scope} ORDER BY id",
                params,
            )
            rows = cur.fetchall()
        return [r["id"] if isinstance(r, dict) else r[0] for r in rows]

    def workflow_status(self, workflow_id: str) -> tuple[str | None, bool]:
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT status, is_canceled FROM pipeline_executions "
                "WHERE id = %(id)s AND stabilize_tenant = %(tenant)s",
                {"id": workflow_id, "tenant": self._tenant},
            )
            row = cur.fetchone()
        if row is None:
            return None, False
        if isinstance(row, dict):
            return str(row["status"]), bool(row["is_canceled"])
        return str(row[0]), bool(row[1])

    def oldest_waiting(self, pipeline_config_id: str) -> str | None:
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM pipeline_executions WHERE pipeline_config_id = %(c)s AND status = 'BUFFERED' "
                "AND stabilize_tenant = %(tenant)s ORDER BY id LIMIT 1",
                {"c": pipeline_config_id, "tenant": self._tenant},
            )
            row = cur.fetchone()
        return str(row["id"]) if row else None

    def waiting_line(
        self,
        pipeline_config_id: str,
        queue_table: str,
        *,
        now: int,
        running: int | None = None,
        most: int | None = None,
    ) -> list[Waiting]:
        moves = "" if running is None else f" AND {_MOVES}"
        with self._conn.cursor() as cur:
            cur.execute(
                "SELECT id, COALESCE(max_concurrent_executions, 0) AS cap, COALESCE(is_canceled, FALSE) AS canceled, "
                "COALESCE(start_time_expiry < %(now)s, FALSE) AS expired FROM pipeline_executions "
                "WHERE pipeline_config_id = %(c)s AND status = 'BUFFERED' AND stabilize_tenant = %(tenant)s "
                f"AND COALESCE(queue_table, '{DEFAULT_TABLE}') = %(table)s{moves} ORDER BY id LIMIT %(most)s",
                {
                    "c": pipeline_config_id,
                    "tenant": self._tenant,
                    "table": queue_table,
                    "now": now,
                    "running": running,
                    "most": most,
                },
            )
            rows = cur.fetchall()
        return [Waiting(str(row["id"]), int(row["cap"]), bool(row["canceled"]), bool(row["expired"])) for row in rows]

    def wake_other_tables(self, pipeline_config_id: str, queue_table: str, *, now: int, running: int) -> int:
        queue: Any = self._queue
        with self._conn.cursor() as cur:
            cur.execute(
                f"SELECT DISTINCT COALESCE(queue_table, '{DEFAULT_TABLE}') AS name FROM pipeline_executions "
                "WHERE pipeline_config_id = %(c)s AND status = 'BUFFERED' AND stabilize_tenant = %(tenant)s "
                f"AND COALESCE(queue_table, '{DEFAULT_TABLE}') <> %(table)s AND {_MOVES} ORDER BY 1",
                {"c": pipeline_config_id, "tenant": self._tenant, "table": queue_table, "now": now, "running": running},
            )
            tables = [beside(queue.table_name, str(row["name"])) for row in cur.fetchall()]
            payload = queue._serialize_message(StartWaitingWorkflows(pipeline_config_id=pipeline_config_id))
            woken = 0
            for table in tables:
                if table is None:
                    continue
                cur.execute("SELECT has_table_privilege(to_regclass(%(t)s), 'SELECT, INSERT') AS may", {"t": table})
                if not cur.fetchone()["may"]:
                    continue
                cur.execute(
                    _WAKE_SQL.format(table=table), {"payload": payload, "tenant": self._tenant, "c": pipeline_config_id}
                )
                woken += int(cur.rowcount)
        return woken
