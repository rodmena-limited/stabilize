"""The SQLite transaction's admission lock and the line of workflows waiting for a slot."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from enum import Enum
from typing import TYPE_CHECKING, Any

from stabilize.persistence.store.waiting import Waiting, beside
from stabilize.queue.messages import StartWaitingWorkflows
from stabilize.queue.ownership import DEFAULT_TABLE

if TYPE_CHECKING:
    import sqlite3

    from stabilize.queue.messages import Message

_MOVES = (
    "(is_canceled OR start_time_expiry < :now OR COALESCE(max_concurrent_executions, 0) <= 0 "
    "OR max_concurrent_executions > :running)"
)


def message_payload(message: Message) -> str:
    """The JSON a queue row holds for *message*."""
    data = {}
    for key, value in message.__dict__.items():
        if key.startswith("_"):
            continue
        if isinstance(value, datetime):
            data[key] = value.isoformat()
        elif isinstance(value, Enum):
            data[key] = value.name
        else:
            data[key] = value
    return json.dumps(data)


class SqliteAdmissionTransactionMixin:
    _conn: sqlite3.Connection
    _tenant: str
    _queue_table: str

    def lock_admission(self, key: str) -> None:
        if self._conn.in_transaction:
            raise RuntimeError("lock_admission must be the first statement of its transaction")
        self._conn.execute("BEGIN IMMEDIATE")

    def count_running(self, pipeline_config_id: str) -> int:
        row = self._conn.execute(
            "SELECT COUNT(*) FROM pipeline_executions "
            "WHERE pipeline_config_id = ? AND stabilize_tenant = ? "
            "AND (status = 'RUNNING' OR (status = 'PAUSED' AND start_time IS NOT NULL))",
            (pipeline_config_id, self._tenant),
        ).fetchone()
        return int(row[0])

    def buffered_ids(self, pipeline_config_id: str, queue_table: str | None = None) -> list[str]:
        scope = ""
        params: list[Any] = [pipeline_config_id, self._tenant]
        if queue_table is not None:
            scope = " AND (queue_table = ? OR (? = 1 AND queue_table IS NULL))"
            params.extend([queue_table, 1 if queue_table == "queue_messages" else 0])
        rows = self._conn.execute(
            "SELECT id FROM pipeline_executions "
            f"WHERE pipeline_config_id = ? AND status = 'BUFFERED' AND stabilize_tenant = ?{scope} ORDER BY id",
            params,
        ).fetchall()
        return [r[0] for r in rows]

    def workflow_status(self, workflow_id: str) -> tuple[str | None, bool]:
        row = self._conn.execute(
            "SELECT status, is_canceled FROM pipeline_executions WHERE id = ? AND stabilize_tenant = ?",
            (workflow_id, self._tenant),
        ).fetchone()
        return (None, False) if row is None else (str(row[0]), bool(row[1]))

    def oldest_waiting(self, pipeline_config_id: str) -> str | None:
        row = self._conn.execute(
            "SELECT id FROM pipeline_executions WHERE pipeline_config_id = ? AND status = 'BUFFERED' "
            "AND stabilize_tenant = ? ORDER BY id LIMIT 1",
            (pipeline_config_id, self._tenant),
        ).fetchone()
        return str(row[0]) if row else None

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
        rows = self._conn.execute(
            "SELECT id, COALESCE(max_concurrent_executions, 0), COALESCE(is_canceled, 0), "
            "COALESCE(start_time_expiry < :now, 0) FROM pipeline_executions "
            "WHERE pipeline_config_id = :config AND status = 'BUFFERED' AND stabilize_tenant = :tenant "
            f"AND COALESCE(queue_table, '{DEFAULT_TABLE}') = :table{moves} ORDER BY id LIMIT :most",
            {
                "config": pipeline_config_id,
                "tenant": self._tenant,
                "table": queue_table,
                "now": now,
                "running": running,
                "most": -1 if most is None else most,
            },
        ).fetchall()
        return [Waiting(str(row[0]), int(row[1]), bool(row[2]), bool(row[3])) for row in rows]

    def wake_other_tables(self, pipeline_config_id: str, queue_table: str, *, now: int, running: int) -> int:
        params: dict[str, Any] = {
            "config": pipeline_config_id,
            "tenant": self._tenant,
            "table": queue_table,
            "now": now,
            "running": running,
        }
        names = self._conn.execute(
            f"SELECT DISTINCT COALESCE(queue_table, '{DEFAULT_TABLE}') FROM pipeline_executions "
            "WHERE pipeline_config_id = :config AND status = 'BUFFERED' AND stabilize_tenant = :tenant "
            f"AND COALESCE(queue_table, '{DEFAULT_TABLE}') <> :table AND {_MOVES} ORDER BY 1",
            params,
        ).fetchall()
        from stabilize.queue.sqlite.claim import UNLOCKED

        moment = datetime.now(UTC).isoformat()
        payload = message_payload(StartWaitingWorkflows(pipeline_config_id=pipeline_config_id))
        woken = 0
        for (name,) in names:
            table = beside(self._queue_table, str(name))
            if table is None or not self._has_table(table):
                continue
            woken += self._conn.execute(
                f"INSERT INTO {table} (message_id, message_type, payload, deliver_at, attempts, max_attempts, "
                "version, stabilize_tenant) SELECT :id, 'StartWaitingWorkflows', :payload, :moment, 0, 10, 0, :tenant "
                f"WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE message_type = 'StartWaitingWorkflows' "
                "AND json_extract(payload, '$.pipeline_config_id') = :config AND stabilize_tenant = :tenant "
                f"AND {UNLOCKED})",
                {**params, "id": str(uuid.uuid4()), "payload": payload, "moment": moment},
            ).rowcount
        return woken

    def _has_table(self, table: str) -> bool:
        return bool(
            self._conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)).fetchone()
        )
