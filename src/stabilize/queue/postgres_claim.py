"""Claiming, handing back and settling rows of the PostgreSQL queue."""

from __future__ import annotations

import logging
import uuid
from typing import TYPE_CHECKING, Any

from stabilize.persistence.worker_tag import lease_holder
from stabilize.queue.decode import MessageDecodeError, decode_message
from stabilize.queue.message_ids import delivery_key, row_id
from stabilize.queue.messages import get_message_type_name
from stabilize.queue.postgres_lookups import DELIVERABLE

if TYPE_CHECKING:
    from collections.abc import Collection, Hashable
    from contextlib import AbstractContextManager
    from datetime import timedelta

    from stabilize.queue.messages import Message

logger = logging.getLogger(__name__)

CLAIM_SQL = (
    "UPDATE {table} "
    "SET locked_until = NOW() + %(lock_seconds)s * INTERVAL '1 second', attempts = attempts + 1{held_by} "
    "WHERE id = ANY(ARRAY("
    "SELECT id FROM {table} "
    "WHERE deliver_at <= NOW() AND stabilize_tenant = %(tenant)s "
    "AND (locked_until IS NULL OR locked_until < NOW()) "
    f"AND {DELIVERABLE} "
    "{skip}ORDER BY deliver_at LIMIT %(limit)s FOR UPDATE SKIP LOCKED)) "
    "RETURNING id, message_type, payload::text AS payload, attempts, store_retries, deliver_at, "
    "EXTRACT(EPOCH FROM (NOW() - deliver_at)) AS ready_for"
)

SKIP_SQL = "AND NOT (message_type = 'RunTask' AND payload ->> 'task_type' = ANY(%(skip)s)) "

CLAIMED_PUSH_SQL = (
    "INSERT INTO {table} "
    "(message_id, message_type, payload, deliver_at, attempts, locked_until, stabilize_tenant{holder_column}) "
    "VALUES (%(message_id)s, %(type)s, %(payload)s::jsonb, NOW(), 1, "
    "NOW() + %(lock_seconds)s * INTERVAL '1 second', %(tenant)s{holder_value}) RETURNING id"
)

RELEASE_SQL = (
    "UPDATE {table} SET locked_until = NULL, attempts = GREATEST(attempts - 1, 0){unheld}{later} "
    "WHERE id = %(id)s AND (%(attempts)s::int IS NULL OR attempts = %(attempts)s::int) "
    "AND stabilize_tenant = %(tenant)s"
)

LATER_SQL = ", deliver_at = NOW() + %(delay)s * INTERVAL '1 second'"

HOLDERS_SQL = (
    "SELECT locked_by AS holder, count(*) AS leases FROM {table} "
    "WHERE split_part(locked_by, '/', 1) = %(worker)s AND stabilize_tenant = %(tenant)s AND locked_until > NOW() "
    "GROUP BY locked_by"
)

RECLAIM_SQL = (
    "UPDATE {table} SET locked_until = NULL, locked_by = NULL "
    "WHERE locked_by = ANY(%(holders)s) AND stabilize_tenant = %(tenant)s AND locked_until > NOW()"
)

HAS_LOCKED_BY_SQL = (
    "SELECT 1 FROM information_schema.columns WHERE table_schema = COALESCE(%(schema)s, current_schema()) "
    "AND table_name = %(table)s AND column_name = 'locked_by'"
)


class PostgresClaimMixin:
    counts_deliveries = True
    skips_task_types = True
    worker_id: str | None = None

    table_name: str
    tenant: str
    connection_string: str
    schema: str | None
    lock_duration: timedelta
    max_attempts: int
    store_retry_budget: timedelta
    _pending: dict[int, dict[str, Any]]
    _size_cache: int | None

    if TYPE_CHECKING:

        def _borrow(self) -> AbstractContextManager[Any]: ...

        def move_to_dlq(self, message_id: int | str, error: str | None = None) -> None: ...

        def announce_ready(self, due_in: float = 0.0) -> None: ...

        def _serialize_message(self, message: Message) -> str: ...

        def notify_in(self, conn: Any, payload: str = "") -> None: ...

    def wake_key(self) -> Hashable | None:
        return ("postgres", self.connection_string, self.schema or "", self.table_name, self.tenant)

    def poll_one(self) -> Message | None:
        """Poll for a single message without callback."""
        polled = self.poll_many(1)
        return polled[0] if polled else None

    def poll_many(self, limit: int, skip: Collection[str] | None = None) -> list[Message]:
        """Claim up to *limit* deliverable messages in one statement, oldest first.

        No RunTask of a task type in *skip* is claimed.
        """
        if limit <= 0:
            return []
        params: dict[str, Any] = {
            "lock_seconds": self.lock_duration.total_seconds(),
            "max_attempts": self.max_attempts,
            "budget": self.store_retry_budget.total_seconds(),
            "tenant": self.tenant,
            "limit": int(limit),
            "worker": self.worker_id and lease_holder(self.worker_id),
        }
        if skip:
            params["skip"] = sorted(skip)
        with self._borrow() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    CLAIM_SQL.format(
                        table=self.table_name,
                        held_by=", locked_by = %(worker)s" if self.worker_id else "",
                        skip=SKIP_SQL if skip else "",
                    ),
                    params,
                )
                rows = cur.fetchall()
            conn.commit()
        messages: list[Message] = []
        for row in sorted(rows, key=lambda found: (found["deliver_at"], found["id"])):
            message = self._delivered(row)
            if message is not None:
                messages.append(message)
        return messages

    def _delivered(self, row: Any) -> Message | None:
        msg_id = row["id"]
        msg_type = row["message_type"]
        try:
            message = decode_message(msg_type, row["payload"])
        except MessageDecodeError as exc:
            logger.error("Moving undecodable message %s to the DLQ: %s", msg_id, exc)
            self.move_to_dlq(msg_id, error=f"Deserialization failed: {exc}")
            return None
        message.message_id = delivery_key(self.table_name, msg_id)
        message.attempts = row["attempts"]
        message.store_retries = int(row["store_retries"] or 0)
        ready_for = row.get("ready_for") if isinstance(row, dict) else None
        message.__dict__["_ready_for"] = float(ready_for) if ready_for is not None else None
        self._pending[msg_id] = {"message": message, "type": msg_type}
        return message

    def push_claimed(self, message: Message, connection: Any) -> Message | None:
        """Insert *message* on *connection* already leased to this consumer; None when its payload does not decode."""
        message_type = get_message_type_name(message)
        payload = self._serialize_message(message)
        try:
            delivered = decode_message(message_type, payload)
        except MessageDecodeError:
            return None
        with connection.cursor() as cur:
            cur.execute(
                CLAIMED_PUSH_SQL.format(
                    table=self.table_name,
                    holder_column=", locked_by" if self.worker_id else "",
                    holder_value=", %(worker)s" if self.worker_id else "",
                ),
                {
                    "message_id": str(uuid.uuid4()),
                    "type": message_type,
                    "payload": payload,
                    "lock_seconds": self.lock_duration.total_seconds(),
                    "tenant": self.tenant,
                    "worker": self.worker_id and lease_holder(self.worker_id),
                },
            )
            row = cur.fetchone()
        msg_id = row["id"]
        delivered.message_id = delivery_key(self.table_name, msg_id)
        delivered.attempts = 1
        delivered.store_retries = 0
        self._pending[msg_id] = {"message": delivered, "type": message_type}
        self._size_cache = None
        return delivered

    def release(self, message: Message) -> bool:
        """Hand back a claimed message that no handler received: visible at once, its attempt not spent."""
        return self._hand_back(message, None)

    def postpone(self, message: Message, delay: timedelta) -> bool:
        """Hand back a claimed message whose task is busy: visible after *delay*, its attempt not spent."""
        return self._hand_back(message, delay)

    def _hand_back(self, message: Message, delay: timedelta | None) -> bool:
        if not message.message_id:
            return False
        msg_id = row_id(message.message_id)
        params: dict[str, Any] = {
            "id": msg_id,
            "attempts": getattr(message, "attempts", None),
            "tenant": self.tenant,
        }
        if delay is not None:
            params["delay"] = delay.total_seconds()
        with self._borrow() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    RELEASE_SQL.format(
                        table=self.table_name,
                        unheld=", locked_by = NULL" if self.worker_id else "",
                        later="" if delay is None else LATER_SQL,
                    ),
                    params,
                )
                released = bool(cur.rowcount == 1)
            if released and delay is None:
                self.notify_in(conn)
            conn.commit()
        self._pending.pop(msg_id, None)
        if released:
            self.announce_ready(0.0 if delay is None else max(0.0, delay.total_seconds()))
        return released

    def require_locked_by(self, conn: Any) -> None:
        """Raise EngineSchemaError unless the queue table has the column a worker id is recorded in."""
        from stabilize.persistence.tenancy import EngineSchemaError

        with conn.cursor() as cur:
            cur.execute(HAS_LOCKED_BY_SQL, {"schema": self.schema, "table": self.table_name})
            found = cur.fetchone() is not None
        if not found:
            raise EngineSchemaError(
                f"{self.table_name} lacks column locked_by, which a worker_id needs; run stabilize mg-up, or for a "
                f"queue table of your own: ALTER TABLE {self.table_name} ADD COLUMN locked_by TEXT"
            )

    def leases_of_worker(self, conn: Any) -> dict[str, int]:
        """The live leases on this tenant's messages under this queue's worker id, by the holder they name."""
        with conn.cursor() as cur:
            cur.execute(HOLDERS_SQL.format(table=self.table_name), {"worker": self.worker_id, "tenant": self.tenant})
            return {row["holder"]: int(row["leases"]) for row in cur.fetchall()}

    def release_held_by(self, conn: Any, holders: list[str]) -> int:
        """Clear, on *conn*, every live lease on this tenant's messages that one of *holders* has."""
        with conn.cursor() as cur:
            cur.execute(RECLAIM_SQL.format(table=self.table_name), {"holders": holders, "tenant": self.tenant})
            return int(cur.rowcount or 0)

    def settle(self, message: Message) -> None:
        """Forget a claimed message whose row a committed transaction already removed."""
        if not message.message_id:
            return
        try:
            self._pending.pop(row_id(message.message_id), None)
        except ValueError:
            return
        self._size_cache = None
