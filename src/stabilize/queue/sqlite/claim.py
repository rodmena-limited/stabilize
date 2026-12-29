"""Claiming, handing back and settling rows of the SQLite queue."""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from stabilize.queue.decode import MessageDecodeError, decode_message
from stabilize.queue.message_ids import delivery_key, row_id
from stabilize.queue.messages import get_message_type_name
from stabilize.queue.sqlite.serialization import serialize_message

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Collection, Hashable
    from datetime import timedelta

    from stabilize.queue.messages import Message

logger = logging.getLogger(__name__)

DELIVERABLE = (
    "(attempts < :max_attempts OR (store_retry_since IS NOT NULL "
    "AND julianday(store_retry_since) > julianday(:now) - :budget_days))"
)
LOCK_UNTIL = "strftime('%Y-%m-%dT%H:%M:%f', 'now', :lock_for) || '+00:00'"
UNLOCKED = "(locked_until IS NULL OR julianday(locked_until) < julianday('now'))"


def lock_for(duration: timedelta) -> str:
    """The strftime modifier that adds *duration* to the time the statement runs."""
    return f"{duration.total_seconds():+.3f} seconds"


def skip_clause(skip: Collection[str] | None, params: dict[str, Any]) -> str:
    """The predicate that leaves RunTasks of the task types in *skip* unclaimed; their names go into *params*."""
    if not skip:
        return ""
    names = []
    for index, task_type in enumerate(sorted(skip)):
        params[f"skip{index}"] = task_type
        names.append(f":skip{index}")
    listed = ", ".join(names)
    return f" AND NOT (message_type = 'RunTask' AND json_extract(payload, '$.task_type') IN ({listed}))"


def sqlite_wake_key(manager: Any, connection_string: str, table_name: str, tenant: str) -> Hashable:
    return ("sqlite", manager._parse_sqlite_path(connection_string), table_name, tenant)


class SqliteClaimMixin:
    counts_deliveries = True
    skips_task_types = True

    table_name: str
    tenant: str
    connection_string: str
    lock_duration: timedelta
    max_attempts: int
    _pending: dict[int, dict[str, Any]]

    if TYPE_CHECKING:

        def _get_connection(self) -> sqlite3.Connection: ...

        def _budget_days(self) -> float: ...

        def move_to_dlq(self, message_id: int | str, error: str | None = None) -> None: ...

        def announce_ready(self, due_in: float = 0.0) -> None: ...

    def wake_key(self) -> Hashable | None:
        manager = getattr(self, "_manager", None)
        return sqlite_wake_key(manager, self.connection_string, self.table_name, self.tenant)

    def poll_one(self) -> Message | None:
        """Poll for a single message, claimed by an optimistic update on the row's version."""
        polled = self.poll_many(1)
        return polled[0] if polled else None

    def poll_many(self, limit: int, skip: Collection[str] | None = None) -> list[Message]:
        """Claim up to *limit* deliverable messages in one commit, oldest first.

        A candidate another consumer claimed between the read and the update is left to it, and so is one
        whose lock was extended in between. A lock runs lock_duration from the time the update executes.
        No RunTask of a task type in *skip* is claimed.
        """
        if limit <= 0:
            return []
        conn = self._get_connection()
        now = datetime.now(UTC)
        params: dict[str, Any] = {
            "max_attempts": self.max_attempts,
            "now": now.isoformat(),
            "tenant": self.tenant,
            "budget_days": self._budget_days(),
            "limit": int(limit),
        }
        skipped = skip_clause(skip, params)
        candidates = conn.execute(
            f"""
            SELECT id, message_type, payload, attempts, version, store_retries
            FROM {self.table_name}
            WHERE julianday(deliver_at) <= julianday(:now)
            AND stabilize_tenant = :tenant
            AND (locked_until IS NULL OR julianday(locked_until) < julianday(:now))
            AND {DELIVERABLE}{skipped}
            ORDER BY deliver_at
            LIMIT :limit
            """,
            params,
        ).fetchall()
        if not candidates:
            return []
        held_for = lock_for(self.lock_duration)
        claimed: list[Any] = []
        for row in candidates:
            cursor = conn.execute(
                f"""
                UPDATE {self.table_name}
                SET locked_until = {LOCK_UNTIL},
                    attempts = attempts + 1,
                    version = version + 1
                WHERE id = :id AND version = :version AND stabilize_tenant = :tenant AND {UNLOCKED}
                """,
                {"id": row["id"], "lock_for": held_for, "version": row["version"], "tenant": self.tenant},
            )
            if cursor.rowcount == 1:
                claimed.append(row)
            else:
                logger.debug("Lost race for message %s, will retry", row["id"])
        conn.commit()
        messages: list[Message] = []
        for row in claimed:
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
        message.attempts = row["attempts"] + 1
        message.store_retries = int(row["store_retries"] or 0)
        self._pending[msg_id] = {"message": message, "type": msg_type}
        logger.debug("Polled %s (id=%s, attempts=%d)", msg_type, msg_id, message.attempts)
        return message

    def push_claimed(self, message: Message, connection: Any) -> Message | None:
        """Insert *message* on *connection* already leased to this consumer; None when its payload does not decode."""
        message_type = get_message_type_name(message)
        payload = serialize_message(message)
        try:
            delivered = decode_message(message_type, payload)
        except MessageDecodeError:
            return None
        now = datetime.now(UTC)
        cursor = connection.execute(
            f"""
            INSERT INTO {self.table_name} (
                message_id, message_type, payload, deliver_at, attempts, max_attempts, version,
                locked_until, stabilize_tenant
            ) VALUES (
                :message_id, :type, :payload, :deliver_at, 1, :max_attempts, 1, {LOCK_UNTIL}, :tenant
            )
            """,
            {
                "message_id": str(uuid.uuid4()),
                "type": message_type,
                "payload": payload,
                "deliver_at": now.isoformat(),
                "max_attempts": self.max_attempts,
                "lock_for": lock_for(self.lock_duration),
                "tenant": self.tenant,
            },
        )
        inserted = cursor.lastrowid
        if inserted is None:
            raise RuntimeError(f"SQLite reported no row id for a message inserted into {self.table_name}")
        msg_id = int(inserted)
        delivered.message_id = delivery_key(self.table_name, msg_id)
        delivered.attempts = 1
        delivered.store_retries = 0
        self._pending[msg_id] = {"message": delivered, "type": message_type}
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
        later = ""
        if delay is not None:
            later = "deliver_at = :deliver_at, "
            params["deliver_at"] = (datetime.now(UTC) + delay).isoformat()
        conn = self._get_connection()
        cursor = conn.execute(
            f"UPDATE {self.table_name} SET locked_until = NULL, attempts = MAX(attempts - 1, 0), {later}"
            "version = version + 1 WHERE id = :id AND (:attempts IS NULL OR attempts = :attempts) "
            "AND stabilize_tenant = :tenant",
            params,
        )
        conn.commit()
        self._pending.pop(msg_id, None)
        released = bool(cursor.rowcount == 1)
        if released:
            self.announce_ready(0.0 if delay is None else max(0.0, delay.total_seconds()))
        return released

    def settle(self, message: Message) -> None:
        """Forget a claimed message whose row a committed transaction already removed."""
        if not message.message_id:
            return
        try:
            self._pending.pop(row_id(message.message_id), None)
        except ValueError:
            return
