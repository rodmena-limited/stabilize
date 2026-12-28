"""Atomic transaction support for SQLite persistence."""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from stabilize.errors import ConcurrencyError
from stabilize.errors.delivery import DuplicateDeliveryError
from stabilize.persistence.sqlite.helpers import (
    has_execution_column,
    has_queue_table_column,
    insert_stage,
    update_stage,
    upsert_task,
)
from stabilize.persistence.sqlite.transaction_admission import SqliteAdmissionTransactionMixin, message_payload
from stabilize.persistence.sqlite.transaction_ops import SqliteTransactionOps
from stabilize.persistence.sqlite.transaction_slots import SqliteSlotTransactionMixin
from stabilize.persistence.store import StoreTransaction
from stabilize.persistence.store.slot_wake import note_milestone, note_stored
from stabilize.persistence.task_state import Captured, capture, commit_captured
from stabilize.persistence.tenancy import refuse_foreign_row

if TYPE_CHECKING:
    import sqlite3

    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.sqlite.store import SqliteWorkflowStore
    from stabilize.persistence.store.slot_wake import Freed
    from stabilize.queue.messages import Message


logger = logging.getLogger(__name__)

_QUEUE_TABLE_SET = ",\n                queue_table = COALESCE(:queue_table, queue_table)"


class AtomicTransaction(
    SqliteTransactionOps, SqliteAdmissionTransactionMixin, SqliteSlotTransactionMixin, StoreTransaction
):
    """Atomic transaction spanning store and queue operations.

    This class ensures that stage updates and message pushes happen
    atomically. If either operation fails, both are rolled back.

    This solves the critical issue where:
    1. store_stage() succeeds
    2. push_message() fails (or crash)
    3. Workflow is stuck forever (stage saved but no message to continue)

    With AtomicTransaction, both operations use the same SQLite connection
    and commit only when both succeed.
    """

    @property
    def is_atomic(self) -> bool:
        """SQLite transactions provide true database-level atomicity."""
        return True

    def __init__(self, conn: sqlite3.Connection, store: SqliteWorkflowStore, queue: Any = None) -> None:
        """Initialize atomic transaction.

        Args:
            conn: SQLite connection (will not auto-commit)
            store: Parent store for helper methods
            queue: The queue whose table push_message writes to (queue_messages when None)
        """
        self._conn = conn
        self._store = store
        self._tenant = store.tenant
        self._queue = queue
        self._queue_table = _queue_table_for(store, queue)
        self._due_in: float | None = None
        self._acked: tuple[str, bool] | None = None
        self._claimed: Any = None
        # Track stage objects and their original versions for rollback
        self._staged_objects: list[tuple[StageExecution | TaskExecution, int]] = []
        self._marked_ids: list[str] = []
        self._pushed = False
        self._written_tasks: Captured = []
        self.freed: set[Freed] = set()

    def on_commit(self) -> None:
        """Record the marks and pushes this transaction committed, and the task rows it wrote."""
        from stabilize.persistence.committed_marks import publish_claim, record_acked, record_committed

        record_committed(self._marked_ids, pushed=self._pushed)
        if self._claimed is not None:
            publish_claim(self._claimed)
        if self._acked is not None:
            record_acked(self._acked[0])
            if not self._acked[1]:
                logger.warning(
                    "ack(%s): a jump or restart removed the message, or another delivery took it", self._acked[0]
                )
        commit_captured(self._written_tasks)
        self._written_tasks = []
        if self._due_in is not None:
            self._announce(self._due_in)

    def _claim(self, message: Message) -> bool:
        from stabilize.persistence.committed_marks import hold_claim, may_claim

        push_claimed = getattr(self._queue, "push_claimed", None)
        if not callable(push_claimed) or not may_claim(self._queue):
            return False
        claimed = push_claimed(message, self._conn)
        if claimed is None:
            return False
        self._claimed = claimed
        hold_claim()
        return True

    def _announce(self, due_in: float) -> None:
        announce = getattr(self._queue, "announce_ready", None)
        if callable(announce):
            announce(due_in)
            return
        from stabilize.persistence.connection import get_connection_manager
        from stabilize.queue import wake
        from stabilize.queue.sqlite.claim import sqlite_wake_key

        key = sqlite_wake_key(get_connection_manager(), self._store.connection_string, self._queue_table, self._tenant)
        wake.announce(key, due_in)

    def rollback_versions(self) -> None:
        """Restore original versions on rollback.

        Called by the transaction context manager when rolling back to ensure
        in-memory stage versions match the database state.
        """
        for stage, original_version in self._staged_objects:
            stage.version = original_version
        self._staged_objects.clear()
        self._written_tasks = []
        if self._claimed is not None:
            from stabilize.persistence.committed_marks import drop_claim

            self._claimed = None
            drop_claim()

    def store_stage(self, stage: StageExecution, expected_phase: str | None = None) -> None:
        """Store or update a stage within the transaction.

        This performs the same operations as SqliteWorkflowStore.store_stage()
        but does NOT commit - the commit happens when the transaction
        context manager exits successfully.

        Args:
            stage: Stage to store/update
            expected_phase: If provided, adds status check to WHERE clause for
                           phase-aware optimistic locking (CAS pattern).
        """
        note_milestone(self.freed, stage)
        # Check if stage exists
        result = self._conn.execute(
            "SELECT stabilize_tenant FROM stage_executions WHERE id = :id",
            {"id": stage.id},
        )
        held = result.fetchone()
        if held is not None:
            refuse_foreign_row("stage_executions", stage.id, held[0], self._tenant)
        exists = held is not None

        if exists:
            written_rows = update_stage(self._conn, stage, self._tenant, expected_phase)

            if written_rows == 0:
                if expected_phase is not None:
                    raise ConcurrencyError(
                        f"Optimistic lock failed for stage {stage.id} "
                        f"(version {stage.version}, expected_phase {expected_phase})"
                    )
                raise ConcurrencyError(f"Optimistic lock failed for stage {stage.id} (version {stage.version})")

            # Track original version for rollback before incrementing
            self._staged_objects.append((stage, stage.version))

            # Update local version to reflect change
            stage.version += 1

            # Update tasks
            for task in stage.tasks:
                # Track original version for rollback
                self._staged_objects.append((task, task.version))
                upsert_task(self._conn, task, stage.id, self._tenant, only_changed=True)
        else:
            insert_stage(self._conn, stage, stage.execution.id, self._tenant)
        self._written_tasks.extend(capture(stage.tasks))
        self._discard_if_complete(stage)
        note_stored(self.freed, stage)

    def store_workflow(self, workflow: Workflow) -> None:
        from stabilize.persistence.store.ids import check_ids

        check_ids(workflow, self._tenant)
        self._store._insert_execution(self._conn, workflow)

    def set_config_version(self, workflow_id: str, config_version: str) -> None:
        if not has_execution_column(self._conn, "config_version"):
            return
        self._conn.execute(
            "UPDATE pipeline_executions SET config_version = :v WHERE id = :id AND stabilize_tenant = :tenant",
            {"v": config_version, "id": workflow_id, "tenant": self._tenant},
        )

    def update_workflow_status(self, workflow: Workflow, *, expected_status: str) -> None:
        cursor = self._conn.execute(
            f"""
            UPDATE pipeline_executions SET
                status = :status,
                start_time = :start_time,
                end_time = :end_time{_QUEUE_TABLE_SET if has_queue_table_column(self._conn) else ""}
            WHERE id = :id AND stabilize_tenant = :tenant AND status = :expected
            """,
            {
                "id": workflow.id,
                "tenant": self._tenant,
                "status": workflow.status.name,
                "start_time": workflow.start_time,
                "end_time": workflow.end_time,
                "queue_table": workflow.queue_table,
                "expected": expected_status,
            },
        )
        if cursor.rowcount != 1:
            raise ConcurrencyError(f"Workflow {workflow.id} is no longer {expected_status}")

    def push_message(
        self,
        message: Message,
        delay: float = 0,
    ) -> None:
        """Push a message to the queue within the transaction.

        This inserts directly into queue_messages table using the same
        connection as store_stage(), ensuring atomicity.

        Args:
            message: Message to push
            delay: Delay in seconds before message is deliverable
        """
        from stabilize.queue.messages import get_message_type_name

        if delay <= 0 and self._claim(message):
            self._pushed = True
            return
        deliver_at = datetime.now(UTC)
        if delay > 0:
            deliver_at = deliver_at + timedelta(seconds=delay)

        # Generate message_id if not present
        message_id = getattr(message, "id", None) or str(uuid.uuid4())

        # Get message type name using the helper function
        message_type = get_message_type_name(message)

        payload = message_payload(message)

        self._pushed = True
        due_in = max(0.0, float(delay or 0))
        self._due_in = due_in if self._due_in is None else min(self._due_in, due_in)
        self._conn.execute(
            f"""
            INSERT INTO {self._queue_table} (
                message_id, message_type, payload, deliver_at,
                attempts, max_attempts, version, stabilize_tenant
            ) VALUES (
                :message_id, :message_type, :payload, :deliver_at,
                0, :max_attempts, 0, :tenant
            )
            """,
            {
                "message_id": message_id,
                "message_type": message_type,
                "payload": payload,
                "deliver_at": deliver_at.isoformat(),
                "max_attempts": getattr(message, "max_attempts", 10),
                "tenant": self._tenant,
            },
        )

    def mark_message_processed(
        self,
        message_id: str,
        handler_type: str | None = None,
        execution_id: str | None = None,
    ) -> bool:
        """Mark a message processed; the delivery being handled also loses its queue row, fenced on its attempt."""
        from stabilize.persistence.committed_marks import delivery_fence

        cursor = self._conn.execute(
            """
            INSERT OR IGNORE INTO processed_messages (
                message_id, processed_at, handler_type, execution_id, stabilize_tenant
            ) VALUES (
                :message_id, :processed_at, :handler_type, :execution_id, :tenant
            )
            """,
            {
                "message_id": message_id,
                "processed_at": datetime.now(UTC).isoformat(),
                "handler_type": handler_type,
                "execution_id": execution_id,
                "tenant": self._tenant,
            },
        )
        if cursor.rowcount == 0:
            held = self._conn.execute(
                "SELECT stabilize_tenant FROM processed_messages WHERE message_id = :message_id",
                {"message_id": message_id},
            ).fetchone()
            refuse_foreign_row("processed_messages", message_id, held[0] if held else None, self._tenant)
            raise DuplicateDeliveryError(message_id)
        fence = None
        if getattr(type(self._queue), "counts_deliveries", False) is True:
            fence = delivery_fence(message_id, self._queue_table)
        if fence is not None:
            gone = self._conn.execute(
                f"DELETE FROM {self._queue_table} "
                "WHERE id = :id AND attempts = :attempts AND stabilize_tenant = :tenant",
                {"id": fence[0], "attempts": fence[1], "tenant": self._tenant},
            )
            self._acked = (message_id, gone.rowcount == 1)
        self._marked_ids.append(message_id)
        return True

    def acquire_claim(
        self,
        execution_id: str,
        claim_key: str,
        stage_id: str,
        steal_if_owner_terminal: bool = False,
    ) -> bool:
        """Atomically acquire a named claim within the transaction.

        See StoreTransaction.acquire_claim for semantics.
        """
        params = {
            "execution_id": execution_id,
            "claim_key": claim_key,
            "stage_id": stage_id,
            "tenant": self._tenant,
        }
        cursor = self._conn.execute(
            """
            INSERT OR IGNORE INTO stage_claims (execution_id, claim_key, stage_id, stabilize_tenant)
            VALUES (:execution_id, :claim_key, :stage_id, :tenant)
            """,
            params,
        )
        if cursor.rowcount == 1:
            return True

        row = self._conn.execute(
            "SELECT stage_id, stabilize_tenant FROM stage_claims "
            "WHERE execution_id = :execution_id AND claim_key = :claim_key",
            params,
        ).fetchone()
        if row is not None:
            refuse_foreign_row("stage_claims", f"{execution_id}/{claim_key}", row[1], self._tenant)
        if row is None:
            # Claim row vanished between insert and select; retry the insert.
            cursor = self._conn.execute(
                """
                INSERT OR IGNORE INTO stage_claims (execution_id, claim_key, stage_id, stabilize_tenant)
                VALUES (:execution_id, :claim_key, :stage_id, :tenant)
                """,
                params,
            )
            return cursor.rowcount == 1

        owner_id = row[0]
        if owner_id == stage_id:
            return True

        if steal_if_owner_terminal:
            from stabilize.models.status import WorkflowStatus

            owner_row = self._conn.execute(
                "SELECT status FROM stage_executions WHERE id = :id AND stabilize_tenant = :tenant",
                {"id": owner_id, "tenant": self._tenant},
            ).fetchone()
            owner_gone = owner_row is None
            owner_terminal = owner_row is not None and WorkflowStatus[owner_row[0]].is_complete
            if owner_gone or owner_terminal:
                cursor = self._conn.execute(
                    """
                    UPDATE stage_claims
                    SET stage_id = :stage_id, claimed_at = datetime('now')
                    WHERE execution_id = :execution_id
                      AND claim_key = :claim_key
                      AND stage_id = :owner_id AND stabilize_tenant = :tenant
                    """,
                    {**params, "owner_id": owner_id},
                )
                return cursor.rowcount == 1

        return False


def _queue_table_for(store: Any, queue: Any) -> str:
    if queue is None:
        return "queue_messages"
    from stabilize.persistence.connection import get_connection_manager

    queue_cs = getattr(queue, "connection_string", None)
    if queue_cs is not None:
        parse = get_connection_manager()._parse_sqlite_path

        def location(cs: str) -> str:
            path = parse(cs).split("?", 1)[0]
            return path if path.startswith((":memory:", "file:")) else str(Path(path).resolve())

        if location(queue_cs) != location(store.connection_string):
            raise ValueError(
                "store.transaction(queue): the queue's SQLite database differs from the store's; "
                "a push cannot be atomic with the store write"
            )
    return str(getattr(queue, "table_name", None) or "queue_messages")
