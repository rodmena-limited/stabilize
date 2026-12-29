"""Workflow CRUD operations mixin for SqliteWorkflowStore.

Provides store, retrieve, update_status, delete, and exists operations.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from stabilize.persistence.columns import select_list
from stabilize.persistence.control_states import ENDED_NAMES, OPEN_STAGE_NAMES
from stabilize.persistence.sqlite.converters import (
    execution_to_dict,
    paused_to_dict,
    row_to_execution,
    row_to_stage,
    row_to_task,
)
from stabilize.persistence.sqlite.helpers import has_execution_column, has_queue_table_column, insert_stage
from stabilize.persistence.store import WorkflowNotFoundError
from stabilize.persistence.store.ids import check_ids
from stabilize.persistence.store.owned_rows import WORKFLOW_OWNED_ROWS

_PIPELINE = select_list("pipeline_executions", "sqlite")
_STAGE = select_list("stage_executions", "sqlite")
_TASK = select_list("task_executions", "sqlite")

if TYPE_CHECKING:
    import sqlite3

    from stabilize.models.workflow import Workflow
    from stabilize.persistence.recovery_page import RecoveryPage


class SqliteWorkflowCrudMixin:
    """Mixin providing workflow CRUD operations."""

    tenant: str

    if TYPE_CHECKING:

        def _get_connection(self) -> sqlite3.Connection: ...

    def store(self, execution: Workflow) -> None:
        """Store a complete execution.

        Note: This will raise an error if the execution ID already exists.
        Use exists() to check first if needed.
        """
        check_ids(execution, self.tenant)
        conn = self._get_connection()
        try:
            self._insert_execution(conn, execution)
        except Exception:
            conn.rollback()
            raise
        conn.commit()

    def _insert_execution(self, conn: sqlite3.Connection, execution: Workflow) -> None:
        extra = [
            c
            for c, ok in (
                ("queue_table", has_queue_table_column(conn)),
                ("config_version", has_execution_column(conn, "config_version")),
                ("pipeline_config_version", has_execution_column(conn, "pipeline_config_version")),
                ("pipeline_config_sha256", has_execution_column(conn, "pipeline_config_sha256")),
                ("pipeline_config_hash_alg", has_execution_column(conn, "pipeline_config_hash_alg")),
            )
            if ok
        ]
        columns = "".join(f", {c}" for c in extra)
        values = "".join(f", :{c}" for c in extra)
        conn.execute(
            f"""
            INSERT INTO pipeline_executions (
                id, type, application, name, status, context, start_time, end_time,
                start_time_expiry, trigger, is_canceled, canceled_by,
                cancellation_reason, paused, pipeline_config_id,
                is_limit_concurrent, max_concurrent_executions,
                keep_waiting_pipelines, origin, created_at_ms, stabilize_tenant{columns}
            ) VALUES (
                :id, :type, :application, :name, :status, :context, :start_time, :end_time,
                :start_time_expiry, :trigger, :is_canceled, :canceled_by,
                :cancellation_reason, :paused, :pipeline_config_id,
                :is_limit_concurrent, :max_concurrent_executions,
                :keep_waiting_pipelines, :origin, :created_at_ms, :tenant{values}
            )
            """,
            {**execution_to_dict(execution), "tenant": self.tenant},
        )

        for stage in execution.stages:
            insert_stage(conn, stage, execution.id, self.tenant)

    def recovery_candidate_ids(self, queue_table: str | None, after_id: str | None, limit: int) -> list[str]:
        """Ids of this tenant's live workflows on *queue_table*, keyset-paged by id; the default table owns NULL.

        A PAUSED workflow is one of them when it has been canceled.
        """
        own_default = 1 if (queue_table or "queue_messages") == "queue_messages" else 0
        conn = self._get_connection()
        rows = conn.execute(
            "SELECT id FROM pipeline_executions WHERE stabilize_tenant = :tenant "
            "AND (status IN ('RUNNING', 'NOT_STARTED', 'BUFFERED') OR (status = 'PAUSED' AND is_canceled = 1)) "
            "AND (queue_table = :queue_table OR (:own_default = 1 AND queue_table IS NULL)) "
            "AND (:after_id IS NULL OR id > :after_id) ORDER BY id LIMIT :limit",
            {
                "tenant": self.tenant,
                "queue_table": queue_table or "queue_messages",
                "own_default": own_default,
                "after_id": after_id,
                "limit": int(limit),
            },
        ).fetchall()
        return [str(r[0]) for r in rows]

    def ended_ids_with_open_stages(
        self, queue_table: str | None, after_id: str | None, limit: int, ended_since_ms: int
    ) -> list[str]:
        """Ids of workflows on *queue_table* that ended at or after *ended_since_ms* and have an unfinished stage."""
        rows = (
            self._get_connection()
            .execute(
                "SELECT id FROM pipeline_executions WHERE stabilize_tenant = :tenant "
                "AND id IN (SELECT execution_id FROM stage_executions WHERE stabilize_tenant = :tenant "
                "AND status IN (SELECT value FROM json_each(:open))) "
                "AND status IN (SELECT value FROM json_each(:ended)) AND end_time >= :since "
                "AND (queue_table = :queue_table OR (:own_default = 1 AND queue_table IS NULL)) "
                "AND (:after_id IS NULL OR id > :after_id) ORDER BY id LIMIT :limit",
                {
                    "tenant": self.tenant,
                    "open": json.dumps(OPEN_STAGE_NAMES),
                    "ended": json.dumps(ENDED_NAMES),
                    "since": int(ended_since_ms),
                    "queue_table": queue_table or "queue_messages",
                    "own_default": 1 if (queue_table or "queue_messages") == "queue_messages" else 0,
                    "after_id": after_id,
                    "limit": int(limit),
                },
            )
            .fetchall()
        )
        return [str(r[0]) for r in rows]

    def cancel_requests(self, execution_ids: list[str]) -> set[str]:
        """Ids of the stages of *execution_ids* with a cancel that was requested and not yet handled."""
        from stabilize.persistence.sqlite.recovery_page import read_cancel_requests

        return read_cancel_requests(self._get_connection(), execution_ids, self.tenant)

    def recovery_page(self, execution_ids: list[str]) -> RecoveryPage:
        """The workflows named, whole, with the store facts recovery asks about, in at most six statements."""
        from stabilize.persistence.sqlite.recovery_page import load_recovery_page

        return load_recovery_page(self, execution_ids)

    def retrieve(self, execution_id: str) -> Workflow:
        """Retrieve an execution by ID."""
        conn = self._get_connection()

        # Get execution
        result = conn.execute(
            f"SELECT {_PIPELINE} FROM pipeline_executions WHERE id = :id AND stabilize_tenant = :tenant",
            {"id": execution_id, "tenant": self.tenant},
        )
        row = result.fetchone()
        if not row:
            raise WorkflowNotFoundError(execution_id)

        execution = row_to_execution(row)

        # Get stages
        result = conn.execute(
            f"""
            SELECT {_STAGE} FROM stage_executions
            WHERE execution_id = :execution_id AND stabilize_tenant = :tenant
            ORDER BY id
            """,
            {"execution_id": execution_id, "tenant": self.tenant},
        )
        stages = [row_to_stage(stage_row) for stage_row in result.fetchall()]
        by_id = {stage.id: stage for stage in stages}
        for stage in stages:
            stage.execution = execution

        task_rows = conn.execute(
            f"""
            SELECT {_TASK} FROM task_executions
            WHERE stage_id IN (
                SELECT id FROM stage_executions WHERE execution_id = :execution_id AND stabilize_tenant = :tenant
            ) AND stabilize_tenant = :tenant
            ORDER BY id ASC
            """,
            {"execution_id": execution_id, "tenant": self.tenant},
        )
        for task_row in task_rows.fetchall():
            owner = by_id.get(task_row["stage_id"])
            if owner is not None:
                task = row_to_task(task_row)
                task.stage = owner
                owner.tasks.append(task)

        execution.stages = stages
        return execution

    def retrieve_execution_summary(self, execution_id: str) -> Workflow:
        """Retrieve execution metadata without stages."""
        conn = self._get_connection()
        result = conn.execute(
            f"SELECT {_PIPELINE} FROM pipeline_executions WHERE id = :id AND stabilize_tenant = :tenant",
            {"id": execution_id, "tenant": self.tenant},
        )
        row = result.fetchone()
        if not row:
            raise WorkflowNotFoundError(execution_id)

        return row_to_execution(row)

    def update_status(self, execution: Workflow) -> None:
        """Update execution status."""
        conn = self._get_connection()
        conn.execute(
            """
            UPDATE pipeline_executions SET
                status = :status,
                start_time = :start_time,
                end_time = :end_time,
                is_canceled = :is_canceled,
                canceled_by = :canceled_by,
                cancellation_reason = :cancellation_reason,
                paused = :paused
            WHERE id = :id AND stabilize_tenant = :tenant
            """,
            {
                "id": execution.id,
                "tenant": self.tenant,
                "status": execution.status.name,
                "start_time": execution.start_time,
                "end_time": execution.end_time,
                "is_canceled": 1 if execution.is_canceled else 0,
                "canceled_by": execution.canceled_by,
                "cancellation_reason": execution.cancellation_reason,
                "paused": (json.dumps(paused_to_dict(execution.paused)) if execution.paused else None),
            },
        )
        conn.commit()

    def delete(self, execution_id: str) -> None:
        """Delete an execution and every store row it owns.

        Queue and dead-letter rows belong to the queue: see Queue.purge_workflow.
        """
        conn = self._get_connection()
        present = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()}
        try:
            for table, column in WORKFLOW_OWNED_ROWS:
                if table in present:
                    conn.execute(
                        f"DELETE FROM {table} WHERE {column} = :id AND stabilize_tenant = :tenant",
                        {"id": execution_id, "tenant": self.tenant},
                    )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    def exists(self, execution_id: str) -> bool:
        """Check if a workflow exists.

        Args:
            execution_id: The workflow ID to check

        Returns:
            True if the workflow exists, False otherwise
        """
        conn = self._get_connection()
        result = conn.execute(
            "SELECT 1 FROM pipeline_executions WHERE id = :id AND stabilize_tenant = :tenant",
            {"id": execution_id, "tenant": self.tenant},
        )
        return result.fetchone() is not None
