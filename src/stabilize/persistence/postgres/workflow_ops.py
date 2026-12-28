"""The PostgreSQL store's workflow-row operations: summaries, status, deletion, listings, health."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from stabilize.persistence.columns import select_list
from stabilize.persistence.control_states import ENDED_NAMES, OPEN_STAGE_NAMES
from stabilize.persistence.health import postgres_is_healthy
from stabilize.persistence.postgres.converters import (
    paused_to_dict,
    row_to_execution,
)
from stabilize.persistence.postgres.operations import (
    cancel_execution,
    pause_execution,
    resume_execution,
)
from stabilize.persistence.postgres.queries import get_all_pending_workflows as _get_all_pending_workflows
from stabilize.persistence.postgres.queries import (
    retrieve_by_application as _retrieve_by_application,
)
from stabilize.persistence.postgres.queries import (
    retrieve_by_pipeline_config_id as _retrieve_by_pipeline_config_id,
)
from stabilize.persistence.store import (
    WorkflowCriteria,
    WorkflowNotFoundError,
)
from stabilize.persistence.store.owned_rows import WORKFLOW_OWNED_ROWS

if TYPE_CHECKING:
    from collections.abc import Iterator
    from contextlib import AbstractContextManager

    from stabilize.models.workflow import Workflow
    from stabilize.persistence.recovery_page import RecoveryPage

_PIPELINE = select_list("pipeline_executions", "postgres")


class PostgresWorkflowOpsMixin:
    tenant: str
    _engine: Any
    _pool: Any
    _health_timeout: float

    def retrieve(self, execution_id: str) -> Workflow:
        raise NotImplementedError

    def _borrow(self) -> AbstractContextManager[Any]:
        raise NotImplementedError

    def _reading(self, apart: bool = False) -> AbstractContextManager[Any]:
        raise NotImplementedError

    if TYPE_CHECKING:

        def transaction(self, queue: Any | None = None) -> AbstractContextManager[Any]: ...

    if TYPE_CHECKING:

        def transaction(self, queue: Any | None = None) -> AbstractContextManager[Any]: ...

    def recovery_candidate_ids(self, queue_table: str | None, after_id: str | None, limit: int) -> list[str]:
        """Ids of this tenant's live workflows on *queue_table*, keyset-paged by id; the default table owns NULL.

        A PAUSED workflow is one of them when it has been canceled.
        """
        own_default = (queue_table or "queue_messages") == "queue_messages"
        with self._borrow() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM pipeline_executions WHERE stabilize_tenant = %(tenant)s "
                "AND status = ANY(%(statuses)s) AND (status <> 'PAUSED' OR is_canceled) "
                "AND (queue_table = %(queue_table)s "
                "OR (%(own_default)s AND queue_table IS NULL)) "
                "AND (%(after_id)s::text IS NULL OR id > %(after_id)s) ORDER BY id LIMIT %(limit)s",
                {
                    "tenant": self.tenant,
                    "statuses": ["RUNNING", "NOT_STARTED", "BUFFERED", "PAUSED"],
                    "queue_table": queue_table or "queue_messages",
                    "own_default": own_default,
                    "after_id": after_id,
                    "limit": int(limit),
                },
            )
            rows = cur.fetchall()
        return [str(r["id"]) for r in rows]

    def ended_ids_with_open_stages(
        self, queue_table: str | None, after_id: str | None, limit: int, ended_since_ms: int
    ) -> list[str]:
        """Ids of workflows on *queue_table* that ended at or after *ended_since_ms* and have an unfinished stage."""
        with self._borrow() as conn, conn.cursor() as cur:
            cur.execute(
                "WITH open_stages AS MATERIALIZED (SELECT DISTINCT execution_id FROM stage_executions "
                "WHERE stabilize_tenant = %(tenant)s AND status = ANY(%(open)s)) "
                "SELECT e.id FROM open_stages o JOIN pipeline_executions e ON e.id = o.execution_id "
                "WHERE e.stabilize_tenant = %(tenant)s AND e.status = ANY(%(ended)s) "
                "AND e.end_time >= %(since)s AND (e.queue_table = %(queue_table)s "
                "OR (%(own_default)s AND e.queue_table IS NULL)) "
                "AND (%(after_id)s::text IS NULL OR e.id > %(after_id)s) ORDER BY e.id LIMIT %(limit)s",
                {
                    "tenant": self.tenant,
                    "open": list(OPEN_STAGE_NAMES),
                    "ended": list(ENDED_NAMES),
                    "since": int(ended_since_ms),
                    "queue_table": queue_table or "queue_messages",
                    "own_default": (queue_table or "queue_messages") == "queue_messages",
                    "after_id": after_id,
                    "limit": int(limit),
                },
            )
            rows = cur.fetchall()
        return [str(r["id"]) for r in rows]

    def cancel_requests(self, execution_ids: list[str]) -> set[str]:
        """Ids of the stages of *execution_ids* with a cancel that was requested and not yet handled."""
        from stabilize.persistence.postgres.recovery_page import read_cancel_requests

        with self._reading() as conn, conn.cursor() as cur:
            return read_cancel_requests(cur, execution_ids, self.tenant)

    def recovery_page(self, execution_ids: list[str]) -> RecoveryPage:
        """The workflows named, whole, with the store facts recovery asks about, in at most six statements."""
        from stabilize.persistence.postgres.recovery_page import load_recovery_page

        return load_recovery_page(self, execution_ids)

    def retrieve_execution_summary(self, execution_id: str) -> Workflow:
        """Retrieve execution metadata without stages."""
        with self._reading() as conn, conn.cursor() as cur:
            cur.execute(
                f"SELECT {_PIPELINE} FROM pipeline_executions WHERE id = %(id)s AND stabilize_tenant = %(tenant)s",
                {"id": execution_id, "tenant": self.tenant},
            )
            row = cur.fetchone()
            if not row:
                raise WorkflowNotFoundError(execution_id)

            return row_to_execution(row)

    def update_status(self, execution: Workflow) -> None:
        """Update execution status."""
        with self._borrow() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE pipeline_executions SET
                        status = %(status)s,
                        start_time = %(start_time)s,
                        end_time = %(end_time)s,
                        is_canceled = %(is_canceled)s,
                        canceled_by = %(canceled_by)s,
                        cancellation_reason = %(cancellation_reason)s,
                        paused = %(paused)s::jsonb
                    WHERE id = %(id)s AND stabilize_tenant = %(tenant)s
                    """,
                    {
                        "id": execution.id,
                        "tenant": self.tenant,
                        "status": execution.status.name,
                        "start_time": execution.start_time,
                        "end_time": execution.end_time,
                        "is_canceled": execution.is_canceled,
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
        with self._borrow() as conn:
            with conn.cursor() as cur:
                for table, column in WORKFLOW_OWNED_ROWS:
                    cur.execute(
                        f"DELETE FROM {table} WHERE {column} = %(id)s AND stabilize_tenant = %(tenant)s",
                        {"id": execution_id, "tenant": self.tenant},
                    )
            conn.commit()

    def retrieve_by_pipeline_config_id(
        self,
        pipeline_config_id: str,
        criteria: WorkflowCriteria | None = None,
    ) -> Iterator[Workflow]:
        """Retrieve executions by pipeline config ID."""
        return _retrieve_by_pipeline_config_id(self._engine, pipeline_config_id, criteria, self.retrieve)

    def retrieve_by_application(
        self,
        application: str,
        criteria: WorkflowCriteria | None = None,
    ) -> Iterator[Workflow]:
        """Retrieve executions by application."""
        return _retrieve_by_application(self._engine, application, criteria, self.retrieve)

    def get_all_pending_workflows(
        self,
        criteria: WorkflowCriteria | None = None,
    ) -> Iterator[Workflow]:
        """Get all workflows matching criteria across all applications (for recovery)."""
        return _get_all_pending_workflows(self._engine, criteria, self.retrieve)

    def pause(self, execution_id: str, paused_by: str) -> None:
        """Pause an execution, recording workflow.paused in the same transaction."""
        from stabilize.events.recorder.instance import record_workflow_paused_for
        from stabilize.events.txn_scope import scope_connection

        with self.transaction():
            paused = pause_execution(scope_connection(), execution_id, paused_by, self.tenant)
            if paused is not None:
                record_workflow_paused_for(self.tenant, execution_id, paused)

    def resume(self, execution_id: str) -> None:
        """Resume a paused execution, recording workflow.resumed in the same transaction."""
        from stabilize.events.recorder.instance import record_workflow_resumed_for
        from stabilize.events.txn_scope import scope_connection

        with self.transaction():
            paused = resume_execution(scope_connection(), execution_id, self.tenant)
            if paused is not None:
                record_workflow_resumed_for(self.tenant, execution_id, paused, "WorkflowStore.resume")

    def cancel(self, execution_id: str, canceled_by: str, reason: str) -> None:
        """Cancel an execution."""
        cancel_execution(self._engine, execution_id, canceled_by, reason)

    def is_healthy(self, timeout: float | None = None) -> bool:
        """Whether a primary answers within *timeout* seconds, accepts writes and has room for them.

        The time (``DEFAULT_HEALTH_TIMEOUT_SECONDS`` by default) covers the wait for a connection and
        the statements. A connection whose server does not answer in that time is closed. The answer
        is False for a standby, for a server or database in read-only mode, and for a server that
        cannot write a temporary file of 300 kB in the default tablespace of the database.
        """
        return postgres_is_healthy(self._pool, self._health_timeout if timeout is None else timeout)
