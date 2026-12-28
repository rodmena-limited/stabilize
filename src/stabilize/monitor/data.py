"""Data fetching layer for the monitor command."""

from __future__ import annotations

import contextlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from stabilize.models.failure import error_in
from stabilize.models.status import WorkflowStatus
from stabilize.monitor.models import (
    MonitorData,
    QueueStats,
    StageView,
    TaskView,
    WorkflowStats,
    WorkflowView,
    format_duration,
)
from stabilize.persistence.columns import select_list
from stabilize.persistence.tenancy import EVERY_TENANT, TenantContextError, bound_tenant

_PG_PIPELINE = select_list("pipeline_executions", "postgres")
_PG_STAGE = select_list("stage_executions", "postgres")
_PG_TASK = select_list("task_executions", "postgres")
_SQLITE_PIPELINE = select_list("pipeline_executions", "sqlite")
_SQLITE_STAGE = select_list("stage_executions", "sqlite")
_SQLITE_TASK = select_list("task_executions", "sqlite")

if TYPE_CHECKING:
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue


def _count(row: Any) -> int:
    """Read one COUNT(*) value from a cursor row, whether the driver returns a tuple-like row or a dict."""
    if row is None:
        return 0
    try:
        return int(row["n"])
    except (KeyError, TypeError, IndexError):
        return int(row[0])


# Re-export for backward compatibility
__all__ = [
    "MonitorData",
    "MonitorDataFetcher",
    "QueueStats",
    "StageView",
    "TaskView",
    "WorkflowStats",
    "WorkflowView",
    "format_duration",
]


class MonitorDataFetcher:
    """Fetches monitoring data from the database.

    It reads the rows of one tenant: *tenant*, or the tenant of *store* when none is given. With
    *every_tenant* it reads the rows of all tenants. That view needs a store without a tenant, or with
    ``tenant="all-tenants"`` in tenancy mode.

    Raises:
        TenantContextError: The caller asks for another tenant than the one *store* is bound to, or for all
        ValueError: The caller gives a tenant and asks for all of them
    """

    def __init__(
        self,
        store: WorkflowStore,
        queue: Queue | None = None,
        stuck_threshold_seconds: int = 300,
        tenant: str | None = None,
        *,
        every_tenant: bool = False,
    ) -> None:
        if every_tenant and tenant is not None:
            raise ValueError("tenant and every_tenant exclude each other")
        bound = bound_tenant(store)
        if bound and (every_tenant or tenant not in (None, bound)):
            raise TenantContextError(
                f"the store is bound to tenant {bound!r} and the monitor shows this tenant only; the view of all "
                f"tenants needs a store without a tenant, or with tenant={EVERY_TENANT!r} in tenancy mode"
            )
        self.store = store
        self.queue = queue
        self.stuck_threshold_seconds = stuck_threshold_seconds
        self.tenant = None if every_tenant else (tenant if tenant is not None else str(getattr(store, "tenant", "")))

    def _pg_tenant(self) -> tuple[str, dict[str, Any]]:
        if self.tenant is None:
            return "", {}
        return " AND stabilize_tenant = %(tenant)s", {"tenant": self.tenant}

    def _sqlite_tenant(self) -> tuple[str, list[Any]]:
        if self.tenant is None:
            return "", []
        return " AND stabilize_tenant = ?", [self.tenant]

    def fetch(
        self,
        app_filter: str | None = None,
        limit: int = 50,
        status_filter: str = "all",
    ) -> MonitorData:
        """Fetch current monitoring data from the database."""
        try:
            workflows = self._fetch_workflows(app_filter, limit, status_filter)
            queue_stats = self._fetch_queue_stats()
            workflow_stats = self._calculate_workflow_stats(workflows)

            return MonitorData(
                workflows=workflows,
                queue_stats=queue_stats,
                workflow_stats=workflow_stats,
                fetch_time=datetime.now(UTC).astimezone(),
            )
        except Exception as e:
            return MonitorData(
                workflows=[],
                queue_stats=QueueStats(),
                workflow_stats=WorkflowStats(),
                fetch_time=datetime.now(UTC).astimezone(),
                error=str(e),
            )

    def _fetch_workflows(
        self,
        app_filter: str | None,
        limit: int,
        status_filter: str,
    ) -> list[WorkflowView]:
        """Fetch workflows: through the store API for one tenant, batched SQL for the every-tenant view."""
        if self.tenant is not None:
            return self._fetch_workflows_through_store(app_filter, limit, status_filter)
        workflows_map: dict[str, WorkflowView] = {}
        stage_ids: list[str] = []
        workflow_ids: list[str] = []

        # 1. Fetch Workflows
        # ------------------
        from stabilize.persistence.sqlite import SqliteWorkflowStore

        if hasattr(self.store, "_pool"):
            # PostgreSQL
            with cast("Any", self.store)._borrow() as conn, conn.cursor() as cur:
                # Build Query
                query, params = self._build_workflow_query(app_filter, limit, status_filter, dialect="postgres")
                cur.execute(query, params)
                rows = cur.fetchall()

                for row in rows:
                    wf_view = self._row_to_workflow_view(row)
                    workflows_map[wf_view.id] = wf_view
                    workflow_ids.append(wf_view.id)

                if not workflow_ids:
                    return []

                # 2. Fetch Stages
                # ---------------
                cur.execute(
                    f"""
                        SELECT {_PG_STAGE} FROM stage_executions
                        WHERE execution_id = ANY(%(ids)s){self._pg_tenant()[0]}
                        ORDER BY start_time ASC
                        """,
                    {"ids": workflow_ids, **self._pg_tenant()[1]},
                )
                stage_rows = cur.fetchall()

                stage_map = {}  # id -> StageView
                for row in stage_rows:
                    stage_view = self._row_to_stage_view(row)
                    # Temp map by ref_id for linking? No, need unique ID
                    stage_map[stage_view.ref_id] = stage_view
                    # Actually we need to attach to workflow immediately
                    if stage_view.execution_id in workflows_map:
                        workflows_map[stage_view.execution_id].stages.append(stage_view)
                        stage_ids.append(row["id"])

                if not stage_ids:
                    return list(workflows_map.values())

                # 3. Fetch Tasks
                # --------------
                cur.execute(
                    f"""
                        SELECT {_PG_TASK} FROM task_executions
                        WHERE stage_id = ANY(%(ids)s){self._pg_tenant()[0]}
                        ORDER BY start_time ASC
                        """,
                    {"ids": stage_ids, **self._pg_tenant()[1]},
                )
                task_rows = cur.fetchall()

                # Map tasks to stages. We need a way to find stage by ID.
                # Re-iterate stages to build a lookup map by DB ID
                stage_lookup = {}
                for wf in workflows_map.values():
                    for stage in wf.stages:
                        # We need the internal DB ID to link tasks, but StageView doesn't have it by default.
                        # We stored it in _row_to_stage_view temporarily
                        if stage.db_id is not None:
                            stage_lookup[stage.db_id] = stage

                for row in task_rows:
                    task_view = self._row_to_task_view(row)
                    stage_id = row["stage_id"]
                    if stage_id in stage_lookup:
                        stage_lookup[stage_id].tasks.append(task_view)

        elif isinstance(self.store, SqliteWorkflowStore):
            # SQLite
            conn_mgr = self.store._manager
            conn = conn_mgr.get_sqlite_connection(self.store.connection_string)
            cursor = conn.cursor()

            # 1. Fetch Workflows
            query, params = self._build_workflow_query(app_filter, limit, status_filter, dialect="sqlite")
            cursor.execute(query, params)
            rows = cursor.fetchall()

            for row in rows:
                wf_view = self._row_to_workflow_view(row)
                workflows_map[wf_view.id] = wf_view
                workflow_ids.append(wf_view.id)

            if not workflow_ids:
                return []

            # 2. Fetch Stages
            # SQLite doesn't support = ANY(), use IN (?,?,?)
            placeholders = ",".join("?" * len(workflow_ids))
            cursor.execute(
                f"""
                SELECT {_SQLITE_STAGE} FROM stage_executions
                WHERE execution_id IN ({placeholders}){self._sqlite_tenant()[0]}
                ORDER BY start_time ASC
                """,
                [*workflow_ids, *self._sqlite_tenant()[1]],
            )
            stage_rows = cursor.fetchall()

            stage_lookup = {}  # db_id -> StageView

            for row in stage_rows:
                stage_view = self._row_to_stage_view(row)
                # SQLite rows can be accessed by name if RowFactory is set, usually is in Stabilize
                ex_id = row["execution_id"]
                if ex_id in workflows_map:
                    workflows_map[ex_id].stages.append(stage_view)
                    stage_ids.append(row["id"])
                    stage_lookup[row["id"]] = stage_view

            if not stage_ids:
                return list(workflows_map.values())

            # 3. Fetch Tasks
            placeholders = ",".join("?" * len(stage_ids))
            cursor.execute(
                f"""
                SELECT {_SQLITE_TASK} FROM task_executions
                WHERE stage_id IN ({placeholders}){self._sqlite_tenant()[0]}
                ORDER BY start_time ASC
                """,
                [*stage_ids, *self._sqlite_tenant()[1]],
            )
            task_rows = cursor.fetchall()

            for row in task_rows:
                task_view = self._row_to_task_view(row)
                st_id = row["stage_id"]
                if st_id in stage_lookup:
                    stage_lookup[st_id].tasks.append(task_view)

        # Sort stages and tasks just in case DB didn't
        # And convert dictionary to list
        return sorted(
            workflows_map.values(),
            key=lambda w: (0 if w.status == WorkflowStatus.RUNNING else 1, w.start_time or 0),
        )

    def _fetch_workflows_through_store(
        self, app_filter: str | None, limit: int, status_filter: str
    ) -> list[WorkflowView]:
        from stabilize.persistence.store import WorkflowCriteria

        statuses: set[WorkflowStatus] | None = None
        if status_filter == "running":
            statuses = {WorkflowStatus.RUNNING}
        elif status_filter == "failed":
            statuses = {WorkflowStatus.TERMINAL, WorkflowStatus.FAILED_CONTINUE, WorkflowStatus.CANCELED}
        criteria = WorkflowCriteria(page_size=limit, statuses=statuses, include_unstarted=True)
        if app_filter:
            workflows = list(self.store.retrieve_by_application(app_filter, criteria))
        else:
            workflows = list(self.store.get_all_pending_workflows(criteria))
        views = [self._workflow_to_view(workflow) for workflow in workflows]
        return sorted(views, key=lambda w: (0 if w.status == WorkflowStatus.RUNNING else 1, w.start_time or 0))

    def _workflow_to_view(self, workflow: Any) -> WorkflowView:
        stages = []
        for stage in sorted(workflow.stages, key=lambda s: (s.start_time is None, s.start_time or 0)):
            tasks = [
                TaskView(
                    name=task.name,
                    implementing_class=task.implementing_class,
                    status=task.status,
                    start_time=task.start_time,
                    end_time=task.end_time,
                    error=error_in(task.task_exception_details),
                )
                for task in sorted(stage.tasks, key=lambda t: (t.start_time is None, t.start_time or 0))
            ]
            stages.append(
                StageView(
                    ref_id=stage.ref_id,
                    name=stage.name or "",
                    status=stage.status,
                    start_time=stage.start_time,
                    end_time=stage.end_time,
                    execution_id=workflow.id,
                    tasks=tasks,
                    db_id=stage.id,
                )
            )
        return WorkflowView(
            id=workflow.id,
            application=workflow.application,
            name=workflow.name or "",
            status=workflow.status,
            start_time=workflow.start_time,
            end_time=workflow.end_time,
            stages=stages,
        )

    def _build_workflow_query(self, app: str | None, limit: int, status: str, dialect: str) -> tuple[str, Any]:
        """Build the SQL query for fetching workflows."""
        clauses: list[str] = []

        if dialect == "postgres":
            pg_params: dict[str, Any] = {}
            if app:
                clauses.append("application = %(app)s")
                pg_params["app"] = app
            if self.tenant is not None:
                clauses.append("stabilize_tenant = %(tenant)s")
                pg_params["tenant"] = self.tenant

            if status == "running":
                clauses.append("status = 'RUNNING'")
            elif status == "failed":
                clauses.append("status IN ('TERMINAL', 'FAILED_CONTINUE', 'CANCELED')")

            where = "WHERE " + " AND ".join(clauses) if clauses else ""
            pg_params["limit"] = limit

            query = f"""
                SELECT {_PG_PIPELINE} FROM pipeline_executions
                {where}
                ORDER BY
                    CASE WHEN status = 'RUNNING' THEN 0 ELSE 1 END,
                    created_at DESC
                LIMIT %(limit)s
            """
            return query, pg_params
        sqlite_params: list[Any] = []
        if app:
            clauses.append("application = ?")
            sqlite_params.append(app)
        if self.tenant is not None:
            clauses.append("stabilize_tenant = ?")
            sqlite_params.append(self.tenant)

        if status == "running":
            clauses.append("status = 'RUNNING'")
        elif status == "failed":
            clauses.append("status IN ('TERMINAL', 'FAILED_CONTINUE', 'CANCELED')")

        where = "WHERE " + " AND ".join(clauses) if clauses else ""
        sqlite_params.append(limit)

        query = f"""
                SELECT {_SQLITE_PIPELINE} FROM pipeline_executions
                {where}
                ORDER BY
                    CASE WHEN status = 'RUNNING' THEN 0 ELSE 1 END,
                    created_at DESC
                LIMIT ?
            """
        return query, sqlite_params

    def _row_to_workflow_view(self, row: Any) -> WorkflowView:
        return WorkflowView(
            id=row["id"],
            application=row["application"],
            name=row["name"] or "",
            status=WorkflowStatus[row["status"]],
            start_time=row["start_time"],
            end_time=row["end_time"],
            stages=[],
        )

    def _row_to_stage_view(self, row: Any) -> StageView:
        return StageView(
            ref_id=row["ref_id"],
            name=row["name"] or "",
            status=WorkflowStatus[row["status"]],
            start_time=row["start_time"],
            end_time=row["end_time"],
            execution_id=row["execution_id"],
            tasks=[],
            db_id=row["id"],
        )

    def _row_to_task_view(self, row: Any) -> TaskView:
        # Handle JSON exception details safely
        error = None
        with contextlib.suppress(Exception):
            details = row["task_exception_details"]
            if details:
                if isinstance(details, str):
                    import json

                    details = json.loads(details)
                error = error_in(details)

        return TaskView(
            name=row["name"],
            implementing_class=row["implementing_class"],
            status=WorkflowStatus[row["status"]],
            start_time=row["start_time"],
            end_time=row["end_time"],
            error=error,
        )

        # Removed _fetch_recent_workflows and _convert_workflow as they are replaced by the batch logic above

    def _fetch_queue_stats(self) -> QueueStats:
        """Queue counts through the queue's own API, in its own table and clock."""
        if self.queue is None:
            return QueueStats()
        try:
            counts = self.queue.counts(self.stuck_threshold_seconds, every_tenant=self.tenant is None)
        except Exception:
            return QueueStats()
        return QueueStats(pending=counts.pending, processing=counts.processing, stuck=counts.stuck)

    def _calculate_workflow_stats(self, workflows: list[WorkflowView]) -> WorkflowStats:
        """Calculate aggregate workflow statistics."""
        stats = WorkflowStats(total=len(workflows))

        for wf in workflows:
            if wf.status == WorkflowStatus.RUNNING:
                stats.running += 1
            elif wf.status == WorkflowStatus.SUCCEEDED:
                stats.succeeded += 1
            elif wf.status.is_failure:
                stats.failed += 1

        return stats
