"""The decision reads on PostgreSQL: the statuses decide in the statements that load the rows."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.models.stage.stage import CLAIM_MESSAGE
from stabilize.persistence.columns import select_list
from stabilize.persistence.postgres.converters import row_to_stage
from stabilize.persistence.postgres.loads import (
    ONE_STAGE,
    STAGE_OWNER_SQL,
    STAGE_TASKS_SQL,
    assemble_stage,
    assemble_workflow,
    load_workflow,
    related_sql,
    rows_of,
    workflow_rows_sql,
)
from stabilize.persistence.store.decision_defaults import (
    COMPLETE,
    HALTED,
    READINESS_MARKERS,
    SHARED_KEYS,
    STILL_ACTIVE,
    WAITED_FOR,
)

if TYPE_CHECKING:
    from collections.abc import Iterable
    from contextlib import AbstractContextManager

    from stabilize.models.stage import StageExecution
    from stabilize.models.status import WorkflowStatus
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store.decision_defaults import SharedKey

_STAGE = select_list("stage_executions", "postgres")
_WORKFLOW = select_list("pipeline_executions", "postgres", alias="p")

_UPSTREAM_IN = (
    "EXISTS (SELECT 1 FROM stage_executions u WHERE u.execution_id = s.execution_id "
    "AND u.ref_id = ANY(s.requisite_stage_ref_ids) AND u.stabilize_tenant = s.stabilize_tenant "
    "AND u.status = ANY(%({name})s))"
)
_JOIN_WAITS = (
    "EXISTS (SELECT 1 FROM stage_executions s WHERE s.id = %(id)s AND s.stabilize_tenant = %(tenant)s "
    "AND s.execution_id = %(execution_id)s AND s.status = 'NOT_STARTED' AND s.join_type = 'AND' "
    "AND NOT (COALESCE(s.context, '{}'::jsonb) ?| %(markers)s) "
    f"AND {_UPSTREAM_IN.format(name='waited_for')} AND NOT {_UPSTREAM_IN.format(name='halted')} "
    f"AND (s.parent_stage_id IS NOT NULL OR {_UPSTREAM_IN.format(name='still_active')} "
    "OR NOT EXISTS (SELECT 1 FROM stage_executions h WHERE h.execution_id = s.execution_id "
    "AND h.parent_stage_id IS NULL AND h.stabilize_tenant = s.stabilize_tenant "
    "AND h.status = ANY(%(halted)s))))"
)
_MAY_PLAN = (
    "EXISTS (SELECT 1 FROM stage_executions s WHERE s.id = %(id)s AND s.stabilize_tenant = %(tenant)s "
    "AND (s.status = 'NOT_STARTED' OR (s.status = 'RUNNING' AND (COALESCE(s.context, '{}'::jsonb) ? %(claim)s "
    "OR NOT EXISTS (SELECT 1 FROM task_executions t WHERE t.stage_id = s.id "
    "AND t.stabilize_tenant = s.stabilize_tenant)))))"
)
_STAGE_STATEMENTS = (
    f"SELECT {_STAGE}, {_JOIN_WAITS} AS waits {ONE_STAGE}",
    STAGE_OWNER_SQL,
    related_sql(f"{_MAY_PLAN} AND NOT {_JOIN_WAITS}"),
    STAGE_TASKS_SQL,
)

_TOP_LEVEL_WAITS = (
    "COALESCE((SELECT bool_or(t.status = ANY(%(still_active)s)) AND NOT bool_or(t.status = ANY(%(halted)s)) "
    "FROM stage_executions t WHERE t.execution_id = p.id AND t.parent_stage_id IS NULL "
    "AND t.stabilize_tenant = p.stabilize_tenant), FALSE)"
)
_WORKFLOW_WAITS = (
    "(p.status = ANY(%(complete)s) "
    f"OR (NOT COALESCE(p.is_canceled, FALSE) AND (p.status = 'PAUSED' OR {_TOP_LEVEL_WAITS})))"
)
_ONE_WORKFLOW = "FROM pipeline_executions p WHERE p.id = %(id)s AND p.stabilize_tenant = %(tenant)s"
_WORKFLOW_STATEMENTS = (
    f"SELECT {_WORKFLOW}, {_WORKFLOW_WAITS} AS waits {_ONE_WORKFLOW}",
    *workflow_rows_sql(f"NOT EXISTS (SELECT 1 {_ONE_WORKFLOW} AND {_WORKFLOW_WAITS})"),
)


def load_stage_to_start(conn: Any, stage_id: str, execution_id: str, tenant: str) -> StageExecution | None:
    key = {
        "id": stage_id,
        "tenant": tenant,
        "execution_id": execution_id,
        "markers": list(READINESS_MARKERS),
        "claim": CLAIM_MESSAGE,
        "waited_for": list(WAITED_FOR),
        "still_active": list(STILL_ACTIVE),
        "halted": list(HALTED),
    }
    rows = rows_of(conn, _STAGE_STATEMENTS, key)
    if rows[0] and rows[0][0]["waits"]:
        return None
    stage: StageExecution = assemble_stage(stage_id, rows)
    return stage


def load_workflow_to_complete(conn: Any, execution_id: str, tenant: str) -> Workflow | None:
    """The workflow unless it waits; read again as a whole when its rows and their gate disagree.

    Each statement sees what is committed when it starts, so a stage that turns active between two of
    them leaves the later ones without rows.
    """
    key = {
        "id": execution_id,
        "tenant": tenant,
        "complete": list(COMPLETE),
        "still_active": list(STILL_ACTIVE),
        "halted": list(HALTED),
    }
    rows = rows_of(conn, _WORKFLOW_STATEMENTS, key)
    workflow_rows, stage_rows, task_rows = rows
    if workflow_rows and workflow_rows[0]["waits"]:
        return None
    if workflow_rows and not (stage_rows and task_rows):
        return load_workflow(conn, execution_id, tenant)
    return assemble_workflow(execution_id, rows)


class PostgresDecisionMixin:
    tenant: str

    if TYPE_CHECKING:

        def _reading(self) -> AbstractContextManager[Any]: ...

    def retrieve_to_complete(self, execution_id: str) -> Workflow | None:
        with self._reading() as conn:
            return load_workflow_to_complete(conn, execution_id, self.tenant)

    def retrieve_to_start(self, stage_id: str, execution_id: str) -> StageExecution | None:
        with self._reading() as conn:
            return load_stage_to_start(conn, stage_id, execution_id, self.tenant)

    def retrieve_sharing(
        self, execution_id: str, key: SharedKey, value: str, statuses: Iterable[WorkflowStatus]
    ) -> list[StageExecution]:
        if key not in SHARED_KEYS:
            raise ValueError(f"stages do not share a {key!r}")
        sql = (
            f"SELECT {_STAGE} FROM stage_executions WHERE execution_id = %(execution_id)s AND {key} = %(value)s "
            "AND status = ANY(%(statuses)s) AND stabilize_tenant = %(tenant)s ORDER BY id"
        )
        wanted = {
            "execution_id": execution_id,
            "value": value,
            "statuses": [status.name for status in statuses],
            "tenant": self.tenant,
        }
        with self._reading() as conn:
            (rows,) = rows_of(conn, (sql,), wanted)
        return [row_to_stage(row) for row in rows]
