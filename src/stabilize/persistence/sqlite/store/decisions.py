"""The decision reads on SQLite: one status query, then the full read when there is something to decide."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.models.stage.stage import CLAIM_MESSAGE
from stabilize.persistence.columns import select_list
from stabilize.persistence.sqlite.converters import row_to_stage
from stabilize.persistence.store.decision_defaults import (
    COMPLETE,
    HALTED,
    READINESS_MARKERS,
    SHARED_KEYS,
    STILL_ACTIVE,
    WAITED_FOR,
)

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Iterable

    from stabilize.models.stage import StageExecution
    from stabilize.models.status import WorkflowStatus
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store.decision_defaults import SharedKey

_STAGE = select_list("stage_executions", "sqlite")


def _in(names: Iterable[str]) -> str:
    return ", ".join(f"'{name}'" for name in names)


_UPSTREAM_IN = (
    "EXISTS (SELECT 1 FROM json_each(COALESCE(NULLIF(s.requisite_stage_ref_ids, ''), '[]')) r "
    "JOIN stage_executions u ON u.execution_id = s.execution_id AND u.ref_id = r.value "
    "WHERE u.stabilize_tenant = s.stabilize_tenant AND u.status IN ({names}))"
)
_JOIN_WAITS = (
    "s.execution_id = :execution_id AND s.status = 'NOT_STARTED' AND s.join_type = 'AND' "
    + "".join(f"AND instr(COALESCE(s.context, ''), '\"{marker}\"') = 0 " for marker in READINESS_MARKERS)
    + f"AND {_UPSTREAM_IN.format(names=_in(WAITED_FOR))} AND NOT {_UPSTREAM_IN.format(names=_in(HALTED))} "
    f"AND (s.parent_stage_id IS NOT NULL OR {_UPSTREAM_IN.format(names=_in(STILL_ACTIVE))} "
    "OR NOT EXISTS (SELECT 1 FROM stage_executions h WHERE h.execution_id = s.execution_id "
    "AND h.parent_stage_id IS NULL AND h.stabilize_tenant = s.stabilize_tenant "
    f"AND h.status IN ({_in(HALTED)})))"
)
_MAY_PLAN = (
    f"s.status = 'NOT_STARTED' OR (s.status = 'RUNNING' AND (instr(COALESCE(s.context, ''), '\"{CLAIM_MESSAGE}\"') > 0 "
    "OR NOT EXISTS (SELECT 1 FROM task_executions t WHERE t.stage_id = s.id "
    "AND t.stabilize_tenant = s.stabilize_tenant)))"
)
_START_READ = (
    f"SELECT ({_JOIN_WAITS}) AS waits, ({_MAY_PLAN}) AS may_plan "
    "FROM stage_executions s WHERE s.id = :id AND s.stabilize_tenant = :tenant"
)
_WORKFLOW_WAITS = (
    "SELECT 1 FROM pipeline_executions p WHERE p.id = :id AND p.stabilize_tenant = :tenant "
    f"AND (p.status IN ({_in(COMPLETE)}) OR (COALESCE(p.is_canceled, 0) = 0 AND (p.status = 'PAUSED' OR ("
    f"SELECT MAX(t.status IN ({_in(STILL_ACTIVE)})) = 1 AND MAX(t.status IN ({_in(HALTED)})) = 0 "
    "FROM stage_executions t WHERE t.execution_id = p.id AND t.parent_stage_id IS NULL "
    "AND t.stabilize_tenant = p.stabilize_tenant))))"
)


class SqliteDecisionMixin:
    tenant: str

    if TYPE_CHECKING:

        def _get_connection(self) -> sqlite3.Connection: ...

        def retrieve(self, execution_id: str) -> Workflow: ...

        def _load_stage(self, stage_id: str, with_upstreams: bool) -> StageExecution: ...

    def _waits(self, sql: str, key: dict[str, Any]) -> bool:
        return self._get_connection().execute(sql, {**key, "tenant": self.tenant}).fetchone() is not None

    def retrieve_to_complete(self, execution_id: str) -> Workflow | None:
        if self._waits(_WORKFLOW_WAITS, {"id": execution_id}):
            return None
        return self.retrieve(execution_id)

    def retrieve_to_start(self, stage_id: str, execution_id: str) -> StageExecution | None:
        key = {"id": stage_id, "execution_id": execution_id, "tenant": self.tenant}
        read = self._get_connection().execute(_START_READ, key).fetchone()
        if read is not None and read["waits"]:
            return None
        return self._load_stage(stage_id, with_upstreams=read is None or bool(read["may_plan"]))

    def retrieve_sharing(
        self, execution_id: str, key: SharedKey, value: str, statuses: Iterable[WorkflowStatus]
    ) -> list[StageExecution]:
        if key not in SHARED_KEYS:
            raise ValueError(f"stages do not share a {key!r}")
        rows = self._get_connection().execute(
            f"SELECT {_STAGE} FROM stage_executions WHERE execution_id = :execution_id AND {key} = :value "
            f"AND status IN ({_in(status.name for status in statuses)}) AND stabilize_tenant = :tenant ORDER BY id",
            {"execution_id": execution_id, "value": value, "tenant": self.tenant},
        )
        return [row_to_stage(row) for row in rows.fetchall()]
