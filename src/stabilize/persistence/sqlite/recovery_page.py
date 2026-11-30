"""SQLite: one page of workflows for recovery in at most five statements."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from stabilize.persistence.columns import select_list
from stabilize.persistence.recovery_page import RecoveryPage, running_claims
from stabilize.persistence.sqlite.converters import row_to_execution, row_to_stage, row_to_task

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

_PIPELINE = select_list("pipeline_executions", "sqlite")
_STAGE = select_list("stage_executions", "sqlite")
_TASK = select_list("task_executions", "sqlite")
_IDS = "(SELECT value FROM json_each(:ids))"


def load_recovery_page(store: Any, execution_ids: list[str]) -> RecoveryPage:
    page = RecoveryPage()
    if not execution_ids:
        return page
    conn = store._get_connection()
    scope = {"ids": json.dumps(list(execution_ids)), "tenant": store.tenant}
    by_id = {}
    for row in conn.execute(
        f"SELECT {_PIPELINE} FROM pipeline_executions WHERE id IN {_IDS} AND stabilize_tenant = :tenant", scope
    ).fetchall():
        workflow = row_to_execution(row)
        workflow.stages = []
        by_id[workflow.id] = workflow
    stages: dict[str, StageExecution] = {}
    for row in conn.execute(
        f"SELECT {_STAGE} FROM stage_executions "
        f"WHERE execution_id IN {_IDS} AND stabilize_tenant = :tenant ORDER BY id",
        scope,
    ).fetchall():
        owner = by_id.get(row["execution_id"])
        if owner is None:
            continue
        stage = row_to_stage(row)
        stage.execution = owner
        owner.stages.append(stage)
        stages[stage.id] = stage
    for row in conn.execute(
        f"SELECT {_TASK} FROM task_executions WHERE stabilize_tenant = :tenant AND stage_id IN "
        f"(SELECT id FROM stage_executions WHERE execution_id IN {_IDS} AND stabilize_tenant = :tenant) "
        "ORDER BY id ASC",
        scope,
    ).fetchall():
        holder = stages.get(row["stage_id"])
        if holder is None:
            continue
        task = row_to_task(row)
        task.stage = holder
        holder.tasks.append(task)
    page.workflows = [by_id[i] for i in execution_ids if i in by_id]
    claims = running_claims(page.workflows)
    if claims:
        rows = conn.execute(
            "SELECT message_id FROM processed_messages WHERE stabilize_tenant = :tenant "
            "AND message_id IN (SELECT value FROM json_each(:claims))",
            {"claims": json.dumps(claims), "tenant": store.tenant},
        ).fetchall()
        page.processed_claims = {str(row[0]) for row in rows}
    if store.supports_signal_storage():
        rows = conn.execute(
            "SELECT execution_id, stage_ref_id, CAST(strftime('%s', max(created_at)) AS INTEGER) * 1000 "
            f"FROM workflow_signals WHERE execution_id IN {_IDS} AND consumed = 0 AND stabilize_tenant = :tenant "
            "GROUP BY execution_id, stage_ref_id",
            scope,
        ).fetchall()
        page.signalled = {(str(row[0]), str(row[1])): int(row[2]) for row in rows if row[2] is not None}
    return page
