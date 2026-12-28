"""Helper functions for SQLite persistence."""

from __future__ import annotations

import json
import sqlite3
from typing import TYPE_CHECKING, Any

from stabilize.errors import ConcurrencyError
from stabilize.persistence.task_state import needs_write
from stabilize.persistence.tenancy import refuse_foreign_row

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution


_QUEUE_TABLE_COLUMN: dict[int, bool] = {}


_COLUMNS: dict[tuple[int, str], bool] = {}


def has_execution_column(conn: sqlite3.Connection, name: str) -> bool:
    key = (id(conn), name)
    if not _COLUMNS.get(key):
        columns = {row[1] for row in conn.execute("PRAGMA table_info(pipeline_executions)").fetchall()}
        _COLUMNS[key] = name in columns
    return _COLUMNS[key]


def has_queue_table_column(conn: sqlite3.Connection) -> bool:
    """Whether pipeline_executions has queue_table (SQLite migration 4 applied on this database)."""
    key = id(conn)
    if not _QUEUE_TABLE_COLUMN.get(key):
        columns = {row[1] for row in conn.execute("PRAGMA table_info(pipeline_executions)").fetchall()}
        _QUEUE_TABLE_COLUMN[key] = "queue_table" in columns
    return _QUEUE_TABLE_COLUMN[key]


def stage_params(stage: StageExecution, execution_id: str, tenant: str) -> dict[str, Any]:
    """The column values of a stage row."""
    return {
        "id": stage.id,
        "execution_id": execution_id,
        "ref_id": stage.ref_id,
        "type": stage.type,
        "name": stage.name,
        "status": stage.status.name,
        "context": json.dumps(stage.context_to_store(), default=str),
        "outputs": json.dumps(stage.outputs, default=str),
        "requisite_stage_ref_ids": json.dumps(sorted(stage.requisite_stage_ref_ids)),
        "parent_stage_id": stage.parent_stage_id,
        "synthetic_stage_owner": (stage.synthetic_stage_owner.value if stage.synthetic_stage_owner else None),
        "start_time": stage.start_time,
        "end_time": stage.end_time,
        "start_time_expiry": stage.start_time_expiry,
        "scheduled_time": stage.scheduled_time,
        "version": stage.version,
        "join_type": stage.join_type.value,
        "join_threshold": stage.join_threshold,
        "split_type": stage.split_type.value,
        "split_conditions": json.dumps(stage.split_conditions),
        "mi_config": json.dumps(stage.mi_config.to_dict()) if stage.mi_config else None,
        "deferred_choice_group": stage.deferred_choice_group,
        "milestone_ref_id": stage.milestone_ref_id,
        "milestone_status": stage.milestone_status,
        "mutex_key": stage.mutex_key,
        "cancel_region": stage.cancel_region,
        "tenant": tenant,
    }


def insert_stage(conn: sqlite3.Connection, stage: StageExecution, execution_id: str, tenant: str) -> None:
    """Insert a stage."""
    conn.execute(
        """
        INSERT INTO stage_executions (
            id, execution_id, ref_id, type, name, status, context, outputs,
            requisite_stage_ref_ids, parent_stage_id, synthetic_stage_owner,
            start_time, end_time, start_time_expiry, scheduled_time, version,
            join_type, join_threshold, split_type, split_conditions,
            mi_config, deferred_choice_group, milestone_ref_id,
            milestone_status, mutex_key, cancel_region, stabilize_tenant
        ) VALUES (
            :id, :execution_id, :ref_id, :type, :name, :status,
            :context, :outputs, :requisite_stage_ref_ids,
            :parent_stage_id, :synthetic_stage_owner, :start_time,
            :end_time, :start_time_expiry, :scheduled_time, :version,
            :join_type, :join_threshold, :split_type, :split_conditions,
            :mi_config, :deferred_choice_group, :milestone_ref_id,
            :milestone_status, :mutex_key, :cancel_region, :tenant
        )
        """,
        stage_params(stage, execution_id, tenant),
    )

    # Insert tasks
    for task in stage.tasks:
        upsert_task(conn, task, stage.id, tenant)


_UPDATE_STAGE = """
    UPDATE stage_executions SET
        ref_id = :ref_id,
        type = :type,
        name = :name,
        status = :status,
        context = :context,
        outputs = :outputs,
        requisite_stage_ref_ids = :requisite_stage_ref_ids,
        parent_stage_id = :parent_stage_id,
        synthetic_stage_owner = :synthetic_stage_owner,
        start_time = :start_time,
        end_time = :end_time,
        start_time_expiry = :start_time_expiry,
        scheduled_time = :scheduled_time,
        join_type = :join_type,
        join_threshold = :join_threshold,
        split_type = :split_type,
        split_conditions = :split_conditions,
        mi_config = :mi_config,
        deferred_choice_group = :deferred_choice_group,
        milestone_ref_id = :milestone_ref_id,
        milestone_status = :milestone_status,
        mutex_key = :mutex_key,
        cancel_region = :cancel_region,
        version = version + 1
    WHERE id = :id AND version = :version AND stabilize_tenant = :tenant
"""


def update_stage(conn: sqlite3.Connection, stage: StageExecution, tenant: str, expected_phase: str | None) -> int:
    """Write every column of a stored stage under its version check; returns the number of rows written."""
    params = stage_params(stage, "", tenant)
    if expected_phase is None:
        return conn.execute(_UPDATE_STAGE, params).rowcount
    params["expected_phase"] = expected_phase
    return conn.execute(_UPDATE_STAGE + " AND status = :expected_phase", params).rowcount


def upsert_task(
    conn: sqlite3.Connection, task: TaskExecution, stage_id: str, tenant: str, only_changed: bool = False
) -> None:
    """Insert or update a task with optimistic locking."""
    if only_changed and not needs_write(task):
        return
    # First try to update existing row with version check
    cursor = conn.execute(
        """
        UPDATE task_executions SET
            name = :name,
            implementing_class = :implementing_class,
            status = :status,
            start_time = :start_time,
            end_time = :end_time,
            stage_start = :stage_start,
            stage_end = :stage_end,
            loop_start = :loop_start,
            loop_end = :loop_end,
            task_exception_details = :task_exception_details,
            generation = :generation,
            version = version + 1
        WHERE id = :id AND version = :version AND stabilize_tenant = :tenant
        """,
        {
            "id": task.id,
            "tenant": tenant,
            "name": task.name,
            "implementing_class": task.implementing_class,
            "status": task.status.name,
            "start_time": task.start_time,
            "end_time": task.end_time,
            "stage_start": 1 if task.stage_start else 0,
            "stage_end": 1 if task.stage_end else 0,
            "loop_start": 1 if task.loop_start else 0,
            "loop_end": 1 if task.loop_end else 0,
            "task_exception_details": json.dumps(task.task_exception_details, default=str),
            "generation": task.generation,
            "version": task.version,
        },
    )

    if cursor.rowcount == 0:
        # Row doesn't exist or version mismatch - try insert
        try:
            conn.execute(
                """
                INSERT INTO task_executions (
                    id, stage_id, name, implementing_class, status,
                    start_time, end_time, stage_start, stage_end,
                    loop_start, loop_end, task_exception_details, version, generation, stabilize_tenant
                ) VALUES (
                    :id, :stage_id, :name, :implementing_class, :status,
                    :start_time, :end_time, :stage_start, :stage_end,
                    :loop_start, :loop_end, :task_exception_details, 0, :generation, :tenant
                )
                """,
                {
                    "id": task.id,
                    "stage_id": stage_id,
                    "tenant": tenant,
                    "name": task.name,
                    "implementing_class": task.implementing_class,
                    "status": task.status.name,
                    "start_time": task.start_time,
                    "end_time": task.end_time,
                    "stage_start": 1 if task.stage_start else 0,
                    "stage_end": 1 if task.stage_end else 0,
                    "loop_start": 1 if task.loop_start else 0,
                    "loop_end": 1 if task.loop_end else 0,
                    "task_exception_details": json.dumps(task.task_exception_details, default=str),
                    "generation": task.generation,
                },
            )
        except sqlite3.IntegrityError as exc:
            held = conn.execute(
                "SELECT stabilize_tenant FROM task_executions WHERE id = :id", {"id": task.id}
            ).fetchone()
            refuse_foreign_row("task_executions", task.id, held[0] if held else None, tenant)
            raise ConcurrencyError(
                f"Task {task.id} was modified concurrently (expected version {task.version})"
            ) from exc
    else:
        # Update successful - increment local version
        task.version += 1
