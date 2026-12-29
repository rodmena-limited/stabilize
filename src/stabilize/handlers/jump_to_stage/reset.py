"""Stage reset utilities for jump, restart and re-arm operations."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.dag.merge import LAST_OUTPUTS
from stabilize.dag.passes import REACHED_BEFORE, remember_arrivals
from stabilize.dag.readiness import MM_CONSUMED, MM_TRIGGER, PRUNED_FROM
from stabilize.models.stage.displaced_request import restore_displaced
from stabilize.models.stage.engine_keys import SIGNAL_KEYS
from stabilize.models.stage.stage import PLANNING_FAILED
from stabilize.models.status import ACTIVE_STATUSES, RUN_COMPLETE_STATUSES, WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable
    from collections.abc import Set as AbstractSet

    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution
    from stabilize.tasks.registry import TaskRegistry

STAGE_RESET_KEYS: tuple[str, ...] = (
    "_join_fired",
    "_completed_branches",
    "_activated_branches",
    "_pruned_from",
    "_pruned",
    "_mm_consumed",
    "_mm_trigger",
    "_mm_firings",
    "_mm_open",
    "_mm_due",
    "_mm_last",
    "_task_completion",
    "_gate_checked",
    "_on_failure_planned",
    "_concurrency_waiting_since",
    "_deferred_choice_failed",
    "_jump_bypass",
    "_pending_jump",
    REACHED_BEFORE,
    LAST_OUTPUTS,
    PLANNING_FAILED,
)

TASK_RESET_KEYS: tuple[str, ...] = (
    "exception",
    "error",
    "jump_error",
    "_paused_at",
    "_paused_ms",
    *sorted(SIGNAL_KEYS),
)


def reset_keys_for(implementing_class: str, task_registry: TaskRegistry | None) -> tuple[str, ...]:
    """The context keys a reset clears for a task class, from the registry or the built-in tasks."""
    if task_registry is not None:
        return task_registry.reset_context_keys_for(implementing_class)
    from stabilize.tasks.builtins import BUILTIN_ALIASES, BUILTIN_TASKS

    impl = BUILTIN_TASKS.get(BUILTIN_ALIASES.get(implementing_class, implementing_class))
    return tuple(impl.reset_context_keys) if impl is not None else ()


def reset_tasks(stage: StageExecution, task_registry: TaskRegistry | None = None) -> None:
    """Return every task of *stage* to NOT_STARTED in a new generation and clear what the old run left behind."""
    stage.scheduled_time = None
    restore_displaced(stage.context)
    for key in TASK_RESET_KEYS:
        stage.context.pop(key, None)
    for task in stage.tasks:
        task.status = WorkflowStatus.NOT_STARTED
        task.start_time = None
        task.end_time = None
        task.task_exception_details = {}
        task.generation += 1
        for key in reset_keys_for(task.implementing_class, task_registry):
            stage.context.pop(key, None)


def reset_stage_for_retry(stage: StageExecution, *, task_registry: TaskRegistry | None = None) -> None:
    """Reset a stage and its tasks to NOT_STARTED for retry.

    This modifies the stage in place. Used when reloading fresh from DB.
    """
    stage.status = WorkflowStatus.NOT_STARTED
    stage.start_time = None
    stage.end_time = None
    stage.outputs = {}
    for key in STAGE_RESET_KEYS:
        stage.context.pop(key, None)
    reset_tasks(stage, task_registry)


def last_outputs(
    stage: StageExecution, readers: AbstractSet[str], scope: AbstractSet[str] = frozenset()
) -> dict[str, Any]:
    """The context entry that keeps the outputs of the last complete run of a stage that is about to be reset.

    *readers* are the stages that have read those outputs and do not run again; the stages in *scope* do.
    """
    outputs: dict[str, Any] = stage.outputs
    last = stage.context.get(LAST_OUTPUTS)
    if not stage.status.is_complete or (last and stage.status not in RUN_COMPLETE_STATUSES):
        last = last or {}
        outputs = last.get("outputs") or {}
        readers = readers | (set(last.get("readers") or ()) - scope)
    return {LAST_OUTPUTS: {"outputs": dict(outputs), "readers": sorted(readers)}} if outputs and readers else {}


def _interrupted_trigger(stage: StageExecution, source_id: str) -> str | None:
    """The upstream of the firing that a jump from another stage interrupts."""
    if stage.id == source_id or stage.status not in ACTIVE_STATUSES or stage.status == WorkflowStatus.NOT_STARTED:
        return None
    trigger = stage.context.get(MM_TRIGGER)
    return str(trigger) if trigger else None


def reset_for_jump(
    stage: StageExecution,
    *,
    source_id: str,
    scope: AbstractSet[str],
    readers: AbstractSet[str],
    arrived: AbstractSet[str] = frozenset(),
    task_registry: TaskRegistry | None = None,
) -> None:
    """Reset *stage*, which a jump runs again together with the other stages in *scope*.

    What it recorded about the upstreams outside *scope* stays, except the start of a firing that did not
    end. *readers* are the stages outside *scope* that have read its outputs, and *arrived* are those
    that have completed.
    """
    outside = stage.requisite_stage_ref_ids - scope
    pruned = [ref for ref in stage.context.get(PRUNED_FROM) or () if ref in outside]
    outside -= {_interrupted_trigger(stage, source_id)}
    consumed = [ref for ref in stage.context.get(MM_CONSUMED) or () if ref in outside]
    last = last_outputs(stage, readers, scope)
    reset_stage_for_retry(stage, task_registry=task_registry)
    stage.context.update(last)
    if pruned:
        stage.context[PRUNED_FROM] = pruned
    if consumed:
        stage.context[MM_CONSUMED] = consumed
    remember_arrivals(stage, arrived)


def _end(stage: StageExecution, tasks: Iterable[TaskExecution], status: WorkflowStatus, end_time: int) -> None:
    stage.status = status
    stage.end_time = end_time
    if status in RUN_COMPLETE_STATUSES:
        stage.context.pop(LAST_OUTPUTS, None)
    for task in tasks:
        task.status = status
        task.end_time = end_time


def _running(stage: StageExecution) -> list[TaskExecution]:
    return [task for task in stage.tasks if task.status == WorkflowStatus.RUNNING]


def reset_stage_to_succeeded(stage: StageExecution, end_time: int) -> None:
    """Mark a stage as SUCCEEDED."""
    _end(stage, _running(stage), WorkflowStatus.SUCCEEDED, end_time)


def reset_stage_to_failed_continue(stage: StageExecution, end_time: int) -> None:
    """Mark a stage as FAILED_CONTINUE."""
    _end(stage, _running(stage), WorkflowStatus.FAILED_CONTINUE, end_time)


def reset_stage_to_skipped(stage: StageExecution, end_time: int) -> None:
    """Mark a stage as SKIPPED."""
    _end(stage, stage.tasks, WorkflowStatus.SKIPPED, end_time)


def reset_stage_to_terminal(stage: StageExecution, end_time: int) -> None:
    """Mark a stage as TERMINAL."""
    _end(stage, _running(stage), WorkflowStatus.TERMINAL, end_time)
