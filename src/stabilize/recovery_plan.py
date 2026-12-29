"""The messages one recovery sweep re-issues for one workflow.

Each rule rebuilds the message the normal path would have pushed from what the
store already records, and only when no queued message (including one being
handled) does the same work.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING, Any

from stabilize.dag.held import is_gated
from stabilize.dag.milestone import is_failing
from stabilize.dag.multi_merge import is_armed, is_open
from stabilize.dag.passes import is_left_behind
from stabilize.dag.quorum import misses_quorum
from stabilize.dag.startable import by_ref_id, closes, fails_at_its_gates, fires_again, start_would_act
from stabilize.handlers.suspend_wake import WAKE_ID, due_wake
from stabilize.models.stage.completion_records import recorded_completion, recorded_jump
from stabilize.models.stage.enums import JoinType
from stabilize.models.stage.stage import CLAIM_MESSAGE
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import (
    CompleteStage,
    CompleteTask,
    JumpToStage,
    ResumeStage,
    RunTask,
    SignalStage,
    StartStage,
    StartTask,
)
from stabilize.recovery_ends import (
    ACTIVE,
    completion,
    fails_beside_active_stages,
    owed_end,
    plan_cancel,
    plan_ended_workflow,
    requested_cancels,
)
from stabilize.recovery_queue import PendingView, pending_view
from stabilize.recovery_rules import can_start, core_ended_in_failure, has_started

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution
    from stabilize.models.workflow import Workflow
    from stabilize.queue import Queue
    from stabilize.queue.messages import Message

logger = logging.getLogger("stabilize.recovery")


def plan_running_workflow(workflow: Workflow, queue: Queue | PendingView, store: Any | None = None) -> list[Message]:
    """What *workflow* is owed: its stages' messages while it runs, the cancel of what is left once it has ended."""
    pending = pending_view(queue, workflow.id)
    if workflow.status.is_complete:
        return plan_ended_workflow(workflow, pending)
    if workflow.is_canceled:
        return plan_cancel(workflow, pending)
    if workflow.status == WorkflowStatus.PAUSED:
        return []
    if fails_beside_active_stages(workflow, pending):
        return [completion(workflow)]
    if _misses_a_quorum(workflow, pending) and not pending.has_completion(workflow.id):
        return [completion(workflow)]
    by_id = {stage.id: stage for stage in workflow.stages}
    requested = requested_cancels(workflow, store)
    messages: list[Message] = []
    for stage in workflow.stages:
        end = owed_end(workflow, stage, by_id, requested)
        if end is None:
            messages.extend(_plan_stage(workflow, stage, pending, store))
        elif not pending.has_stage_end(stage.id):
            messages.append(end)
    if _has_left_a_join_behind(workflow) and not pending.has_completion(workflow.id):
        messages.append(completion(workflow))
    if not messages and _needs_completion(workflow) and not pending.has_pending_message_for_execution(workflow.id):
        messages.append(completion(workflow))
    return messages


def _plan_stage(workflow: Workflow, stage: StageExecution, pending: PendingView, store: Any | None) -> list[Message]:
    if stage.status == WorkflowStatus.RUNNING:
        return _plan_running_stage(workflow, stage, pending)
    if stage.status == WorkflowStatus.SUSPENDED:
        return _plan_suspended_stage(workflow, stage, pending, store) if store is not None else []
    if stage.status == WorkflowStatus.PAUSED:
        return _plan_paused_stage(workflow, stage, pending)
    starts = _fires_again(workflow, stage, pending) or (
        stage.status == WorkflowStatus.NOT_STARTED
        and (has_started(stage) or can_start(stage, workflow))
        and not is_left_behind(stage, workflow.top_level_stages())
        and not _ends_at_its_gate(workflow, stage, pending)
    )
    if not starts or pending.has_pending_message_for_stage(stage.id):
        return []
    if stage.parent_stage_id is not None and pending.has_pending_message_for_stage(stage.parent_stage_id):
        return []
    return [_start_stage(workflow, stage)]


def _start_stage(workflow: Workflow, stage: StageExecution) -> StartStage:
    return StartStage(execution_type=workflow.type.value, execution_id=workflow.id, stage_id=stage.id)


def _complete_stage(workflow: Workflow, stage: StageExecution) -> CompleteStage:
    return CompleteStage(execution_type=workflow.type.value, execution_id=workflow.id, stage_id=stage.id)


def _fires_again(workflow: Workflow, stage: StageExecution, pending: PendingView) -> bool:
    """Whether a completed multi-merge stage of a workflow that goes on can fire again, or must let others start.

    A queued CompleteWorkflow sees to those without a parent.
    """
    if stage.join_type != JoinType.MULTI_MERGE or not (stage.status.is_complete or is_armed(stage)):
        return False
    if is_failing(workflow.stages) or (stage.parent_stage_id is None and pending.has_completion(workflow.id)):
        return False
    parent = next((s for s in workflow.stages if s.id == stage.parent_stage_id), None)
    if parent is not None and parent.status != WorkflowStatus.RUNNING:
        return False
    return fires_again(stage, by_ref_id(workflow.stages)) or closes(stage, workflow.stages)


def _ends_at_its_gate(workflow: Workflow, stage: StageExecution, pending: PendingView) -> bool:
    """Whether a CompleteWorkflow is queued that ends a failed workflow while *stage* waits for its milestone."""
    if stage.parent_stage_id is not None or not is_gated(stage) or not pending.has_completion(workflow.id):
        return False
    return fails_at_its_gates(workflow.top_level_stages())


def _has_left_a_join_behind(workflow: Workflow) -> bool:
    top = workflow.top_level_stages()
    return not is_failing(top) and any(is_left_behind(stage, top) for stage in top)


def _misses_a_quorum(workflow: Workflow, pending: PendingView) -> bool:
    """Whether a discriminator or an N-of-M join has to fail and no StartStage is queued, or would act, to say so."""
    top = workflow.top_level_stages()
    if is_failing(top):
        return False
    known = by_ref_id(top)
    return any(
        misses_quorum(stage, top)
        and not start_would_act(stage, known)
        and not pending.has_pending_message_for_stage(stage.id)
        for stage in top
    )


def _plan_paused_stage(workflow: Workflow, stage: StageExecution, pending: PendingView) -> list[Message]:
    """A stage that is PAUSED while its workflow runs is owed the ResumeStage of the unpause."""
    if pending.has_pending_message_for_stage(stage.id):
        return []
    return [
        ResumeStage(
            execution_type=workflow.type.value,
            execution_id=workflow.id,
            stage_id=stage.id,
            lift_pause=False,
            expected_version=stage.version,
        )
    ]


def _plan_running_stage(workflow: Workflow, stage: StageExecution, pending: PendingView) -> list[Message]:
    if stage.context.get(CLAIM_MESSAGE):
        if pending.has_pending_message_for_stage(stage.id):
            return []
        return [_start_stage(workflow, stage)]
    before = stage.before_stages()
    if core_ended_in_failure(stage):
        if pending.has_pending_message_for_stage(stage.id) or _go_on(stage.after_stages(), pending):
            return []
        return [_complete_stage(workflow, stage)]
    running = [t for t in stage.tasks if t.status == WorkflowStatus.RUNNING]
    if running:
        return [
            _task_message(workflow, stage, task)
            for task in running
            if not pending.has_pending_message_for_task(task.id)
        ]
    jumping = next((t for t in stage.tasks if t.status == WorkflowStatus.REDIRECT), None)
    if jumping is not None:
        return _plan_jump(workflow, stage, jumping, pending)
    not_started = [t for t in stage.tasks if t.status == WorkflowStatus.NOT_STARTED]
    if not_started and stage.start_time is not None:
        if not all(child.status.is_complete and not is_open(child) for child in before):
            return []
        first = not_started[0]
        if pending.has_pending_message_for_task(first.id) or (before and pending.is_continued(stage.id)):
            return []
        return [
            StartTask(
                execution_type=workflow.type.value,
                execution_id=workflow.id,
                stage_id=stage.id,
                task_id=first.id,
                generation=first.generation,
            )
        ]
    if stage.tasks and all(t.status.is_complete for t in stage.tasks):
        if pending.has_pending_message_for_stage(stage.id) or _go_on(stage.after_stages(), pending):
            return []
        return [_complete_stage(workflow, stage)]
    if pending.has_pending_message_for_stage(stage.id):
        return []
    children = stage.synthetic_stages()
    if _go_on(children, pending):
        return []
    if children and all(child.status.is_complete for child in children):
        return [_complete_stage(workflow, stage)]
    return [_start_stage(workflow, stage)]


def _go_on(children: list[StageExecution], pending: PendingView) -> bool:
    """Whether one of *children* is active or has a message queued. Its end moves the parent on."""
    return any(
        child.status in ACTIVE
        or is_open(child)
        or (not child.status.is_complete and pending.has_pending_message_for_stage(child.id))
        for child in children
    )


def _task_message(workflow: Workflow, stage: StageExecution, task: TaskExecution) -> Message:
    """The CompleteTask of a RUNNING task whose completion is recorded, else its RunTask."""
    recorded = recorded_completion(stage, task)
    if recorded is None:
        return RunTask(
            execution_type=workflow.type.value,
            execution_id=workflow.id,
            stage_id=stage.id,
            task_id=task.id,
            generation=task.generation,
            task_type=task.implementing_class,
        )
    status, original = recorded
    return CompleteTask(
        execution_type=workflow.type.value,
        execution_id=workflow.id,
        stage_id=stage.id,
        task_id=task.id,
        generation=task.generation,
        status=status,
        original_status=original,
        task_start_time=task.start_time,
    )


def _plan_jump(workflow: Workflow, stage: StageExecution, task: TaskExecution, pending: PendingView) -> list[Message]:
    """The jump that *task* requested, from the record on its stage."""
    if pending.has_pending_message_for_stage(stage.id):
        return []
    jump = recorded_jump(stage, task)
    if jump is None:
        logger.error(
            "Stage %s of workflow %s waits for the jump of task %s. Its message is gone, and the stage does not record "
            "the target: a release before 0.42.0 requested the jump. Push JumpToStage with the target, or cancel "
            "the workflow",
            stage.ref_id,
            workflow.id,
            task.name,
        )
        return []
    target, context, outputs = jump
    return [
        JumpToStage(
            execution_type=workflow.type.value,
            execution_id=workflow.id,
            stage_id=stage.id,
            target_stage_ref_id=target,
            jump_context=context,
            jump_outputs=outputs,
            expected_version=stage.version,
        )
    ]


def _plan_suspended_stage(workflow: Workflow, stage: StageExecution, pending: PendingView, store: Any) -> list[Message]:
    """What a suspended stage is owed: the message of its oldest unconsumed signal, else its due wake."""
    if pending.has_pending_message_for_stage(stage.id):
        return []
    read = getattr(store, "pending_signals", None)
    rows = read(workflow.id, stage.ref_id) if callable(read) else []
    if not rows:
        wake = due_wake(stage, workflow.type.value, int(time.time() * 1000))
        return [wake] if wake is not None and not pending.has_wake(stage.id, wake.signal_data[WAKE_ID]) else []
    oldest = rows[0]
    if pending.has_signal(stage.id, oldest["id"]):
        return []
    return [
        SignalStage(
            execution_type=workflow.type.value,
            execution_id=workflow.id,
            stage_id=stage.id,
            signal_name=oldest["signal_name"],
            signal_data=oldest["signal_data"],
            persistent=True,
            user=oldest.get("user", ""),
            signal_row_id=oldest["id"],
        )
    ]


def _needs_completion(workflow: Workflow) -> bool:
    top = workflow.top_level_stages()
    if not top or any(s.status in ACTIVE for s in top):
        return False
    return not any(s.status == WorkflowStatus.NOT_STARTED and can_start(s, workflow) for s in top)
