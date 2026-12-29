"""The ends that recovery owes: a stage that was to be canceled or skipped, and a workflow that was to end."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.dag.readiness import PRUNED
from stabilize.handlers.deferred_choice import settles_on_complete
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import CancelStage, CancelWorkflow, CompleteWorkflow, SkipStage

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow
    from stabilize.queue.messages import Message
    from stabilize.recovery_queue import PendingView

ACTIVE = frozenset({WorkflowStatus.RUNNING, WorkflowStatus.PAUSED, WorkflowStatus.SUSPENDED, WorkflowStatus.BUFFERED})
_WINNING = frozenset({WorkflowStatus.SUCCEEDED, WorkflowStatus.FAILED_CONTINUE})
_CANCELS_THE_REST = frozenset({WorkflowStatus.TERMINAL, WorkflowStatus.CANCELED})


def plan_cancel(workflow: Workflow, pending: PendingView) -> list[Message]:
    """What a canceled workflow that has not ended is owed when no message that ends it is queued."""
    if pending.has_ending(workflow.id):
        return []
    return [
        CancelWorkflow(
            execution_type=workflow.type.value,
            execution_id=workflow.id,
            user=workflow.canceled_by or "",
            reason=workflow.cancellation_reason or "",
        )
    ]


def plan_ended_workflow(workflow: Workflow, pending: PendingView) -> list[Message]:
    """One CancelStage for each stage that is still active in a workflow that has ended."""
    by_id = {stage.id: stage for stage in workflow.stages}
    rest_is_canceled = workflow.status in _CANCELS_THE_REST
    messages: list[Message] = []
    for stage in workflow.stages:
        if stage.status not in ACTIVE or pending.has_stage_end(stage.id):
            continue
        parent = by_id.get(stage.parent_stage_id or "")
        if rest_is_canceled if parent is None else parent.status.is_complete:
            messages.append(_cancel(workflow, stage))
    return messages


def requested_cancels(workflow: Workflow, store: Any) -> Collection[str]:
    """Ids of the stages of *workflow* that a region cancel named and no handler has canceled."""
    if not any(stage.cancel_region and not stage.status.is_complete for stage in workflow.stages):
        return ()
    read = getattr(store, "cancel_requests", None)
    found = read([workflow.id]) if callable(read) else ()
    return found if isinstance(found, (set, frozenset)) else ()


def owed_end(
    workflow: Workflow, stage: StageExecution, by_id: Mapping[str, StageExecution], requested: Collection[str]
) -> Message | None:
    """The message that ends *stage* when its parent has ended, its cancel was requested or its choice is lost."""
    if stage.status.is_complete:
        return None
    parent = by_id.get(stage.parent_stage_id or "")
    if parent is not None and parent.status.is_complete:
        if stage.status not in ACTIVE and parent.status != WorkflowStatus.CANCELED:
            return None
        if parent.status == WorkflowStatus.SKIPPED and parent.context.get(PRUNED):
            return _prune(workflow, stage)
        return _cancel(workflow, stage)
    if stage.id in requested:
        return _cancel(workflow, stage)
    return _prune(workflow, stage) if _lost_its_choice(workflow, stage) else None


def fails_beside_active_stages(workflow: Workflow, pending: PendingView) -> bool:
    """True when a stage failed while others were active, those still are, and no message ends the workflow.

    A stage that an operator restarted started after the failure, so it does not count.
    """
    top = workflow.top_level_stages()
    failed = [s for s in top if s.status == WorkflowStatus.TERMINAL and s.end_time is not None]
    if not failed or pending.has_completion(workflow.id):
        return False
    if any(pending.has_pending_message_for_stage(s.id) for s in failed):
        return False
    failed_at = [s.end_time for s in failed if s.end_time is not None]
    last = max(failed_at)
    return any(
        s.status in ACTIVE and s.start_time is not None and s.start_time <= last and not pending.has_stage_end(s.id)
        for s in top
    )


def completion(workflow: Workflow) -> CompleteWorkflow:
    return CompleteWorkflow(execution_type=workflow.type.value, execution_id=workflow.id)


def _lost_its_choice(workflow: Workflow, stage: StageExecution) -> bool:
    """Whether another member of a choice that settles on completion won while *stage* was open."""
    if not settles_on_complete(stage):
        return False
    won_at = [
        other.end_time or 0
        for other in workflow.stages
        if other.id != stage.id
        and other.parent_stage_id is None
        and other.deferred_choice_group == stage.deferred_choice_group
        and other.status in _WINNING
    ]
    if not won_at:
        return False
    if stage.start_time is not None:
        return stage.start_time <= max(won_at)
    return (
        stage.status == WorkflowStatus.NOT_STARTED
        and bool(stage.tasks)
        and not any(task.generation for task in stage.tasks)
    )


def _cancel(workflow: Workflow, stage: StageExecution) -> CancelStage:
    return CancelStage(
        execution_type=workflow.type.value,
        execution_id=workflow.id,
        stage_id=stage.id,
        expected_version=stage.version,
    )


def _prune(workflow: Workflow, stage: StageExecution) -> SkipStage:
    return SkipStage(
        execution_type=workflow.type.value,
        execution_id=workflow.id,
        stage_id=stage.id,
        pruned=True,
        expected_version=stage.version,
    )
