"""Helpers CompleteStageHandler uses around a stage's completion."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from stabilize.handlers.base import StabilizeHandler
from stabilize.handlers.complete_stage.planner import CompleteStagePlannerMixin
from stabilize.handlers.complete_stage.split_logic import CompleteStagesSplitMixin
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import CompleteStage, CompleteWorkflow

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.tasks.registry import TaskRegistry

logger = logging.getLogger("stabilize.handlers.complete_stage.handler")


class CompleteStageSupport(
    CompleteStagesSplitMixin,
    CompleteStagePlannerMixin,
    StabilizeHandler[CompleteStage],
):
    """Cleanup, completion events and late messages for CompleteStageHandler."""

    task_registry: TaskRegistry | None

    def _invoke_task_cleanup(self, stage: StageExecution) -> None:
        """Invoke on_cleanup() on all task implementations in the stage.

        Called when a stage reaches a terminal state (SUCCEEDED, FAILED,
        TERMINAL, CANCELED, SKIPPED, etc.) to allow tasks to release
        resources such as containers, connections, or temporary files.

        Errors in cleanup are logged but never propagate — cleanup must
        not prevent stage/workflow completion.
        """
        if self.task_registry is None:
            return

        for task_model in stage.tasks:
            try:
                task_impl = self.task_registry.get_by_class(task_model.implementing_class)
                task_impl.on_cleanup(stage)
            except Exception as e:
                logger.warning(
                    "Error in on_cleanup for task %s (type=%s) in stage %s: %s",
                    task_model.name,
                    task_model.implementing_class,
                    stage.name,
                    e,
                )

    def _skip_siblings_behind(self, stage: StageExecution) -> list[StageExecution]:
        """Mark the children of the same parent that wait for *stage* SKIPPED; the caller stores them."""
        siblings = self.repository.get_synthetic_stages(stage.execution.id, stage.parent_stage_id or "")
        behind: list[StageExecution] = []
        ended = {stage.ref_id}
        found = True
        while found:
            found = False
            for sibling in siblings:
                if sibling.ref_id in ended or sibling.status != WorkflowStatus.NOT_STARTED:
                    continue
                if sibling.requisite_stage_ref_ids & ended:
                    sibling.execution = stage.execution
                    self.set_stage_status(sibling, WorkflowStatus.SKIPPED)
                    sibling.end_time = self.current_time_millis()
                    ended.add(sibling.ref_id)
                    behind.append(sibling)
                    found = True
        return behind

    def _handle_not_running(self, stage: StageExecution, message: CompleteStage) -> None:
        """A CompleteStage for a stage that is not RUNNING: a stale message, or a halted stage's redelivery.

        A stage reset to NOT_STARTED (a jump_to retry loop) ignores it. A stage
        already halted (e.g. marked TERMINAL by JumpToStage) still drives its
        workflow's (or parent's) completion.
        """
        logger.debug("CompleteStage for %s with status %s", stage.name, stage.status)
        with self.repository.transaction(self.queue) as txn:
            if message.message_id:
                txn.mark_message_processed(
                    message_id=message.message_id,
                    handler_type="CompleteStage",
                    execution_id=message.execution_id,
                )
            if stage.status == WorkflowStatus.NOT_STARTED or not stage.status.is_halt:
                return
            if stage.synthetic_stage_owner is None or stage.parent_stage_id is None:
                execution = stage.execution
                txn.push_message(CompleteWorkflow(execution_type=execution.type.value, execution_id=execution.id))
            else:
                txn.push_message(
                    CompleteStage(
                        execution_type=message.execution_type,
                        execution_id=message.execution_id,
                        stage_id=stage.parent_stage_id,
                    )
                )
