"""ContinueParentStageHandler - handles synthetic stage completion notification.

This handler is invoked when a synthetic stage (before/after stage) completes
and the parent stage needs to be notified to continue processing.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from stabilize.dag.multi_merge import is_open
from stabilize.dag.startable import by_ref_id, fires_again
from stabilize.handlers.base import StabilizeHandler
from stabilize.handlers.live_children import cancel_messages
from stabilize.models.stage import SyntheticStageOwner
from stabilize.models.status import CONTINUABLE_STATUSES, HALT_STATUSES, WorkflowStatus
from stabilize.persistence.transaction import TransactionHelper
from stabilize.queue.messages import (
    CompleteStage,
    CompleteWorkflow,
    ContinueParentStage,
    StartStage,
    StartTask,
)

if TYPE_CHECKING:
    from datetime import timedelta

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue
    from stabilize.resilience.config import HandlerConfig

logger = logging.getLogger(__name__)

_ACTIVE = frozenset({WorkflowStatus.RUNNING, WorkflowStatus.PAUSED, WorkflowStatus.SUSPENDED, WorkflowStatus.BUFFERED})


def _unsettled(children: list[StageExecution]) -> bool:
    """Whether a child is active, or is a multi-merge stage that can still fire."""
    known = by_ref_id(children)
    return any(child.status in _ACTIVE or is_open(child) or fires_again(child, known) for child in children)


class ContinueParentStageHandler(StabilizeHandler[ContinueParentStage]):
    """Handler for ContinueParentStage messages.

    Execution flow based on phase:

    For STAGE_BEFORE phase:
    1. Check if all before-stages are complete
    2. If complete: start the parent's first task
    3. If not: wait (another ContinueParentStage will be sent)

    For STAGE_AFTER phase:
    1. Check if all after-stages are complete
    2. If complete: push CompleteStage for parent
    3. If not: wait (another ContinueParentStage will be sent)
    """

    def __init__(
        self,
        queue: Queue,
        repository: WorkflowStore,
        retry_delay: timedelta | None = None,
        handler_config: HandlerConfig | None = None,
        event_recorder: EventRecorder | None = None,
    ) -> None:
        super().__init__(queue, repository, retry_delay, handler_config, event_recorder=event_recorder)
        self.txn_helper = TransactionHelper(repository, queue, self.handler_config)

    @property
    def message_type(self) -> type[ContinueParentStage]:
        return ContinueParentStage

    def handle(self, message: ContinueParentStage) -> None:
        """Handle the ContinueParentStage message.

        Retries on ConcurrencyError (optimistic lock failure) using
        configurable retry settings.
        """
        self.retry_on_concurrency_error(
            lambda: self._handle_with_retry(message),
            f"continuing parent stage {message.stage_id}",
        )

    def _handle_with_retry(self, message: ContinueParentStage) -> None:
        """Inner handle logic to be retried."""

        def on_stage(stage: StageExecution) -> None:
            phase = message.phase

            if phase == SyntheticStageOwner.STAGE_BEFORE:
                self._handle_before_phase(stage, message)
            elif phase == SyntheticStageOwner.STAGE_AFTER:
                self._handle_after_phase(stage, message)

        self.with_stage(message, on_stage)

    def _parent_not_running(self, stage: StageExecution, message: ContinueParentStage) -> None:
        """A ContinueParentStage for a parent that already completed: acknowledge it, and propagate a halt."""
        logger.debug("ContinueParentStage for %s with status %s", stage.name, stage.status)
        with self.repository.transaction(self.queue) as txn:
            self.mark_in(txn, message, "ContinueParentStage")
            if not stage.status.is_halt:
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

    def _handle_before_phase(
        self,
        stage: StageExecution,
        message: ContinueParentStage,
    ) -> None:
        """Handle completion of before-stages."""
        if stage.status != WorkflowStatus.RUNNING:
            self._parent_not_running(stage, message)
            return
        # Get all before-stages for this parent
        before_stages = stage.before_stages()

        # Check if all before-stages are complete with continuable status
        all_complete = all(s.status in CONTINUABLE_STATUSES for s in before_stages)

        # Check if any failed with a halt status (TERMINAL, CANCELED, STOPPED)
        any_failed = any(s.status in HALT_STATUSES for s in before_stages)

        if any_failed:
            logger.warning("Before-stage failed for parent %s (%s)", stage.name, stage.id)
            self._complete_parent(stage, message)
            return

        if _unsettled(before_stages):
            logger.debug("ContinueParentStage for %s: a before-stage is still active", stage.name)
            return

        if not all_complete:
            retry_count = message.retry_count or 0
            max_retries = self.handler_config.max_stage_wait_retries

            if retry_count >= max_retries:
                logger.error(
                    "ContinueParentStage for %s (%s) exceeded max retries (%d). "
                    "Before-stages may be stuck. Marking parent as TERMINAL.",
                    stage.name,
                    stage.id,
                    max_retries,
                )
                self._end_parent(stage, message, "Exceeded max retries waiting for before-stages")
                return

            # Re-queue with incremented retry count
            logger.debug(
                "Re-queuing ContinueParentStage for %s (%s) (retry %d/%d) - before-stages not complete",
                stage.name,
                stage.id,
                retry_count + 1,
                max_retries,
            )
            new_message = ContinueParentStage(
                execution_type=message.execution_type,
                execution_id=message.execution_id,
                stage_id=message.stage_id,
                phase=message.phase,
                retry_count=retry_count + 1,
            )
            self.push_marked(message, "ContinueParentStage", (new_message, self.retry_delay))
            return

        # All before-stages complete - start parent's first task
        logger.debug(
            "All before-stages complete for %s (%s), starting tasks",
            stage.name,
            stage.id,
        )

        # Use atomic transaction for message queuing
        first_task = stage.first_task()
        if first_task:
            self.txn_helper.execute_atomic(
                source_message=message,
                messages_to_push=[
                    (
                        StartTask(
                            execution_type=message.execution_type,
                            execution_id=message.execution_id,
                            stage_id=stage.id,
                            task_id=first_task.id,
                            generation=first_task.generation,
                        ),
                        None,
                    )
                ],
                handler_name="ContinueParentStage",
            )
        else:
            # No tasks - check for after-stages or complete
            after_stages = stage.first_after_stages()
            if after_stages:
                # Only push StartStage for after-stages that are NOT_STARTED to prevent duplicates
                not_started_after = [s for s in after_stages if s.status == WorkflowStatus.NOT_STARTED]
                if not_started_after:
                    messages_to_push = [
                        (
                            StartStage(
                                execution_type=message.execution_type,
                                execution_id=message.execution_id,
                                stage_id=after.id,
                            ),
                            None,
                        )
                        for after in not_started_after
                    ]
                    self.txn_helper.execute_atomic(
                        source_message=message,
                        messages_to_push=messages_to_push,
                        handler_name="ContinueParentStage",
                    )
                else:
                    # All after-stages already started/running/complete - waiting for them to finish
                    logger.debug(
                        "After-stages for stage %s exist but none are NOT_STARTED - "
                        "waiting for existing after-stages to complete: %s",
                        stage.id,
                        [(s.id, s.status.name) for s in after_stages],
                    )
            else:
                # No tasks, no after-stages - complete stage
                self._complete_parent(stage, message)

    def _handle_after_phase(
        self,
        stage: StageExecution,
        message: ContinueParentStage,
    ) -> None:
        """Handle completion of after-stages."""
        if stage.status != WorkflowStatus.RUNNING:
            self._parent_not_running(stage, message)
            return
        # Get all after-stages for this parent
        after_stages = stage.after_stages()

        # Check if all after-stages are complete with continuable status
        all_complete = all(s.status in CONTINUABLE_STATUSES for s in after_stages)

        # Check if any failed with a halt status (TERMINAL, CANCELED, STOPPED)
        any_failed = any(s.status in HALT_STATUSES for s in after_stages)

        if any_failed:
            logger.warning("After-stage failed for parent %s (%s)", stage.name, stage.id)
            self._complete_parent(stage, message)
            return

        if _unsettled(after_stages):
            logger.debug("ContinueParentStage for %s: a after-stage is still active", stage.name)
            return

        if not all_complete:
            retry_count = message.retry_count or 0
            max_retries = self.handler_config.max_stage_wait_retries

            if retry_count >= max_retries:
                logger.error(
                    "ContinueParentStage for %s (%s) exceeded max retries (%d). "
                    "After-stages may be stuck. Marking parent as TERMINAL.",
                    stage.name,
                    stage.id,
                    max_retries,
                )
                self._end_parent(stage, message, "Exceeded max retries waiting for after-stages")
                return

            # Re-queue with incremented retry count
            logger.debug(
                "Re-queuing ContinueParentStage for %s (%s) (retry %d/%d) - after-stages not complete",
                stage.name,
                stage.id,
                retry_count + 1,
                max_retries,
            )
            new_message = ContinueParentStage(
                execution_type=message.execution_type,
                execution_id=message.execution_id,
                stage_id=message.stage_id,
                phase=message.phase,
                retry_count=retry_count + 1,
            )
            self.push_marked(message, "ContinueParentStage", (new_message, self.retry_delay))
            return

        # All after-stages complete successfully - complete the parent stage
        logger.debug(
            "All after-stages complete for %s (%s), completing parent",
            stage.name,
            stage.id,
        )

        self._complete_parent(stage, message)

    def _complete_parent(self, stage: StageExecution, message: ContinueParentStage) -> None:
        """Push CompleteStage for the parent, which decides its status from its children and tasks."""
        self.txn_helper.execute_atomic(
            source_message=message,
            messages_to_push=[(self._complete_message(stage, message), None)],
            handler_name="ContinueParentStage",
        )

    def _end_parent(self, stage: StageExecution, message: ContinueParentStage, reason: str) -> None:
        """End a parent whose children never finished as TERMINAL, and cancel the children that are left."""
        self.set_stage_status(stage, WorkflowStatus.TERMINAL)
        stage.end_time = self.current_time_millis()
        stage.context["exception"] = {"details": {"error": reason}}
        cancels = [(cancel, None) for cancel in cancel_messages(stage, message)]
        self.txn_helper.execute_atomic(
            stage=stage,
            source_message=message,
            messages_to_push=[*cancels, (self._complete_message(stage, message), None)],
            handler_name="ContinueParentStage",
            during_txn=lambda: self.record_stage_end(stage),
        )

    def _complete_message(self, stage: StageExecution, message: ContinueParentStage) -> CompleteStage:
        return CompleteStage(
            execution_type=message.execution_type,
            execution_id=message.execution_id,
            stage_id=stage.id,
        )
