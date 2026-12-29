"""CompleteWorkflowHandler - handles execution completion.

This handler determines the final execution status based on all
top-level stages and marks the execution as complete.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from stabilize import metrics
from stabilize.dag.concurrency import waits_for_slot
from stabilize.dag.edges import JUMP_BYPASS
from stabilize.dag.held import held_by
from stabilize.dag.milestone import is_failing
from stabilize.dag.passes import REACHED_BEFORE, is_left_behind
from stabilize.dag.quorum import misses_quorum
from stabilize.dag.startable import IN_PROGRESS, by_ref_id, can_go_on, closes, fires_again, start_would_act
from stabilize.dag.withdrawn import ran_beside_its_region
from stabilize.handlers.base import StabilizeHandler
from stabilize.handlers.deferred_choice import fail_member, lost_choices
from stabilize.handlers.never_started import cancel_never_started
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import CONTINUABLE_STATUSES, WorkflowStatus
from stabilize.queue.messages import (
    CancelStage,
    CompleteWorkflow,
    StartStage,
    StartWaitingWorkflows,
)
from stabilize.resilience.circuits import clear_circuits

if TYPE_CHECKING:
    from datetime import timedelta

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue
    from stabilize.resilience.circuits import WorkflowCircuitFactory
    from stabilize.resilience.config import HandlerConfig

logger = logging.getLogger(__name__)

_WITHOUT_FAILURE = frozenset({WorkflowStatus.NOT_STARTED, WorkflowStatus.SUCCEEDED, WorkflowStatus.SKIPPED})


def _why_missed(stage: StageExecution) -> str:
    if stage.join_type == JoinType.DISCRIMINATOR:
        return "Discriminator: no branch is left that can reach it"
    return f"N-of-M join: too few branches are left to reach the threshold of {stage.join_threshold}"


class CompleteWorkflowHandler(StabilizeHandler[CompleteWorkflow]):
    """Handler for CompleteWorkflow messages.

    Execution flow:
    1. Check if execution already complete
    2. Determine final status from top-level stages
    3. Update execution status
    4. Cancel any running stages if failed
    5. Start waiting executions if queue is enabled
    """

    def __init__(
        self,
        queue: Queue,
        repository: WorkflowStore,
        retry_delay: timedelta | None = None,
        handler_config: HandlerConfig | None = None,
        event_recorder: EventRecorder | None = None,
        circuit_factory: WorkflowCircuitFactory | None = None,
    ) -> None:
        super().__init__(queue, repository, retry_delay, handler_config, event_recorder)
        self.circuit_factory = circuit_factory

    @property
    def message_type(self) -> type[CompleteWorkflow]:
        return CompleteWorkflow

    def handle(self, message: CompleteWorkflow) -> None:
        """Handle the CompleteWorkflow message.

        Retries on ConcurrencyError (optimistic lock failure) using
        configurable retry settings.
        """
        self.retry_on_concurrency_error(
            lambda: self._handle_with_retry(message),
            f"completing workflow {message.execution_id}",
        )

    def _handle_with_retry(self, message: CompleteWorkflow) -> None:
        """Inner handle logic to be retried."""

        def on_execution(execution: Workflow) -> None:
            # Check if already complete
            if execution.status.is_complete:
                logger.debug(
                    "Execution %s already complete with status %s",
                    execution.id,
                    execution.status,
                )
                return

            if execution.status == WorkflowStatus.PAUSED and not execution.is_canceled:
                logger.info("Execution %s is PAUSED; completion waits for unpause", execution.id)
                return

            if self._start_left_behind(execution, message):
                return

            lost = [] if execution.is_canceled else lost_choices(execution.top_level_stages())
            for stage in lost:
                fail_member(stage)
            missed = self._end_missed_joins(execution)

            # Determine final status
            status = self._determine_final_status(execution, message)
            if status is None:
                # Not ready to complete - stages still running
                return

            end_time = self.current_time_millis()
            self.set_event_context(execution.id)

            # Collect running stages to cancel if not successful
            running_stages = []
            if status != WorkflowStatus.SUCCEEDED:
                running_stages = [s for s in execution.top_level_stages() if s.status in IN_PROGRESS]

            # Save pipeline_config_id before cleanup
            pipeline_config_id = execution.pipeline_config_id
            keep_waiting_pipelines = execution.keep_waiting_pipelines

            # Atomic: update execution status + cancel stages + start waiting workflows
            with self.repository.transaction(self.queue) as txn:
                if status == WorkflowStatus.CANCELED and execution.is_canceled:
                    cancel_never_started(self, txn, execution, end_time)
                for stage in lost:
                    logger.info("Deferred choice %s failed with its member %s", stage.deferred_choice_group, stage.name)
                    txn.store_stage(stage)
                    self.record_stage_change(stage, WorkflowStatus.SKIPPED)
                for stage in missed:
                    txn.store_stage(stage)
                    self.record_stage_end(stage)

                # Cancel any running stages if not successful
                for stage in running_stages:
                    txn.push_message(
                        CancelStage(
                            execution_type=message.execution_type,
                            execution_id=message.execution_id,
                            stage_id=stage.id,
                        )
                    )

                # Start waiting executions if configured
                if pipeline_config_id and execution.start_time is not None:
                    txn.push_message(
                        StartWaitingWorkflows(
                            pipeline_config_id=pipeline_config_id,
                            purge_queue=not keep_waiting_pipelines,
                        )
                    )

                execution.end_time = end_time
                self.claim_workflow_status(txn, execution, status)
                if message.message_id:
                    txn.mark_message_processed(
                        message_id=message.message_id,
                        handler_type="CompleteWorkflow",
                        execution_id=message.execution_id,
                    )
                self.record_workflow_end(execution, status)

            if execution.start_time is not None:
                metrics.histogram(
                    "workflow_duration_seconds",
                    (end_time - execution.start_time) / 1000.0,
                    application=execution.application,
                    status=status.name,
                )
            logger.info("Execution %s completed with status %s", execution.id, status)
            self._clear_circuits(execution)

            # Clean up memory references after workflow completes
            # This breaks circular references to help garbage collection
            execution.cleanup()

        self.with_execution(message, on_execution, self.repository.retrieve_to_complete)

    def _clear_circuits(self, execution: Workflow) -> None:
        """Drop the circuit breakers of a completed workflow, stored ones included.

        A breaker is stored from its first failure on. The task that failed has a failure status, or a
        jump or a restart has reset it and raised its generation.
        """
        if self.circuit_factory is None:
            return
        failed = {
            task.implementing_class
            for stage in execution.stages
            for task in stage.tasks
            if task.generation or task.status not in _WITHOUT_FAILURE
        }
        try:
            clear_circuits(self.circuit_factory, execution.id, failed, execution.tenant)
        except Exception:
            logger.warning("The circuit breaker state of workflow %s was not deleted", execution.id, exc_info=True)

    def _determine_final_status(
        self,
        execution: Workflow,
        message: CompleteWorkflow,
    ) -> WorkflowStatus | None:
        """Determine the final execution status.

        Returns None if execution is not ready to complete.
        """
        stages = execution.top_level_stages()
        statuses = [s.status for s in stages]

        known = by_ref_id(stages)
        due = [s for s in stages if fires_again(s, known)]
        closing = [s for s in stages if closes(s, stages)]

        # All succeeded/skipped/failed_continue -> SUCCEEDED
        if all(s in CONTINUABLE_STATUSES for s in statuses):
            if not due and not closing:
                return WorkflowStatus.SUCCEEDED
            if execution.is_canceled:
                return WorkflowStatus.CANCELED

        # Any TERMINAL -> TERMINAL
        if WorkflowStatus.TERMINAL in statuses:
            return WorkflowStatus.TERMINAL

        if (due or closing) and not execution.is_canceled:
            self._fire_again([*due, *closing], message)
            return None

        goes_on = can_go_on(stages)
        withdrawn = not execution.is_canceled and not goes_on and ran_beside_its_region(stages)
        if WorkflowStatus.STOPPED in statuses and not goes_on:
            if self._should_override_success(execution):
                return WorkflowStatus.TERMINAL
            cut_short = execution.is_canceled and (due or WorkflowStatus.NOT_STARTED in statuses)
            if cut_short or (WorkflowStatus.CANCELED in statuses and not withdrawn):
                return WorkflowStatus.CANCELED
            return WorkflowStatus.SUCCEEDED

        active = [s for s in stages if s.status in IN_PROGRESS]
        held = held_by({s.ref_id for s in stages if s.status.is_halt}, stages)
        waiting = [s for s in stages if waits_for_slot(s) and s.ref_id not in held]
        if (active or waiting) and not execution.is_canceled:
            return None

        sibling_can_run = not execution.is_canceled and goes_on
        if (WorkflowStatus.CANCELED in statuses and not sibling_can_run) or (waiting and not active):
            if self._should_override_success(execution):
                return WorkflowStatus.TERMINAL
            return WorkflowStatus.SUCCEEDED if withdrawn else WorkflowStatus.CANCELED

        if active:
            logger.debug(
                "CompleteWorkflow for %s: %d stage(s) still active; their completion re-evaluates the workflow",
                execution.id,
                len(active),
            )
            return None

        retry_count = getattr(message, "retry_count", 0) or 0
        max_retries = self.handler_config.max_stage_wait_retries

        if retry_count >= max_retries:
            logger.error(
                "CompleteWorkflow for %s exceeded max retries (%d). Stages stuck in statuses: %s. Marking as TERMINAL.",
                execution.id,
                max_retries,
                statuses,
            )
            return WorkflowStatus.TERMINAL

        # Re-queue with incremented retry count
        logger.debug(
            "Re-queuing CompleteWorkflow for %s (retry %d/%d) - stages not complete. Statuses: %s",
            execution.id,
            retry_count + 1,
            max_retries,
            statuses,
        )
        # Create new message with incremented retry count
        new_message = CompleteWorkflow(
            execution_type=message.execution_type,
            execution_id=message.execution_id,
            retry_count=retry_count + 1,
        )
        self.push_marked(message, "CompleteWorkflow", (new_message, self.retry_delay))
        return None

    def _end_missed_joins(self, execution: Workflow) -> list[StageExecution]:
        """End each discriminator and N-of-M join that too few branches can reach as TERMINAL."""
        stages = execution.top_level_stages()
        if execution.is_canceled or is_failing(stages):
            return []
        missed = [stage for stage in stages if misses_quorum(stage, stages)]
        for stage in missed:
            reason = _why_missed(stage)
            logger.warning("%s ends TERMINAL. %s", stage.name, reason)
            self.set_stage_status(stage, WorkflowStatus.TERMINAL)
            stage.end_time = self.current_time_millis()
            stage.context["exception"] = {"details": {"error": reason}}
        return missed

    def _start_left_behind(self, execution: Workflow, message: CompleteWorkflow) -> bool:
        """Start each join that a jump has reset and that no branch can reach again, on those that reached it before."""
        stages = execution.top_level_stages()
        if execution.is_canceled or is_failing(stages):
            return False
        left = [stage for stage in stages if is_left_behind(stage, stages)]
        if not left:
            return False
        known = by_ref_id(stages)
        with self.repository.transaction(self.queue) as txn:
            for stage in left:
                logger.info("No branch can reach %s again after the jump; it starts on the earlier ones", stage.name)
                stage.context.pop(REACHED_BEFORE)
                if not start_would_act(stage, known):
                    stage.context[JUMP_BYPASS] = True
                txn.store_stage(stage)
                txn.push_message(
                    StartStage(
                        execution_type=message.execution_type, execution_id=message.execution_id, stage_id=stage.id
                    )
                )
            self.mark_in(txn, message, "CompleteWorkflow")
        return True

    def _fire_again(self, due: list[StageExecution], message: CompleteWorkflow) -> None:
        """Send StartStage to each multi-merge stage that can fire again, or whose followers are due."""
        starts = [
            StartStage(execution_type=message.execution_type, execution_id=message.execution_id, stage_id=stage.id)
            for stage in due
        ]
        self.push_marked(message, "CompleteWorkflow", *starts)

    def _should_override_success(self, execution: Workflow) -> bool:
        """Check if success should be overridden to failure."""
        for stage in execution.stages:
            if stage.status == WorkflowStatus.STOPPED and stage.context.get("completeOtherBranchesThenFail"):
                return True
        return False
