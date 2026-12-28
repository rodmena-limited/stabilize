"""StartStageHandler - handles stage startup.

This is one of the most critical handlers in the execution engine.
It checks if upstream stages are complete, plans the stage's tasks
and synthetic stages, and starts execution.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from stabilize.dag.concurrency import waits_for_slot
from stabilize.dag.edges import JUMP_BYPASS
from stabilize.dag.multi_merge import is_armed, is_open
from stabilize.dag.passes import is_left_behind
from stabilize.dag.quorum import misses_quorum
from stabilize.dag.readiness import PRUNED, PredicatePhase, evaluate_readiness
from stabilize.dag.startable import IN_PROGRESS, closes, is_dead_end
from stabilize.errors import ConcurrencyError, is_store_unavailable, is_transient
from stabilize.errors.delivery import DuplicateDeliveryError
from stabilize.handlers.multi_merge import closing_merges, disarm
from stabilize.handlers.start_stage.slots import leave_slot_queue
from stabilize.handlers.start_stage.starting import StartStageStarting
from stabilize.models.stage import JoinType
from stabilize.models.stage.stage import CLAIM_MESSAGE, PLANNING_FAILED
from stabilize.models.status import ACTIVE_STATUSES, WorkflowStatus
from stabilize.persistence.tenancy import TenancyModeChanged, TenantContextError, TenantMismatchError
from stabilize.queue.messages import (
    CompleteStage,
    CompleteWorkflow,
    SkipStage,
    StartStage,
)

if TYPE_CHECKING:
    from datetime import timedelta

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue
    from stabilize.resilience.config import HandlerConfig
    from stabilize.tasks.registry import TaskRegistry

logger = logging.getLogger(__name__)


class StartStageHandler(StartStageStarting):
    """Handler for StartStage messages.

    Execution flow:
    1. Check if any upstream stages failed -> CompleteWorkflow
    2. Check if all upstream stages complete
       - If not: Re-queue with retry delay
       - If yes: Continue to step 3
    3. Check if stage should be skipped -> SkipStage
    4. Check if start time expired -> SkipStage
    5. Plan the stage (build tasks and before stages)
    6. Start the stage:
       - If has before stages: StartStage for each
       - Else if has tasks: StartTask for first task
       - Else: CompleteStage
    """

    def __init__(
        self,
        queue: Queue,
        repository: WorkflowStore,
        retry_delay: timedelta | None = None,
        handler_config: HandlerConfig | None = None,
        event_recorder: EventRecorder | None = None,
        task_registry: TaskRegistry | None = None,
    ) -> None:
        super().__init__(queue, repository, retry_delay, handler_config, event_recorder)
        self.task_registry = task_registry

    @property
    def message_type(self) -> type[StartStage]:
        return StartStage

    def handle(self, message: StartStage) -> None:
        """Handle the StartStage message; a version conflict on the stage row runs it again from a new read."""
        self.retry_on_concurrency_error(
            lambda: self._handle_with_retry(message),
            f"starting stage {message.stage_id}",
        )

    def _handle_with_retry(self, message: StartStage) -> None:
        def on_stage(stage: StageExecution) -> None:
            try:
                if stage.status != WorkflowStatus.NOT_STARTED:
                    self._start_if_ready(stage, message)
                    return

                upstream_stages = self._upstreams_of(stage)
                jump_bypass = bool(stage.context.get(JUMP_BYPASS))

                # Evaluate readiness using pure function
                readiness = evaluate_readiness(stage, upstream_stages, jump_bypass=jump_bypass)
                if readiness.phase != PredicatePhase.READY and waits_for_slot(stage):
                    with self.repository.transaction(self.queue) as txn:
                        leave_slot_queue(txn, stage)
                if stage.execution.status.is_complete:
                    self._start_if_ready(stage, message)
                    return
                if readiness.phase != PredicatePhase.READY and self._keeps_its_last_run(stage, message):
                    return

                # Handle readiness result based on phase
                if readiness.phase == PredicatePhase.READY:
                    logger.debug(
                        "Stage %s (%s) is ready: %s",
                        stage.name,
                        stage.id,
                        readiness.reason,
                    )
                    self._start_if_ready(stage, message)
                    return

                if readiness.phase == PredicatePhase.PRUNE:
                    logger.info(
                        "Pruning stage %s (%s): %s",
                        stage.name,
                        stage.id,
                        readiness.reason,
                    )
                    with self.repository.transaction(self.queue) as txn:
                        stage.context[PRUNED] = True
                        txn.store_stage(stage)
                        self.mark_in(txn, message, "StartStage")
                        # SkipStage performs the SKIPPED transition, records the
                        # event, and fans out to this stage's own children, which
                        # then evaluate their own edges and prune in turn.
                        txn.push_message(
                            SkipStage(
                                execution_type=message.execution_type,
                                execution_id=message.execution_id,
                                stage_id=stage.id,
                            )
                        )
                    return

                if readiness.phase == PredicatePhase.SKIP:
                    logger.warning(
                        "Upstream stage failed for %s (%s): %s",
                        stage.name,
                        stage.id,
                        readiness.reason,
                    )
                    if not readiness.failed_upstream_ids:
                        self._end_unstartable(stage, message, readiness.reason)
                        return
                    self.push_marked(
                        message,
                        "StartStage",
                        CompleteWorkflow(
                            execution_type=message.execution_type,
                            execution_id=message.execution_id,
                        ),
                    )
                    return

                # NOT_READY or UNDEFINED - need to wait or retry
                # Check if any upstream stage is active (RUNNING, NOT_STARTED, etc.)
                # If so, we can safely stop polling because the upstream stage
                # will trigger a new StartStage message when it completes.
                if readiness.active_upstream_ids:
                    any_active = False
                    for upstream in upstream_stages:
                        if upstream.status in ACTIVE_STATUSES or is_open(upstream):
                            any_active = True
                            logger.debug(
                                "Stage %s (%s) waiting for active upstream stage %s (%s)",
                                stage.name,
                                stage.id,
                                upstream.name,
                                upstream.status,
                            )
                            break

                    if any_active:
                        # Stop polling - wait for upstream trigger
                        self._end_at_a_dead_end(stage, upstream_stages, message)
                        return

                # Upstream not complete and not active (stuck?) - check retry count before re-queuing
                retry_count = getattr(message, "retry_count", 0) or 0
                max_retries = self.handler_config.max_stage_wait_retries

                if retry_count >= max_retries:
                    logger.error(
                        "StartStage for %s (%s) exceeded max retries (%d). "
                        "Upstream stages may be stuck. Marking as TERMINAL.",
                        stage.name,
                        stage.id,
                        max_retries,
                    )
                    self._end_unstartable(stage, message, "Exceeded max retries waiting for upstream stages")
                    return

                logger.debug(
                    "Re-queuing %s (%s) (retry %d/%d) - %s",
                    stage.name,
                    stage.id,
                    retry_count + 1,
                    max_retries,
                    readiness.reason,
                )
                # Create new message with incremented retry count
                new_message = StartStage(
                    execution_type=message.execution_type,
                    execution_id=message.execution_id,
                    stage_id=message.stage_id,
                    retry_count=retry_count + 1,
                )
                self.push_marked(message, "StartStage", (new_message, self.retry_delay))

            except (
                ConcurrencyError,
                TenancyModeChanged,
                TenantMismatchError,
                TenantContextError,
                DuplicateDeliveryError,
            ):
                raise
            except Exception as e:
                if is_transient(e) or is_store_unavailable(e):
                    raise

                logger.exception("Error starting stage %s (%s)", stage.name, stage.id)
                error = str(e)
                self.retry_on_concurrency_error(
                    lambda: self._record_start_failure(message, error),
                    f"marking stage {stage.id} error",
                )

        def load(stage_id: str) -> StageExecution | None:
            return self.repository.retrieve_to_start(stage_id, message.execution_id)

        self.with_stage(message, on_stage, load)

    def _upstreams_of(self, stage: StageExecution) -> list[StageExecution]:
        """The upstream stages read with *stage*; a store that did not read them all is asked for them."""
        read = stage.upstream_stages()
        if {upstream.ref_id for upstream in read} == set(stage.requisite_stage_ref_ids):
            return read
        return self.repository.get_upstream_stages(stage.execution.id, stage.ref_id)

    def _keeps_its_last_run(self, stage: StageExecution, message: StartStage) -> bool:
        """End a multi-merge stage that waits for its next run with the result of its last, once no run can come."""
        if not is_armed(stage):
            return False
        stages = self.repository.retrieve(stage.execution.id).stages
        if not any(one.id == stage.id and closes(one, stages) for one in stages):
            return False
        with self.repository.transaction(self.queue) as txn:
            disarm(self, txn, stage)
            self.mark_in(txn, message, "StartStage")
        return True

    def _end_at_a_dead_end(self, stage: StageExecution, upstreams: list[StageExecution], message: StartStage) -> None:
        """Drive what *stage* waits for when no other message will.

        That is the end of the workflow when *stage* waits behind a halted stage and no other stage can run, or
        when it is an N-of-M join that too few branches can reach, or a join that a jump has reset and that no
        branch can reach again. It is a StartStage for a multi-merge stage before it that no upstream can start
        again.
        """
        closing = closing_merges(self.repository, message.execution_id, upstreams)
        if closing:
            self.push_marked(message, "StartStage", *closing)
            return
        if stage.parent_stage_id is not None:
            return
        is_quorum = stage.join_type == JoinType.N_OF_M
        if not is_quorum and any(upstream.status in IN_PROGRESS for upstream in upstreams):
            return
        workflow = self.repository.retrieve_to_complete(message.execution_id)
        if workflow is None:
            return
        top = workflow.top_level_stages()
        decided = any(one.id == stage.id and (misses_quorum(one, top) or is_left_behind(one, top)) for one in top)
        if not decided and not is_dead_end(stage.ref_id, top):
            return
        logger.info("Stage %s (%s) waits for a stage that cannot start any more", stage.name, stage.id)
        self.push_marked(
            message,
            "StartStage",
            CompleteWorkflow(execution_type=message.execution_type, execution_id=message.execution_id),
        )

    def _end_unstartable(self, stage: StageExecution, message: StartStage, reason: str) -> None:
        """End a stage that no upstream can start any more, and drive what follows it."""
        self.set_stage_status(stage, WorkflowStatus.TERMINAL)
        stage.end_time = self.current_time_millis()
        stage.context["exception"] = {"details": {"error": reason}}
        with self.repository.transaction(self.queue) as txn:
            txn.store_stage(stage)
            self.record_stage_end(stage)
            self.mark_in(txn, message, "StartStage")
            txn.push_message(self._complete_stage(message))

    def _record_start_failure(self, message: StartStage, error: str) -> None:
        """Record on the stage that its start failed, unless another message has started it."""
        stage = self.repository.retrieve_stage(message.stage_id)
        if not self._owns_start(stage, message):
            self.push_marked(message, "StartStage")
            return
        if stage.status == WorkflowStatus.NOT_STARTED:
            stage.start_time = self.current_time_millis()
            self.set_stage_status(stage, WorkflowStatus.RUNNING)
            stage.context.pop(JUMP_BYPASS, None)
        stage.context["exception"] = {"details": {"error": error}}
        stage.context[PLANNING_FAILED] = True
        stage.context.pop(CLAIM_MESSAGE, None)
        with self.repository.transaction(self.queue) as txn:
            txn.store_stage(stage)
            self.mark_in(txn, message, "StartStage")
            txn.push_message(self._complete_stage(message))

    def _owns_start(self, stage: StageExecution, message: StartStage) -> bool:
        if stage.status == WorkflowStatus.NOT_STARTED:
            return True
        if stage.status != WorkflowStatus.RUNNING:
            return False
        if stage.context.get(CLAIM_MESSAGE):
            return self._claimed_and_never_planned(stage, message)
        return message.message_id is None or not (stage.tasks or stage.synthetic_stages())

    def _complete_stage(self, message: StartStage) -> CompleteStage:
        return CompleteStage(
            execution_type=message.execution_type,
            execution_id=message.execution_id,
            stage_id=message.stage_id,
        )
