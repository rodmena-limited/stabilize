"""StartStageHandler's start step: claim, plan and start a stage that is ready."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from stabilize.dag.concurrency import WAITING, mutex_claim
from stabilize.dag.deferred_choice import ON_START, claim_mode
from stabilize.dag.edges import JUMP_BYPASS
from stabilize.dag.held import is_gated
from stabilize.dag.milestone import Gate, gate_of, register_waiter
from stabilize.dag.multi_merge import (
    MM_DUE,
    MM_LAST,
    MM_OPEN,
    MM_TRIGGER,
    consume,
    fires_again_from,
    is_open,
    multi_merge_candidates,
)
from stabilize.dag.passes import REACHED_BEFORE
from stabilize.dag.startable import fails_at_its_gates, stands_still_at_its_gates
from stabilize.errors import ConcurrencyError
from stabilize.handlers.base import StabilizeHandler
from stabilize.handlers.complete_stage.following import start_following, what_follows
from stabilize.handlers.complete_stage.split_logic import CompleteStagesSplitMixin
from stabilize.handlers.jump_to_stage.reset import reset_tasks
from stabilize.handlers.multi_merge import closing_merges, leave_out, may_fire_more, next_firing, rearm
from stabilize.handlers.start_stage.conditions import StartStageConditionsMixin
from stabilize.handlers.start_stage.orchestration import StartStageOrchestrationMixin
from stabilize.handlers.start_stage.planner import StartStagePlannerMixin
from stabilize.handlers.start_stage.slots import admit, leave_slot_queue
from stabilize.models.stage import JoinType
from stabilize.models.stage.stage import CLAIM_MESSAGE, PLANNING_FAILED
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import CancelStage, CompleteWorkflow, ContinueParentStage, SkipStage, StartStage

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.tasks.registry import TaskRegistry

logger = logging.getLogger("stabilize.handlers.start_stage.handler")


class _ClaimBlockedError(Exception):
    """Raised inside the claim transaction when another live stage holds the mutex or deferred-choice claim."""

    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self.kind = kind


class StartStageStarting(
    StartStageConditionsMixin,
    StartStageOrchestrationMixin,
    StartStagePlannerMixin,
    CompleteStagesSplitMixin,
    StabilizeHandler[StartStage],
):
    """The start step of StartStageHandler."""

    task_registry: TaskRegistry | None

    if TYPE_CHECKING:

        def _upstreams_of(self, stage: StageExecution) -> list[StageExecution]: ...

    def _clear_early_tasks(self, stage: StageExecution) -> None:
        """Reset the tasks of a stage that starts now if 0.40.0 ran one of them while the stage was NOT_STARTED."""
        if any(task.status != WorkflowStatus.NOT_STARTED for task in stage.tasks):
            logger.warning("A task of stage %s (%s) ran before the stage started. Resetting it.", stage.name, stage.id)
            stage.outputs = {}
            reset_tasks(stage, self.task_registry)

    def _claimed_and_never_planned(self, stage: StageExecution, message: StartStage) -> bool:
        """Whether this delivery may plan a RUNNING stage: it is the claiming message, or that message is gone.

        The plan transaction marks the claiming message processed and removes its
        id from the stage, so an id that is still on the stage names a claim whose
        plan never committed once its message is processed or no longer queued.
        """
        claim = stage.context.get(CLAIM_MESSAGE)
        if not claim:
            return False
        if message.message_id == claim:
            return True
        if self.repository.is_message_processed(claim):
            return bool(self.repository.retrieve_stage(stage.id).context.get(CLAIM_MESSAGE) == claim)
        return claim not in self.queue.live_delivery_keys([claim])

    def _push_skip(self, stage: StageExecution, message: StartStage, *, pruned: bool = False) -> None:
        if stage.status.is_complete:
            self._leave_out_firing(stage, message)
            return
        self.push_marked(
            message,
            "StartStage",
            SkipStage(
                execution_type=message.execution_type,
                execution_id=message.execution_id,
                stage_id=message.stage_id,
                pruned=pruned,
            ),
        )

    def _parent_has_ended(self, stage: StageExecution, message: StartStage) -> bool:
        """For a synthetic stage of a parent that is complete: cancel it instead of starting it."""
        if stage.parent_stage_id is None:
            return False
        parent = self.repository.retrieve_stage(stage.parent_stage_id)
        if not parent.status.is_complete:
            return False
        logger.info("Not starting %s (%s): its parent %s is %s", stage.name, stage.id, parent.name, parent.status)
        self.push_marked(
            message,
            "StartStage",
            CancelStage(
                execution_type=message.execution_type,
                execution_id=message.execution_id,
                stage_id=message.stage_id,
            ),
        )
        return True

    def _after_the_end(self, stage: StageExecution, message: StartStage) -> None:
        """An upstream completed after *stage* did: go on with a multi-merge stage, or drive what waits for both."""
        if stage.join_type == JoinType.MULTI_MERGE and not stage.execution.is_canceled:
            merge = self.repository.retrieve_stage(stage.id)
            if not merge.status.is_complete:
                self.push_marked(message, "StartStage")
                return
            if self._goes_on_firing(merge, message):
                return
        following: CompleteWorkflow | ContinueParentStage
        if stage.parent_stage_id is None or stage.synthetic_stage_owner is None:
            following = CompleteWorkflow(execution_type=message.execution_type, execution_id=message.execution_id)
        else:
            following = ContinueParentStage(
                execution_type=message.execution_type,
                execution_id=message.execution_id,
                stage_id=stage.parent_stage_id,
                phase=stage.synthetic_stage_owner,
            )
        self.push_marked(message, "StartStage", following)

    def _goes_on_firing(self, stage: StageExecution, message: StartStage) -> bool:
        """Fire a completed multi-merge stage again, or start what is behind it once no upstream can fire it."""
        upstreams = self._upstreams_of(stage)
        if fires_again_from(stage, upstreams):
            if self._held_at_milestone(stage, message):
                return True
            if self._should_skip(stage) or self._is_after_start_time_expiry(stage):
                self._push_skip(stage, message)
                return True
            with self.repository.transaction(self.queue) as txn:
                rearm(self, txn, stage, upstreams)
                self.mark_in(txn, message, "StartStage")
            return True
        if not is_open(stage):
            return False
        if may_fire_more(self.repository, stage, upstreams):
            self.push_marked(message, "StartStage", *closing_merges(self.repository, message.execution_id, upstreams))
            return True
        following = what_follows(self, stage, split=stage.status != WorkflowStatus.SKIPPED)
        stage.context.pop(MM_OPEN)
        with self.repository.transaction(self.queue) as txn:
            txn.store_stage(stage)
            self._update_join_tracking(stage, following.activated, txn)
            self.mark_in(txn, message, "StartStage")
            start_following(txn, stage, following)
        return True

    def _leave_out_firing(self, stage: StageExecution, message: StartStage) -> None:
        """Skip the run of a completed multi-merge stage for its next upstream, and ask for the one after it."""
        candidates = multi_merge_candidates(stage, self._upstreams_of(stage))
        if candidates:
            logger.info("Multi-merge %s does not run for upstream %s", stage.name, candidates[0])
            leave_out(stage, candidates[0])
        with self.repository.transaction(self.queue) as txn:
            txn.store_stage(stage)
            self.mark_in(txn, message, "StartStage")
            txn.push_message(next_firing(stage))

    def _held_at_milestone(self, stage: StageExecution, message: StartStage) -> bool:
        """WCP-18: skip a stage whose milestone has passed, and keep one whose milestone is still to come waiting."""
        if not is_gated(stage):
            return False
        workflow = self.repository.retrieve(stage.execution.id)
        gate, milestone = gate_of(stage, workflow.stages)
        if gate == Gate.OPEN:
            return False
        if gate == Gate.WAIT and stage.parent_stage_id is None and fails_at_its_gates(workflow.top_level_stages()):
            logger.info("Stage %s waits for a milestone, and the workflow has failed", stage.name)
            self.push_marked(
                message,
                "StartStage",
                CompleteWorkflow(execution_type=message.execution_type, execution_id=message.execution_id),
            )
            return True
        at_rest = gate == Gate.WAIT and stage.parent_stage_id is None
        if gate == Gate.DEADLOCK or (at_rest and stands_still_at_its_gates(workflow.top_level_stages())):
            logger.warning(
                "Starting stage %s: its milestone %s cannot be reached before it ends",
                stage.ref_id,
                stage.milestone_ref_id,
            )
            return False
        if gate == Gate.WAIT and milestone is not None:
            with self.repository.transaction(self.queue) as txn:
                if register_waiter(milestone, stage.id):
                    txn.store_stage(milestone)
                self.mark_in(txn, message, "StartStage")
                txn.push_message(
                    StartStage(
                        execution_type=message.execution_type,
                        execution_id=message.execution_id,
                        stage_id=message.stage_id,
                        retry_count=getattr(message, "retry_count", 0) or 0,
                    ),
                    self.retry_delay.total_seconds(),
                )
            logger.debug("Stage %s waits for milestone %s", stage.name, stage.milestone_ref_id)
            return True
        if gate == Gate.MISSING:
            logger.warning("Milestone stage %s not found for stage %s", stage.milestone_ref_id, stage.name)
        logger.info("Milestone expired for stage %s, skipping", stage.name)
        self._push_skip(stage, message)
        return True

    def _requeue_for_mutex(self, stage: StageExecution, message: StartStage) -> None:
        retry_count = getattr(message, "retry_count", 0) or 0
        new_message = StartStage(
            execution_type=message.execution_type,
            execution_id=message.execution_id,
            stage_id=message.stage_id,
            retry_count=retry_count + 1,
        )
        try:
            with self.repository.transaction(self.queue) as txn:
                leave_slot_queue(txn, stage)
                self.mark_in(txn, message, "StartStage")
                txn.push_message(new_message, self.retry_delay.total_seconds())
        except ConcurrencyError:
            self.push_marked(message, "StartStage", (new_message, self.retry_delay))

    def _settled_before_claim(self, stage: StageExecution, message: StartStage) -> bool:
        """Skip, cancel or re-queue a NOT_STARTED stage that must not start now; True when the message is settled."""
        if self._parent_has_ended(stage, message):
            return True

        checked = MM_DUE in stage.context
        if not checked and self._should_skip(stage):
            logger.info("Skipping optional stage %s", stage.name)
            self._push_skip(stage, message)
            return True

        if not checked and self._held_at_milestone(stage, message):
            return True

        # WCP-17,39,40: Mutex check - mutual exclusion / critical section
        if self._is_mutex_blocked(stage):
            logger.debug(
                "Stage %s blocked by mutex '%s', re-queuing",
                stage.name,
                stage.mutex_key,
            )
            self._requeue_for_mutex(stage, message)
            return True

        # WCP-16: Deferred choice - check if a sibling already claimed this group
        # Query the database directly because retrieve_stage() only loads
        # upstreams, not siblings in the same deferred_choice_group.
        if stage.deferred_choice_group and claim_mode(stage) == ON_START and self._is_deferred_choice_claimed(stage):
            logger.info(
                "Deferred choice: sibling in group '%s' already claimed, cancelling %s",
                stage.deferred_choice_group,
                stage.name,
            )
            self._push_skip(stage, message, pruned=True)
            return True

        if not checked and self._is_after_start_time_expiry(stage):
            logger.warning("Stage %s start time expired, skipping", stage.name)
            self._push_skip(stage, message)
            return True
        return False

    def _start_if_ready(
        self,
        stage: StageExecution,
        message: StartStage,
    ) -> None:
        """Start the stage if it's ready to run."""
        # Check if already processed
        if stage.status != WorkflowStatus.NOT_STARTED:
            # ZOMBIE DETECTION: If stage is RUNNING but has no tasks and no synthetic stages,
            # it means planning crashed before persisting tasks. We must resume planning.
            if stage.status == WorkflowStatus.RUNNING:
                has_tasks = len(stage.tasks) > 0
                synthetic_stages = self.repository.get_synthetic_stages(stage.execution.id, stage.id)
                has_synthetic = len(synthetic_stages) > 0

                if self._claimed_and_never_planned(stage, message):
                    logger.warning(
                        "Stage %s (%s) was claimed and never planned. Resuming planning.",
                        stage.name,
                        stage.id,
                    )
                elif not has_tasks and not has_synthetic and CLAIM_MESSAGE not in stage.context:
                    logger.warning(
                        "Detected Zombie Stage %s (%s): RUNNING but no tasks/synthetic stages. Resuming planning.",
                        stage.name,
                        stage.id,
                    )
                    # Proceed to planning (fall through)
                else:
                    logger.debug(
                        "Ignoring StartStage for %s - already %s",
                        stage.name,
                        stage.status,
                    )
                    return
            else:
                logger.debug(
                    "Ignoring StartStage for %s - already %s",
                    stage.name,
                    stage.status,
                )
                if stage.status.is_complete and not stage.execution.status.is_complete:
                    self._after_the_end(stage, message)
                return

        if stage.execution.status.is_complete:
            logger.info(
                "Not starting stage %s (%s): workflow %s is %s",
                stage.name,
                stage.id,
                message.execution_id,
                stage.execution.status.name,
            )
            self.push_marked(message, "StartStage")
            return

        if stage.status == WorkflowStatus.NOT_STARTED and self._settled_before_claim(stage, message):
            return

        # CRITICAL FIX: Claim the stage atomically BEFORE doing expensive planning.
        # This prevents race conditions where multiple handlers both pass the
        # in-memory status check and then both call _plan_stage() (which emits
        # callbacks like "PHASE START") before optimistic locking kicks in.
        # Use expected_phase="NOT_STARTED" for CAS (compare-and-swap) semantics.
        #
        # A zombie re-plan (stage already RUNNING with no tasks/synthetics —
        # the original claimer crashed between claim and plan) must CAS
        # against the row's actual RUNNING phase: expecting NOT_STARTED can
        # never succeed there, so every recovery attempt would be swallowed
        # as a "duplicate claim" and the workflow wedged forever. The version
        # check in store_stage still serializes concurrent re-planners.
        claim_expected_phase = "RUNNING" if stage.status == WorkflowStatus.RUNNING else "NOT_STARTED"

        parked = False
        try:
            with self.repository.transaction(self.queue) as txn:
                parked = claim_expected_phase == "NOT_STARTED" and not admit(self, txn, stage, message)
                # WCP-17/39/40 + WCP-16: the read-then-check fast paths above
                # (_is_mutex_blocked / _is_deferred_choice_claimed) cannot
                # serialize two DIFFERENT sibling stages racing past them —
                # each sibling's per-row CAS succeeds on its own row. Mutual
                # exclusion is enforced here, inside the claim transaction,
                # via a unique (execution_id, claim_key) row.
                if (
                    not parked
                    and stage.mutex_key
                    and not txn.acquire_claim(
                        message.execution_id,
                        mutex_claim(stage.mutex_key),
                        stage.id,
                        steal_if_owner_terminal=True,
                    )
                ):
                    raise _ClaimBlockedError("mutex")
                if (
                    not parked
                    and stage.deferred_choice_group
                    and claim_mode(stage) == ON_START
                    and not txn.acquire_claim(
                        message.execution_id,
                        f"choice:{stage.deferred_choice_group}",
                        stage.id,
                    )
                ):
                    raise _ClaimBlockedError("choice")
                if not parked:
                    if claim_expected_phase == "NOT_STARTED":
                        stage.start_time = self.current_time_millis()
                        self.set_stage_status(stage, WorkflowStatus.RUNNING)
                        self._clear_early_tasks(stage)
                        if message.message_id is not None:
                            stage.context[CLAIM_MESSAGE] = message.message_id
                    stage.context.pop(WAITING, None)
                    txn.store_stage(stage, expected_phase=claim_expected_phase)
        except _ClaimBlockedError as blocked:
            if blocked.kind == "mutex":
                # Mutex held by a live sibling - wait and retry.
                logger.debug(
                    "Stage %s lost mutex claim '%s', re-queuing",
                    stage.name,
                    stage.mutex_key,
                )
                self._requeue_for_mutex(stage, message)
            else:
                # Deferred choice already decided - cancel this branch.
                logger.info(
                    "Stage %s lost deferred choice claim '%s', cancelling",
                    stage.name,
                    stage.deferred_choice_group,
                )
                self._push_skip(stage, message, pruned=True)
            return
        if parked:
            return
        jumped_to = stage.context.pop(JUMP_BYPASS, None)
        stage.context.pop(REACHED_BEFORE, None)

        # WCP-9/28/29: Discriminator - mark as fired after claiming
        if stage.join_type == JoinType.DISCRIMINATOR:
            stage.context["_join_fired"] = True

        # WCP-30: N-of-M - mark as fired after claiming
        if stage.join_type == JoinType.N_OF_M:
            stage.context["_join_fired"] = True

        # WCP-8: Multi-merge - record which upstream this firing consumes, so a
        # later completion of a different upstream fires again and the same one
        # never fires twice. A jump starts the stage without an upstream's token.
        if stage.join_type == JoinType.MULTI_MERGE and not jumped_to:
            upstreams = self.repository.get_upstream_stages(stage.execution.id, stage.ref_id) or []
            candidates = multi_merge_candidates(stage, upstreams)
            trigger = message.triggering_upstream_ref_id or stage.context.get(MM_DUE)
            if trigger not in candidates:
                trigger = candidates[0] if candidates else ""
            if trigger:
                consume(stage, trigger)
                stage.context[MM_TRIGGER] = trigger
        stage.context.pop(MM_DUE, None)
        stage.context.pop(MM_LAST, None)

        # Now we have exclusive ownership - safe to do expensive planning
        try:
            planned = self._plan_stage(stage)
        except Exception as e:
            logger.error(
                "Failed to plan stage %s (%s) in execution %s: %s",
                stage.name,
                stage.id,
                message.execution_id,
                e,
            )
            raise

        # Collect messages to push BEFORE starting the transaction
        messages_to_push = self._collect_start_messages(stage, message, planned)
        if stage.deferred_choice_group and claim_mode(stage) == ON_START:
            messages_to_push.extend(self._deferred_choice_sibling_messages(stage, message))

        # Atomic: store planned stage + push all start messages together
        stage.context.pop(CLAIM_MESSAGE, None)
        stage.context.pop(PLANNING_FAILED, None)
        with self.repository.transaction(self.queue) as txn:
            txn.store_stage(stage)
            for synthetic in planned:
                txn.store_stage(synthetic)

            # Message deduplication
            if message.message_id:
                txn.mark_message_processed(
                    message_id=message.message_id,
                    handler_type="StartStage",
                    execution_id=message.execution_id,
                )

            for msg in messages_to_push:
                txn.push_message(msg)

            if self.event_recorder:
                self.set_event_context(stage.execution.id)
                self.event_recorder.record_stage_started(
                    stage,
                    source_handler="StartStageHandler",
                )

        logger.info("Started stage %s (%s)", stage.name, stage.id)
