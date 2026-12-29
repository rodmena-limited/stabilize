"""JumpToStageHandler - handles dynamic routing jumps.

This handler processes JumpToStage messages to redirect workflow execution
to a different stage. It's used by TaskResult.jump_to() for dynamic flow
control patterns like retry loops, conditional branching, and error recovery.

The handler:
1. Validates the target stage exists
2. Checks jump count to prevent infinite loops (default max: 10)
3. Resets the target stage to NOT_STARTED, unless a forward jump finds it started
4. Merges jump context into target stage
5. Records jump history for debugging
6. Pushes StartStage for the target
"""

from __future__ import annotations

import logging
from dataclasses import replace
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING, Any

from stabilize.dag.multi_merge import has_passed, is_open
from stabilize.handlers.base import StabilizeHandler
from stabilize.handlers.jump_to_stage.arrival import (
    TargetStarted,
    has_gone_on,
    is_behind,
    is_firing,
    last_restart,
    old_followers,
    reset_follower,
    reset_target,
    with_parents,
)
from stabilize.handlers.jump_to_stage.canceled import (
    SiblingFailed,
    SourceCanceled,
    ask_again,
    cancel_of,
    has_left,
    is_requested,
    require_live,
)
from stabilize.handlers.jump_to_stage.detach import (
    INSTANCE_JUMPS,
    added_to,
    count_instance_jump,
    detach,
    detached_refs,
    forget,
    in_turn,
)
from stabilize.handlers.jump_to_stage.outward import (
    REMOVED,
    acting_for,
    deciding_siblings,
    ending_of,
    synthetic_ends,
    synthetic_resets,
)
from stabilize.handlers.jump_to_stage.passed_over import get_bypassed_stages, is_unstarted, pass_over, skip_unstarted
from stabilize.handlers.jump_to_stage.refused import RefusedJumpsMixin
from stabilize.handlers.jump_to_stage.reset import (
    reset_for_jump,
    reset_stage_for_retry,
)
from stabilize.handlers.jump_to_stage.target import apply_jump_to_target
from stabilize.handlers.jump_to_stage.traversal import (
    get_downstream_stages,
    get_released_stages,
    get_resettable_downstream_stages,
    get_skipped_stages,
    readers_outside,
)
from stabilize.models.stage.completion_records import JUMP_KEY
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.transaction import TransactionHelper
from stabilize.queue.messages import JumpToStage, StartStage
from stabilize.tasks.loop import JUMP_COUNT, LOOP_ITERATION

if TYPE_CHECKING:
    from collections.abc import Sequence

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue
    from stabilize.resilience.config import HandlerConfig
    from stabilize.tasks.registry import TaskRegistry

logger = logging.getLogger(__name__)

JUMP_HISTORY_LIMIT = 100
FIRST_RECHECK_SECONDS = 0.5


def _note(stage: StageExecution, updates: dict[str, Any]) -> None:
    stage.context.update(updates)


class JumpToStageHandler(RefusedJumpsMixin, StabilizeHandler[JumpToStage]):
    """Handler for JumpToStage messages.

    Execution flow:
    1. Validate target stage exists
    2. Check jump count < max (default 10)
    3. Reset target stage to NOT_STARTED
    4. Merge jump context into target stage
    5. Increment jump counter and record history
    6. Push StartStage for target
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
        super().__init__(queue, repository, retry_delay, handler_config, event_recorder=event_recorder)
        self.txn_helper = TransactionHelper(repository, queue, self.handler_config)
        self.task_registry = task_registry
        self._reset = partial(reset_stage_for_retry, task_registry=task_registry)

    @property
    def message_type(self) -> type[JumpToStage]:
        return JumpToStage

    def handle(self, message: JumpToStage) -> None:
        """Handle the JumpToStage message."""
        self.retry_on_concurrency_error(
            lambda: self._handle_with_retry(message),
            f"jumping to stage {message.target_stage_ref_id}",
        )

    def _apply_jump(
        self,
        mutations: list[tuple[str, Any]],
        message: JumpToStage,
        messages_to_push: list[Any],
        jump_event: tuple[str, str, str] | None = None,
        parents: Sequence[str] = (),
        siblings: Sequence[str] = (),
    ) -> None:
        """Apply every stage mutation of a jump and its follow-on messages in one transaction.

        A jump that commits stage-by-stage can crash half-applied: the source
        already SUCCEEDED while skip-region stages are still startable, which
        recovery then starts, contrary to the jump's semantics. Each attempt
        reloads fresh rows so optimistic-lock retries operate on current
        versions; the whole transaction rolls back and retries on conflict.

        *parents* are the stages that the jumping stage is a synthetic stage of, directly or through others.
        A failure of one of *siblings* ends a parent that the jump leaves.
        """
        line = {message.stage_id, *parents}

        def attempt() -> None:
            with self.repository.transaction(self.queue) as txn:
                for parent_id in parents:
                    require_live(txn, message, self.repository.retrieve_stage(parent_id))
                for stage_id, mutate in mutations:
                    fresh = self.repository.retrieve_stage(stage_id)
                    if stage_id in line:
                        require_live(txn, message, fresh)
                    if stage_id in siblings and fresh.status.is_halt:
                        raise SiblingFailed
                    if mutate is REMOVED:
                        txn.discard_signals(message.execution_id, fresh.ref_id)
                        txn.remove_stage(stage_id, except_message_id=message.message_id)
                        continue
                    before = fresh.status
                    goes_on = mutate(fresh)
                    if stage_id == message.stage_id:
                        fresh.context.pop(JUMP_KEY, None)
                    txn.store_stage(fresh)
                    self.record_stage_change(fresh, before)
                    if goes_on:
                        continue
                    txn.purge_stage_messages(stage_id, except_message_id=message.message_id)
                    requested = not before.is_complete and is_requested(txn, message, stage_id)
                    if requested and stage_id in line:
                        raise SourceCanceled
                    txn.release_claims(message.execution_id, stage_id)
                    if requested:
                        ask_again(txn, message, stage_id)
                    txn.discard_signals(message.execution_id, fresh.ref_id)
                if message.message_id:
                    txn.mark_message_processed(
                        message_id=message.message_id,
                        handler_type="JumpToStage",
                        execution_id=message.execution_id,
                    )
                for msg in messages_to_push:
                    txn.push_message(msg)

                if jump_event is not None and self.event_recorder:
                    from_stage_id, to_stage_id, jump_type = jump_event
                    self.set_event_context(message.execution_id)
                    self.event_recorder.record_jump_executed(
                        workflow_id=message.execution_id,
                        from_stage_id=from_stage_id,
                        to_stage_id=to_stage_id,
                        jump_type=jump_type,
                        source_handler="JumpToStageHandler",
                    )

        try:
            self.retry_on_concurrency_error(attempt, "applying jump atomically")
        except SourceCanceled:
            self._ignore(message)
        except TargetStarted:
            logger.info("Stage %s started while a jump to it was handled", message.target_stage_ref_id)
            self._handle_with_retry(message)
        except SiblingFailed:
            self._handle_with_retry(message)

    def _wait_for_the_firing(self, message: JumpToStage) -> None:
        """Put the jump off until the multi-merge stage it goes to has ended the run that it is in."""
        waits = message.retry_count or 0
        logger.info("The jump to %s waits for the end of its present run", message.target_stage_ref_id)
        shortest = min(self.retry_delay.total_seconds(), FIRST_RECHECK_SECONDS)
        delay = min(self.handler_config.stage_slot_recheck_max_seconds, shortest * 2 ** min(waits, 20))
        again = replace(message, message_id=None, retry_count=waits + 1)
        self.push_marked(message, "JumpToStage", (again, timedelta(seconds=delay)))

    def _ignore(self, message: JumpToStage) -> None:
        logger.info(
            "Ignoring the jump to %s: its stage, a parent of it, or workflow %s, has been canceled or has ended",
            message.target_stage_ref_id,
            message.execution_id,
        )
        self.push_marked(message, "JumpToStage")

    def _give_way(self, message: JumpToStage, source_stage: StageExecution) -> None:
        logger.info(
            "Ignoring the jump of %s to %s: another synthetic stage of its parent has failed",
            source_stage.ref_id,
            message.target_stage_ref_id,
        )
        self.push_marked(message, "JumpToStage", cancel_of(message, source_stage.id))

    def _handle_with_retry(self, message: JumpToStage) -> None:
        """Handle jump with concurrency retry support."""

        def on_stage(jumping: StageExecution) -> None:
            if self.is_superseded(message, jumping, "JumpToStage"):
                return
            # Retrieve full execution to access all stages
            # (retrieve_stage only returns partial execution with one stage)
            execution = self.repository.retrieve(message.execution_id)

            # Get source stage from full execution for consistency
            source_stage = next(
                (s for s in execution.stages if s.id == message.stage_id),
                None,
            )
            if source_stage is None:
                logger.error(
                    "Source stage not found: %s (execution: %s)",
                    message.stage_id,
                    message.execution_id,
                )
                return

            family = with_parents(execution, source_stage)
            left = any(has_left(stage, source_stage.id) for stage in family)
            if execution.is_canceled or execution.status.is_complete or left:
                self._ignore(message)
                return

            # Find target stage by ref_id
            target_stage = execution.stage_by_ref_id(message.target_stage_ref_id)

            if target_stage is None:
                self._handle_target_not_found(message, source_stage)
                return

            downstream_stages = get_downstream_stages(execution, target_stage.ref_id)
            acting = acting_for(execution, source_stage, target_stage)
            siblings = deciding_siblings(execution, source_stage, acting)
            if any(sibling.status.is_halt for sibling in siblings):
                self._give_way(message, source_stage)
                return
            is_self_loop = source_stage.id == target_stage.id
            is_backward_jump = acting.id == target_stage.id or acting in downstream_stages
            ahead = not is_backward_jump and is_behind(execution, source_stage, target_stage)
            restarted_at = last_restart(execution, source_stage) if ahead else None
            late = ahead and has_gone_on(target_stage, restarted_at)

            resettable = get_resettable_downstream_stages(execution, target_stage.ref_id, acting.ref_id)
            if ahead:
                resettable = [] if late else old_followers(resettable, target_stage, restarted_at)
            scope = {target_stage.ref_id, *(s.ref_id for s in resettable)}
            detached = detached_refs(resettable, scope)
            counted_on = added_to(acting, scope) if acting.ref_id in detached else None
            if counted_on is None:
                jump_count = acting.context.get("_jump_count", 0)
            else:
                counter = next(s for s in execution.stages if s.ref_id == counted_on)
                jump_count = int(counter.context.get(INSTANCE_JUMPS, 0))

            # Check jump count to prevent infinite loops
            if not self._check_jump_count(message, execution, source_stage, acting, jump_count):
                return
            if ahead and is_firing(target_stage):
                self._wait_for_the_firing(message)
                return
            new_jump_count = jump_count + 1
            now = self.current_time_millis()
            readers = readers_outside(execution, scope)
            arrived = {s.ref_id for s in execution.stages if s.ref_id not in scope and has_passed(s)}

            def reset_of(stage: StageExecution) -> Any:
                steps: list[Any] = [
                    partial(
                        reset_for_jump,
                        source_id=acting.id,
                        scope=scope,
                        readers=readers.get(stage.ref_id, set()),
                        arrived=arrived,
                        task_registry=self.task_registry,
                    )
                ]
                if detached & stage.requisite_stage_ref_ids:
                    steps.append(partial(forget, refs=detached))
                if stage.ref_id == counted_on:
                    steps.append(partial(count_instance_jump, count=new_jump_count))
                return steps[0] if len(steps) == 1 else in_turn(*steps)

            # Collect every stage mutation of this jump; they are applied in
            # ONE transaction together with the StartStage push at the end.
            mutations: list[tuple[str, Any]] = []

            # Reset all downstream stages that depend on target (for retry loops)
            for downstream in resettable:
                if downstream.id in (acting.id, target_stage.id):
                    continue
                if downstream.ref_id in detached:
                    logger.debug("Detaching the instance %s of an earlier pass", downstream.ref_id)
                    mutations.append((downstream.id, partial(detach, end_time=now)))
                    mutations.extend(synthetic_ends(execution, downstream.id, now))
                    continue
                logger.debug("Resetting downstream stage: %s", downstream.ref_id)
                again = reset_of(downstream)
                mutations.append((downstream.id, reset_follower(again, restarted_at) if ahead else again))
                mutations.extend(synthetic_resets(execution, downstream.id, self._reset))

            logger.info(
                "Jump direction: %s (source=%s, target=%s, downstream=%s)",
                "backward" if is_backward_jump else "forward",
                source_stage.ref_id,
                target_stage.ref_id,
                [s.ref_id for s in downstream_stages],
            )

            starts = [target_stage]
            passed: set[str] = set()
            if not is_backward_jump:
                skipped_stages = get_skipped_stages(execution, acting, target_stage)
                bypassed = get_bypassed_stages(execution, acting, target_stage, skipped_stages)
                mutations.extend((one.id, partial(pass_over, end_time=now)) for one in bypassed)
                over = [*skipped_stages, *(one for one in bypassed if is_unstarted(one))]
                passed = {acting.ref_id, *(one.ref_id for one in over)}
                for skipped in skipped_stages:
                    if skipped.status == WorkflowStatus.NOT_STARTED:
                        logger.debug("Marking skipped stage: %s", skipped.ref_id)
                        mutations.append((skipped.id, partial(skip_unstarted, end_time=now)))
                starts += [
                    released
                    for released in get_released_stages(
                        execution, acting, None if late else target_stage, [*skipped_stages, *bypassed]
                    )
                    if released.id != target_stage.id
                    and (released.status == WorkflowStatus.NOT_STARTED or is_open(released))
                ]

            jump_history = list(acting.context.get("_jump_history", []))
            jump_history.append(
                {
                    "from_stage": source_stage.ref_id,
                    "to_stage": message.target_stage_ref_id,
                    "jump_number": new_jump_count,
                    "context_keys": (list(message.jump_context.keys()) if message.jump_context else []),
                    **({"target_had_started": True} if late else {}),
                }
            )
            jump_history = jump_history[-JUMP_HISTORY_LIMIT:]

            if JUMP_COUNT in message.jump_context:
                counted = f"loop iteration {message.jump_context.get(LOOP_ITERATION)}, bounded by max_iterations"
            else:
                counted = f"jump #{new_jump_count}/{self._max_jumps(execution, source_stage, acting)}"
            logger.info(
                "Jumping from stage %s to %s (%s)",
                source_stage.ref_id,
                message.target_stage_ref_id,
                counted,
            )

            if acting.id != target_stage.id:
                if acting.ref_id in detached:
                    leave: Any = partial(detach, end_time=now, issued_the_jump=True)
                elif is_backward_jump:
                    leave = reset_of(acting)
                else:
                    leave = ending_of(acting, now)
                noted = partial(_note, updates={"_jump_count": new_jump_count, "_jump_history": jump_history})
                mutations.append((acting.id, in_turn(leave, noted)))

                if is_backward_jump and acting.ref_id not in detached:
                    mutations.extend(synthetic_resets(execution, acting.id, self._reset))
                elif acting.ref_id in detached or acting.id != source_stage.id:
                    mutations.extend(synthetic_ends(execution, acting.id, now, source_stage))

            if late:
                logger.info(
                    "Stage %s had started before the jump from %s arrived and does not run again",
                    target_stage.ref_id,
                    source_stage.ref_id,
                )
            else:
                to_target: Any = partial(
                    apply_jump_to_target,
                    message=message,
                    source_id=acting.id,
                    jump_count=new_jump_count,
                    history=jump_history,
                    passed=passed,
                    scope=scope,
                    readers=readers.get(target_stage.ref_id, set()),
                    arrived=arrived,
                    task_registry=self.task_registry,
                )
                if target_stage.ref_id == counted_on:
                    to_target = in_turn(to_target, partial(count_instance_jump, count=new_jump_count))
                mutations.append((target_stage.id, reset_target(to_target, restarted_at) if ahead else to_target))

                # Reset synthetic stages for target
                mutations.extend(synthetic_resets(execution, target_stage.id, self._reset))

            # Apply every mutation + mark processed + StartStage push in ONE
            # transaction: a crash rolls the whole jump back to a consistent
            # pre-jump state instead of leaving it half-applied.
            self._apply_jump(
                mutations,
                message,
                [
                    StartStage(
                        execution_type=message.execution_type,
                        execution_id=message.execution_id,
                        stage_id=stage.id,
                    )
                    for stage in starts
                ],
                jump_event=(
                    None
                    if late
                    else (
                        source_stage.id,
                        target_stage.id,
                        "self_loop" if is_self_loop else ("backward" if is_backward_jump else "forward"),
                    )
                ),
                parents=[parent.id for parent in family[1:]],
                siblings=[sibling.id for sibling in siblings],
            )

        self.with_stage(message, on_stage)
