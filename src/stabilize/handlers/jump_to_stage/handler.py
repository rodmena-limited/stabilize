"""JumpToStageHandler - handles dynamic routing jumps.

This handler processes JumpToStage messages to redirect workflow execution
to a different stage. It's used by TaskResult.jump_to() for dynamic flow
control patterns like retry loops, conditional branching, and error recovery.

The handler:
1. Validates the target stage exists
2. Checks jump count to prevent infinite loops (default max: 10)
3. Resets the target stage to NOT_STARTED
4. Merges jump context into target stage
5. Records jump history for debugging
6. Pushes StartStage for the target
"""

from __future__ import annotations

import logging
from functools import partial
from typing import TYPE_CHECKING, Any

from stabilize.dag.multi_merge import has_passed
from stabilize.handlers.base import StabilizeHandler
from stabilize.handlers.jump_to_stage.detach import (
    INSTANCE_JUMPS,
    added_to,
    count_instance_jump,
    detach,
    detached_refs,
    end_unfinished,
    forget,
    in_turn,
)
from stabilize.handlers.jump_to_stage.passed_over import get_bypassed_stages, is_unstarted, pass_over
from stabilize.handlers.jump_to_stage.reset import (
    reset_for_jump,
    reset_stage_for_retry,
    reset_stage_to_skipped,
    reset_stage_to_succeeded,
    reset_stage_to_terminal,
)
from stabilize.handlers.jump_to_stage.target import apply_jump_to_target
from stabilize.handlers.jump_to_stage.traversal import (
    get_downstream_stages,
    get_released_stages,
    get_resettable_downstream_stages,
    get_skipped_stages,
    readers_outside,
)
from stabilize.handlers.reentry import among, kept_and_removed
from stabilize.models.stage.completion_records import JUMP_KEY
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.transaction import TransactionHelper
from stabilize.queue.messages import (
    CompleteStage,
    JumpToStage,
    StartStage,
)
from stabilize.tasks.loop import JUMP_COUNT, LOOP_ITERATION

if TYPE_CHECKING:
    from datetime import timedelta

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue
    from stabilize.resilience.config import HandlerConfig
    from stabilize.tasks.registry import TaskRegistry

logger = logging.getLogger(__name__)

# Default maximum number of jumps allowed per execution
DEFAULT_MAX_JUMPS = 10
JUMP_HISTORY_LIMIT = 100
REMOVED = object()


class _SourceCanceled(Exception):  # noqa: N818
    """Raised inside the transaction of a jump whose stage has been canceled since the jump was read."""


class JumpToStageHandler(StabilizeHandler[JumpToStage]):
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

    def _synthetic_reset_mutations(self, execution: Workflow, stage_id: str) -> list[tuple[str, Any]]:
        """The mutations that prepare the synthetic stages under a stage for its next run."""
        kept, removed = kept_and_removed(among(execution.stages), stage_id)
        return [*((s.id, self._reset) for s in kept), *((s.id, REMOVED) for s in removed)]

    def _synthetic_end_mutations(self, execution: Workflow, stage_id: str, end_time: int) -> list[tuple[str, Any]]:
        """The mutations that end the unfinished synthetic stages under a detached stage."""
        kept, removed = kept_and_removed(among(execution.stages), stage_id)
        ends = partial(end_unfinished, end_time=end_time)
        return [(s.id, ends) for s in (*kept, *removed) if not s.status.is_complete]

    def _apply_jump(
        self,
        mutations: list[tuple[str, Any]],
        message: JumpToStage,
        messages_to_push: list[Any],
        jump_event: tuple[str, str, str] | None = None,
    ) -> None:
        """Apply every stage mutation of a jump and its follow-on messages in one transaction.

        A jump that commits stage-by-stage can crash half-applied: the source
        already SUCCEEDED while skip-region stages are still startable, which
        recovery then starts, contrary to the jump's semantics. Each attempt
        reloads fresh rows so optimistic-lock retries operate on current
        versions; the whole transaction rolls back and retries on conflict.
        """

        def attempt() -> None:
            with self.repository.transaction(self.queue) as txn:
                for stage_id, mutate in mutations:
                    fresh = self.repository.retrieve_stage(stage_id)
                    if stage_id == message.stage_id and fresh.status == WorkflowStatus.CANCELED:
                        raise _SourceCanceled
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
                    txn.release_claims(message.execution_id, stage_id)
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
        except _SourceCanceled:
            self._ignore(message)

    def _ignore(self, message: JumpToStage) -> None:
        logger.info(
            "Ignoring the jump to %s: its stage, or workflow %s, has been canceled or has ended",
            message.target_stage_ref_id,
            message.execution_id,
        )
        self.push_marked(message, "JumpToStage")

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

            if execution.is_canceled or execution.status.is_complete or source_stage.status == WorkflowStatus.CANCELED:
                self._ignore(message)
                return

            # Find target stage by ref_id
            target_stage = execution.stage_by_ref_id(message.target_stage_ref_id)

            if target_stage is None:
                self._handle_target_not_found(message, source_stage)
                return

            resettable = get_resettable_downstream_stages(execution, target_stage.ref_id, source_stage.ref_id)
            scope = {target_stage.ref_id, *(s.ref_id for s in resettable)}
            detached = detached_refs(resettable, scope)
            counted_on = added_to(source_stage, scope) if source_stage.ref_id in detached else None
            if counted_on is None:
                jump_count = source_stage.context.get("_jump_count", 0)
            else:
                counter = next(s for s in execution.stages if s.ref_id == counted_on)
                jump_count = int(counter.context.get(INSTANCE_JUMPS, 0))

            # Check jump count to prevent infinite loops
            if not self._check_jump_count(message, execution, source_stage, jump_count):
                return
            new_jump_count = jump_count + 1
            now = self.current_time_millis()
            readers = readers_outside(execution, scope)
            arrived = {s.ref_id for s in execution.stages if s.ref_id not in scope and has_passed(s)}

            def reset_of(stage: StageExecution) -> Any:
                steps: list[Any] = [
                    partial(
                        reset_for_jump,
                        source_id=source_stage.id,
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
                if downstream.id in (source_stage.id, target_stage.id):
                    continue
                if downstream.ref_id in detached:
                    logger.debug("Detaching the instance %s of an earlier pass", downstream.ref_id)
                    mutations.append((downstream.id, partial(detach, end_time=now)))
                    mutations.extend(self._synthetic_end_mutations(execution, downstream.id, now))
                    continue
                logger.debug("Resetting downstream stage: %s", downstream.ref_id)
                mutations.append((downstream.id, reset_of(downstream)))
                mutations.extend(self._synthetic_reset_mutations(execution, downstream.id))

            # Determine if this is a forward or backward jump
            downstream_stages = get_downstream_stages(execution, target_stage.ref_id)
            is_self_loop = source_stage.id == target_stage.id
            is_backward_jump = is_self_loop or source_stage in downstream_stages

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
                skipped_stages = get_skipped_stages(execution, source_stage, target_stage)
                bypassed = get_bypassed_stages(execution, source_stage, target_stage, skipped_stages)
                mutations.extend((one.id, partial(pass_over, end_time=now)) for one in bypassed)
                over = [*skipped_stages, *(one for one in bypassed if is_unstarted(one))]
                passed = {source_stage.ref_id, *(one.ref_id for one in over)}
                for skipped in skipped_stages:
                    if skipped.status == WorkflowStatus.NOT_STARTED:
                        logger.debug("Marking skipped stage: %s", skipped.ref_id)
                        mutations.append((skipped.id, partial(reset_stage_to_skipped, end_time=now)))
                starts += [
                    released
                    for released in get_released_stages(
                        execution, source_stage, target_stage, [*skipped_stages, *bypassed]
                    )
                    if released.status == WorkflowStatus.NOT_STARTED
                ]

            jump_history = list(source_stage.context.get("_jump_history", []))
            jump_history.append(
                {
                    "from_stage": source_stage.ref_id,
                    "to_stage": message.target_stage_ref_id,
                    "jump_number": new_jump_count,
                    "context_keys": (list(message.jump_context.keys()) if message.jump_context else []),
                }
            )
            jump_history = jump_history[-JUMP_HISTORY_LIMIT:]

            if JUMP_COUNT in message.jump_context:
                counted = f"loop iteration {message.jump_context.get(LOOP_ITERATION)}, bounded by max_iterations"
            else:
                counted = f"jump #{new_jump_count}/{self._max_jumps(execution, source_stage)}"
            logger.info(
                "Jumping from stage %s to %s (%s)",
                source_stage.ref_id,
                message.target_stage_ref_id,
                counted,
            )

            # Source stage mutation if not self-loop
            if not is_self_loop:
                source_context_updates = {
                    "_jump_count": new_jump_count,
                    "_jump_history": jump_history,
                }
                if source_stage.ref_id in detached:

                    def mutate_source(s: StageExecution, updates: dict[str, Any] = source_context_updates) -> None:
                        detach(s, now, issued_the_jump=True)
                        s.context.update(updates)

                elif is_backward_jump:
                    reset_source = reset_of(source_stage)

                    def mutate_source(s: StageExecution, updates: dict[str, Any] = source_context_updates) -> None:
                        reset_source(s)
                        s.context.update(updates)

                else:

                    def mutate_source(s: StageExecution, updates: dict[str, Any] = source_context_updates) -> None:
                        reset_stage_to_succeeded(s, now)
                        s.context.update(updates)

                mutations.append((source_stage.id, mutate_source))

                # Reset synthetic stages for source if backward jump
                if source_stage.ref_id in detached:
                    mutations.extend(self._synthetic_end_mutations(execution, source_stage.id, now))
                elif is_backward_jump:
                    mutations.extend(self._synthetic_reset_mutations(execution, source_stage.id))

            to_target: Any = partial(
                apply_jump_to_target,
                message=message,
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
            mutations.append((target_stage.id, to_target))

            # Reset synthetic stages for target
            mutations.extend(self._synthetic_reset_mutations(execution, target_stage.id))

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
                    source_stage.id,
                    target_stage.id,
                    "self_loop" if is_self_loop else ("backward" if is_backward_jump else "forward"),
                ),
            )

        self.with_stage(message, on_stage)

    def _handle_target_not_found(
        self,
        message: JumpToStage,
        source_stage: StageExecution,
    ) -> None:
        """Handle case when target stage is not found."""
        logger.error(
            "Jump target stage not found: %s (execution: %s)",
            message.target_stage_ref_id,
            message.execution_id,
        )
        context_updates = {"jump_error": f"Target stage not found: {message.target_stage_ref_id}"}
        end_time = self.current_time_millis()

        def mutate(s: StageExecution) -> None:
            reset_stage_to_terminal(s, end_time)
            s.context.update(context_updates)

        self._apply_jump(
            [(source_stage.id, mutate)],
            message,
            [
                CompleteStage(
                    execution_type=message.execution_type,
                    execution_id=message.execution_id,
                    stage_id=source_stage.id,
                )
            ],
        )

    @staticmethod
    def _max_jumps(execution: Workflow, source_stage: StageExecution) -> int:
        """The jump limit of the workflow, else of the jumping stage, else the default; 0 allows no jump."""
        for context in (execution.context, source_stage.context):
            limit = context.get("_max_jumps")
            if limit is not None:
                return int(limit)
        return DEFAULT_MAX_JUMPS

    def _check_jump_count(
        self,
        message: JumpToStage,
        execution: Workflow,
        source_stage: StageExecution,
        jump_count: int,
    ) -> bool:
        """Check if jump count is within limits. Returns False if exceeded."""
        max_jumps = self._max_jumps(execution, source_stage)

        if jump_count >= max_jumps:
            logger.error(
                "Max jump count exceeded (%d) for execution %s",
                max_jumps,
                message.execution_id,
            )
            context_updates = {"jump_error": f"Max jump count exceeded: {jump_count}/{max_jumps}"}
            end_time = self.current_time_millis()

            def mutate(s: StageExecution) -> None:
                reset_stage_to_terminal(s, end_time)
                s.context.update(context_updates)

            self._apply_jump(
                [(source_stage.id, mutate)],
                message,
                [
                    CompleteStage(
                        execution_type=message.execution_type,
                        execution_id=message.execution_id,
                        stage_id=source_stage.id,
                    )
                ],
            )
            return False
        return True
