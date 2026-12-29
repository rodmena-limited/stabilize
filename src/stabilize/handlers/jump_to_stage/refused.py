"""Jumps that end the stage that asked for them: an unknown target, or more jumps than the limit allows."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from stabilize.handlers.jump_to_stage.reset import reset_stage_to_terminal
from stabilize.queue.messages import CompleteStage, JumpToStage

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow

logger = logging.getLogger(__name__)

# Default maximum number of jumps allowed per execution
DEFAULT_MAX_JUMPS = 10


class RefusedJumpsMixin:
    """Ends the source of a jump that cannot be carried out as TERMINAL."""

    def _refuse(self, message: JumpToStage, source_stage: StageExecution, reason: str) -> None:
        handler: Any = self
        end_time = handler.current_time_millis()

        def mutate(s: StageExecution) -> None:
            reset_stage_to_terminal(s, end_time)
            s.context["jump_error"] = reason

        handler._apply_jump(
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

    def _handle_target_not_found(self, message: JumpToStage, source_stage: StageExecution) -> None:
        """Handle case when target stage is not found."""
        logger.error(
            "Jump target stage not found: %s (execution: %s)",
            message.target_stage_ref_id,
            message.execution_id,
        )
        self._refuse(message, source_stage, f"Target stage not found: {message.target_stage_ref_id}")

    @staticmethod
    def _max_jumps(execution: Workflow, *stages: StageExecution) -> int:
        """The jump limit of the workflow, else of the first of *stages* that has one, else the default.

        0 allows no jump.
        """
        for context in (execution.context, *(stage.context for stage in stages)):
            limit = context.get("_max_jumps")
            if limit is not None:
                return int(limit)
        return DEFAULT_MAX_JUMPS

    def _check_jump_count(
        self,
        message: JumpToStage,
        execution: Workflow,
        source_stage: StageExecution,
        acting: StageExecution,
        jump_count: int,
    ) -> bool:
        """Check if the jump count of *acting* is within limits. Returns False if exceeded."""
        max_jumps = self._max_jumps(execution, source_stage, acting)
        if jump_count < max_jumps:
            return True
        logger.error("Max jump count exceeded (%d) for execution %s", max_jumps, message.execution_id)
        self._refuse(message, source_stage, f"Max jump count exceeded: {jump_count}/{max_jumps}")
        return False
