from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.dag.edges import JUMP_BYPASS
from stabilize.dag.readiness import MM_CONSUMED
from stabilize.handlers.jump_to_stage.reset import reset_for_jump
from stabilize.models.stage import JoinType
from stabilize.models.stage.engine_keys import HYDRATED_KEYS

if TYPE_CHECKING:
    from collections.abc import Set as AbstractSet

    from stabilize.models.stage import StageExecution
    from stabilize.queue.messages import JumpToStage
    from stabilize.tasks.registry import TaskRegistry


def apply_jump_to_target(
    stage: StageExecution,
    *,
    message: JumpToStage,
    jump_count: int,
    history: list[dict[str, Any]],
    source_id: str | None = None,
    passed: AbstractSet[str] = frozenset(),
    scope: AbstractSet[str] = frozenset(),
    readers: AbstractSet[str] = frozenset(),
    arrived: AbstractSet[str] = frozenset(),
    task_registry: TaskRegistry | None = None,
) -> None:
    """Reset the target of a jump.

    *source_id* is the parent of the stage that jumps when that leaves it, else the stage itself. *passed* holds the
    source and the stages that a forward jump skips.
    """
    reset_for_jump(
        stage,
        source_id=source_id or message.stage_id,
        scope=scope,
        readers=readers,
        arrived=arrived,
        task_registry=task_registry,
    )
    if stage.join_type == JoinType.MULTI_MERGE:
        consumed = {*(stage.context.get(MM_CONSUMED) or ()), *(stage.requisite_stage_ref_ids & passed)}
        stage.context[MM_CONSUMED] = sorted(consumed)
    if message.jump_context:
        stage.context.update(message.jump_context)
        hydrated = stage.context.get(HYDRATED_KEYS)
        if isinstance(hydrated, list):
            stage.context[HYDRATED_KEYS] = [key for key in hydrated if key not in message.jump_context]
    if message.jump_outputs:
        stage.context["_jump_outputs"] = message.jump_outputs
    stage.context[JUMP_BYPASS] = True
    stage.context["_jump_count"] = jump_count
    stage.context["_jump_history"] = list(history)
