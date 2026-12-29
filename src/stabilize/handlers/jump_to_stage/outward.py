"""A jump of a synthetic stage out of its parent. It counts as a jump of the parent."""

from __future__ import annotations

from functools import partial
from typing import TYPE_CHECKING, Any

from stabilize.handlers.jump_to_stage.arrival import with_parents
from stabilize.handlers.jump_to_stage.detach import end_unfinished
from stabilize.handlers.jump_to_stage.reset import reset_stage_to_failed_continue, reset_stage_to_succeeded
from stabilize.handlers.reentry import ON_FAILURE_CHILD, among, kept_and_removed
from stabilize.recovery_rules import core_ended_in_failure

if TYPE_CHECKING:
    from collections.abc import Callable

    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow

REMOVED = object()

Mutations = list[tuple[str, Any]]


def acting_for(execution: Workflow, source: StageExecution, target: StageExecution) -> StageExecution:
    """*source*, or the parent of it that has to be left to reach *target*."""
    levels = {stage.parent_stage_id for stage in with_parents(execution, target)}
    return next((stage for stage in with_parents(execution, source) if stage.parent_stage_id in levels), source)


def deciding_siblings(execution: Workflow, source: StageExecution, acting: StageExecution) -> list[StageExecution]:
    """The other synthetic stages of the parents that a jump leaves, whose failure ends the parent.

    For an on-failure stage these are the other on-failure stages. It handles the failure of the rest.
    """
    found: list[StageExecution] = []
    for child in with_parents(execution, source):
        if child.id == acting.id:
            break
        handles = bool(child.context.get(ON_FAILURE_CHILD))
        beside = (s for s in execution.stages if s.parent_stage_id == child.parent_stage_id and s.id != child.id)
        found += [stage for stage in beside if stage.context.get(ON_FAILURE_CHILD) or not handles]
    return found


def synthetic_resets(execution: Workflow, stage_id: str, reset: Callable[[StageExecution], Any]) -> Mutations:
    """The mutations that prepare the synthetic stages under a stage for its next run."""
    kept, removed = kept_and_removed(among(execution.stages), stage_id)
    return [*((s.id, reset) for s in kept), *((s.id, REMOVED) for s in removed)]


def synthetic_ends(
    execution: Workflow, stage_id: str, end_time: int, source: StageExecution | None = None
) -> Mutations:
    """The mutations that end the unfinished synthetic stages under a stage that is left.

    *source*, which jumps, and its parents end SUCCEEDED, and the others end SKIPPED.
    """
    kept, removed = kept_and_removed(among(execution.stages), stage_id)
    jumping = {stage.id for stage in with_parents(execution, source)} if source is not None else set()
    skips, succeeds = partial(end_unfinished, end_time=end_time), partial(reset_stage_to_succeeded, end_time=end_time)
    return [(s.id, succeeds if s.id in jumping else skips) for s in (*kept, *removed) if not s.status.is_complete]


def ending_of(acting: StageExecution, end_time: int) -> Callable[[StageExecution], None]:
    """How a stage that jumps forward ends: SUCCEEDED, or FAILED_CONTINUE after a failure that a child of it handles."""
    end = reset_stage_to_failed_continue if core_ended_in_failure(acting) else reset_stage_to_succeeded
    return partial(end, end_time=end_time)
