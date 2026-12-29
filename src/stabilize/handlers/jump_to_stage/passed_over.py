"""Joins that a forward jump passes over although a branch beside the jump leads into them."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.dynamic_parent import can_add_upstreams
from stabilize.dag.multi_merge import MM_DUE, MM_OPEN, consume, is_armed
from stabilize.handlers.jump_to_stage.reset import reset_stage_to_skipped
from stabilize.handlers.jump_to_stage.traversal import get_downstream_stages
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable

    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow


def is_unstarted(stage: StageExecution) -> bool:
    return stage.status == WorkflowStatus.NOT_STARTED and not is_armed(stage)


def get_bypassed_stages(
    execution: Workflow,
    source_stage: StageExecution,
    target_stage: StageExecution,
    skipped: Iterable[StageExecution],
) -> list[StageExecution]:
    """The stages between the source and the target of a forward jump that no other stage needs any more.

    Each of them is followed only by the target, by a stage in *skipped* or by another one of them. It has not
    started, or it is a multi-merge stage that can run again. A stage that a dynamic multi-instance parent can
    still add instances to is not among them.
    """
    known = {stage.ref_id: stage for stage in execution.stages}
    passed = {target_stage.ref_id, *(stage.ref_id for stage in skipped)}
    behind_source = {stage.ref_id for stage in get_downstream_stages(execution, source_stage.ref_id)} - passed
    followers: dict[str, set[str]] = {ref_id: set() for ref_id in known}
    for stage in execution.stages:
        for ref_id in stage.requisite_stage_ref_ids & known.keys():
            followers[ref_id].add(stage.ref_id)

    def is_free(stage: StageExecution) -> bool:
        upstreams = [known[ref_id] for ref_id in stage.requisite_stage_ref_ids & known.keys()]
        can_run = is_unstarted(stage) or stage.join_type == JoinType.MULTI_MERGE
        return can_run and not any(can_add_upstreams(upstream) for upstream in upstreams)

    left = {ref_id for ref_id in behind_source if followers[ref_id] and is_free(known[ref_id])}
    bypassed: set[str] = set()
    while found := {ref_id for ref_id in left if followers[ref_id] <= passed | bypassed}:
        bypassed |= found
        left -= found
    return [stage for stage in execution.stages if stage.ref_id in bypassed]


def skip_unstarted(stage: StageExecution, end_time: int) -> bool:
    """Skip *stage* unless it has started since the jump was read. True if it has started."""
    if stage.status != WorkflowStatus.NOT_STARTED:
        return True
    reset_stage_to_skipped(stage, end_time)
    return False


def pass_over(stage: StageExecution, end_time: int) -> bool:
    """Skip *stage*, or let a multi-merge stage that has started make no further run. True if it has started."""
    if is_unstarted(stage):
        reset_stage_to_skipped(stage, end_time)
        return False
    if stage.join_type == JoinType.MULTI_MERGE:
        due = stage.context.get(MM_DUE) if is_armed(stage) else None
        for ref_id in sorted(stage.requisite_stage_ref_ids - {due}):
            consume(stage, ref_id)
        if stage.status.is_complete:
            stage.context.pop(MM_OPEN, None)
    return True
