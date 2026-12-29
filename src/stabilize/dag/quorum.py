"""N-of-M joins that too few branches can reach (WCP-30)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.dynamic_parent import can_add_upstreams, is_open_dynamic_parent
from stabilize.dag.edges import JUMP_BYPASS, is_dead_edge
from stabilize.dag.held import cut_off, waiting_for
from stabilize.dag.multi_merge import has_passed
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from stabilize.models.stage import StageExecution


def misses_quorum(stage: StageExecution, stages: Sequence[StageExecution]) -> bool:
    """True for an N-of-M join that a branch has reached and that too few others can still reach."""
    lost = cut_off(stages)
    live = _branches(stage, stages, lost)
    if not any(has_passed(branch) for branch in live):
        return False
    return len(_arriving(live, lost)) < stage.join_threshold


def joins_that_will_fail(gated: StageExecution, stages: Sequence[StageExecution]) -> set[str]:
    """The N-of-M joins that too few branches can reach, and that one reaches without waiting for *gated*."""
    lost = cut_off(stages)
    behind = waiting_for(gated, stages)
    failing = set()
    for stage in stages:
        arriving = _arriving(_branches(stage, stages, lost), lost)
        if arriving and len(arriving) < stage.join_threshold and any(one.ref_id not in behind for one in arriving):
            failing.add(stage.ref_id)
    return failing


def _branches(stage: StageExecution, stages: Sequence[StageExecution], lost: Collection[str]) -> list[StageExecution]:
    """The live upstreams of an N-of-M join that has not started; none while instances can be added to one."""
    if stage.join_type != JoinType.N_OF_M or stage.join_threshold <= 0 or stage.parent_stage_id is not None:
        return []
    if stage.status != WorkflowStatus.NOT_STARTED or stage.context.get(JUMP_BYPASS) or stage.context.get("_join_fired"):
        return []
    live = [
        upstream
        for upstream in stages
        if upstream.ref_id in stage.requisite_stage_ref_ids
        and not is_dead_edge(stage, upstream)
        and not is_open_dynamic_parent(stage, upstream)
    ]
    return [] if any(can_add_upstreams(upstream) and upstream.ref_id not in lost for upstream in live) else live


def _arriving(branches: list[StageExecution], lost: Collection[str]) -> list[StageExecution]:
    """The branches that have reached the join, or still can."""
    return [branch for branch in branches if has_passed(branch) or branch.ref_id not in lost]
