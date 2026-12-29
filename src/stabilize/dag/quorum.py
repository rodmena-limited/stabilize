"""Discriminators (WCP-9) and N-of-M joins (WCP-30) that too few branches can reach."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.dynamic_parent import can_add_upstreams, is_open_dynamic_parent
from stabilize.dag.edges import JUMP_BYPASS, is_dead_edge
from stabilize.dag.held import cut_off, cut_off_by, waiting_for
from stabilize.dag.multi_merge import has_passed
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from stabilize.models.stage import StageExecution


def needed_branches(stage: StageExecution) -> int:
    """How many branches have to reach a discriminator or an N-of-M join; 0 for every other stage."""
    if stage.join_type == JoinType.DISCRIMINATOR:
        return 1
    return max(stage.join_threshold, 0) if stage.join_type == JoinType.N_OF_M else 0


def misses_quorum(stage: StageExecution, stages: Sequence[StageExecution]) -> bool:
    """True for a join that too few branches can reach, once one has reached it or none can any more.

    A join is not missed when one stopped stage alone keeps every branch from it: the part of the workflow
    behind that stage does not run.
    """
    lost = cut_off(stages)
    live = _branches(stage, stages, lost)
    arriving = _arriving(live, lost)
    if not arriving:
        return _fell_out_apart(live, stages)
    return any(has_passed(branch) for branch in live) and len(arriving) < needed_branches(stage)


def joins_that_will_fail(gated: StageExecution, stages: Sequence[StageExecution]) -> set[str]:
    """The joins that too few branches can reach, and that one reaches without waiting for *gated*."""
    lost = cut_off(stages)
    behind = waiting_for(gated, stages)
    failing = set()
    for stage in stages:
        live = _branches(stage, stages, lost)
        arriving = _arriving(live, lost)
        if not arriving:
            fails = _fell_out_apart(live, stages)
        else:
            fails = len(arriving) < needed_branches(stage) and any(one.ref_id not in behind for one in arriving)
        if fails:
            failing.add(stage.ref_id)
    return failing


def _fell_out_apart(branches: list[StageExecution], stages: Sequence[StageExecution]) -> bool:
    """True when no branch can arrive, one of the stages that stopped them ended STOPPED, and no single stage did it."""
    refs = {branch.ref_id for branch in branches}
    if not refs:
        return False
    if any(branch.status == WorkflowStatus.STOPPED for branch in branches):
        return True
    kept = [(stage.status, refs & cut_off_by(stage, stages)) for stage in stages if stage.status.is_halt]
    return any(status == WorkflowStatus.STOPPED and own for status, own in kept) and all(own != refs for _, own in kept)


def _branches(stage: StageExecution, stages: Sequence[StageExecution], lost: Collection[str]) -> list[StageExecution]:
    """The live upstreams of a counting join that has not started; none while instances can be added to one."""
    if not needed_branches(stage) or stage.parent_stage_id is not None:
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
