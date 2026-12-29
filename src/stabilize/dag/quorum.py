"""Discriminators (WCP-9) and N-of-M joins (WCP-30) that too few branches can reach."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.dynamic_parent import can_add_upstreams, is_open_dynamic_parent
from stabilize.dag.edges import JUMP_BYPASS, is_dead_edge
from stabilize.dag.held import cut_off, cut_off_by, waiting_for
from stabilize.dag.multi_merge import has_passed
from stabilize.dag.withdrawn import with_whole_regions
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence

    from stabilize.models.stage import StageExecution


def needed_branches(stage: StageExecution) -> int:
    """How many branches have to reach a discriminator or an N-of-M join; 0 for every other stage."""
    if stage.join_type == JoinType.DISCRIMINATOR:
        return 1
    return max(stage.join_threshold, 0) if stage.join_type == JoinType.N_OF_M else 0


def misses_quorum(stage: StageExecution, stages: Sequence[StageExecution]) -> bool:
    """True for a join that too few branches can reach, once one has reached it or none can any more.

    A join is not missed when one stopped stage alone keeps every branch from it: the part of the workflow
    behind that stage does not run. A join of a canceled region is not missed either.
    """
    return _is_undecided(stage) and any(missed.ref_id == stage.ref_id for missed in missed_joins(stages))


def missed_joins(stages: Sequence[StageExecution]) -> list[StageExecution]:
    """The joins among *stages* for which ``misses_quorum`` is true."""
    if not any(_is_undecided(stage) for stage in stages):
        return []
    stages = with_whole_regions(stages)
    undecided = [stage for stage in stages if _is_undecided(stage)]
    known, lost = _by_ref_id(stages), cut_off(stages)
    return [stage for stage in undecided if _is_missed(stage, stages, known, lost)]


def _is_missed(
    stage: StageExecution,
    stages: Sequence[StageExecution],
    known: Mapping[str, StageExecution],
    lost: Collection[str],
) -> bool:
    live = _branches(stage, known, lost)
    arriving = _arriving(live, lost)
    if not arriving:
        return _fell_out_apart(live, stages, known)
    return any(has_passed(branch) for branch in live) and len(arriving) < needed_branches(stage)


def joins_that_will_fail(gated: StageExecution, stages: Sequence[StageExecution]) -> set[str]:
    """The joins that too few branches can reach, and that one reaches without waiting for *gated*."""
    if not any(_is_undecided(stage) for stage in stages):
        return set()
    stages = with_whole_regions(stages)
    undecided = [stage for stage in stages if _is_undecided(stage)]
    known, lost = _by_ref_id(stages), cut_off(stages)
    behind = waiting_for(gated, stages)
    failing = set()
    for stage in undecided:
        live = _branches(stage, known, lost)
        arriving = _arriving(live, lost)
        if not arriving:
            fails = _fell_out_apart(live, stages, known)
        else:
            fails = len(arriving) < needed_branches(stage) and any(one.ref_id not in behind for one in arriving)
        if fails:
            failing.add(stage.ref_id)
    return failing


def _fell_out_apart(
    branches: list[StageExecution], stages: Sequence[StageExecution], known: Mapping[str, StageExecution]
) -> bool:
    """True when no branch can arrive, one of the stages that stopped them ended STOPPED, and no single stage did it."""
    refs = {branch.ref_id for branch in branches}
    if not refs:
        return False
    if any(branch.status == WorkflowStatus.STOPPED for branch in branches):
        return True
    before_the_first = _with_ancestors(branches[0], known)
    if any(refs <= cut_off_by(stage, stages) for stage in before_the_first if stage.status.is_halt):
        return False
    return any(refs & cut_off_by(stage, stages) for stage in stages if stage.status == WorkflowStatus.STOPPED)


def _with_ancestors(stage: StageExecution, known: Mapping[str, StageExecution]) -> list[StageExecution]:
    found = {stage.ref_id: stage}
    pending = [stage]
    while pending:
        for ref_id in pending.pop().requisite_stage_ref_ids:
            if ref_id in known and ref_id not in found:
                found[ref_id] = known[ref_id]
                pending.append(known[ref_id])
    return list(found.values())


def _by_ref_id(stages: Sequence[StageExecution]) -> dict[str, StageExecution]:
    return {stage.ref_id: stage for stage in stages}


def _is_undecided(stage: StageExecution) -> bool:
    """True for a discriminator or an N-of-M join that has not started and that its branches have to start."""
    if not needed_branches(stage) or stage.parent_stage_id is not None:
        return False
    return stage.status == WorkflowStatus.NOT_STARTED and not (
        stage.context.get(JUMP_BYPASS) or stage.context.get("_join_fired")
    )


def _branches(
    stage: StageExecution, known: Mapping[str, StageExecution], lost: Collection[str]
) -> list[StageExecution]:
    """The live upstreams of an undecided join; none while instances can be added to one."""
    live = [
        known[ref_id]
        for ref_id in sorted(stage.requisite_stage_ref_ids)
        if ref_id in known
        and not is_dead_edge(stage, known[ref_id])
        and not is_open_dynamic_parent(stage, known[ref_id])
    ]
    return [] if any(can_add_upstreams(upstream) and upstream.ref_id not in lost for upstream in live) else live


def _arriving(branches: list[StageExecution], lost: Collection[str]) -> list[StageExecution]:
    """The branches that have reached the join, or still can."""
    return [branch for branch in branches if has_passed(branch) or branch.ref_id not in lost]
