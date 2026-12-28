"""Joins that a jump back has reset while some of the stages before them stay completed."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.edges import JUMP_BYPASS, is_dead_edge
from stabilize.dag.held import cut_off
from stabilize.dag.multi_merge import has_passed
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence
    from collections.abc import Set as AbstractSet

    from stabilize.models.stage import StageExecution

REACHED_BEFORE = "_reached_before_jump"

_ENOUGH_WITHOUT_ALL = frozenset({JoinType.DISCRIMINATOR, JoinType.MULTI_MERGE, JoinType.N_OF_M})


def remember_arrivals(stage: StageExecution, passed: AbstractSet[str]) -> None:
    """Record in a join that a jump resets which of its upstreams have completed and do not run again."""
    arrived = sorted(stage.requisite_stage_ref_ids & passed)
    if arrived and stage.join_type in _ENOUGH_WITHOUT_ALL:
        stage.context[REACHED_BEFORE] = arrived


def _others(stage: StageExecution, upstreams: Iterable[StageExecution]) -> list[StageExecution]:
    before = stage.context.get(REACHED_BEFORE) or ()
    return [upstream for upstream in upstreams if upstream.ref_id not in before]


def waits_for_this_pass(stage: StageExecution, upstreams: Sequence[StageExecution]) -> bool:
    """True while none of the live *upstreams* has completed since the jump and one of them has not ended."""
    if not stage.context.get(REACHED_BEFORE):
        return False
    others = _others(stage, upstreams)
    return not any(has_passed(upstream) for upstream in others) and any(not u.status.is_halt for u in others)


def is_left_behind(stage: StageExecution, stages: Sequence[StageExecution]) -> bool:
    """True for a join that no upstream can reach since the jump, and that enough had reached before it."""
    if stage.status != WorkflowStatus.NOT_STARTED or not stage.context.get(REACHED_BEFORE):
        return False
    if stage.context.get(JUMP_BYPASS):
        return False
    upstreams = [u for u in stages if u.ref_id in stage.requisite_stage_ref_ids and not is_dead_edge(stage, u)]
    others = _others(stage, upstreams)
    if not others or not {upstream.ref_id for upstream in others} <= cut_off(stages):
        return False
    needed = stage.join_threshold if stage.join_type == JoinType.N_OF_M else 1
    return sum(has_passed(upstream) for upstream in upstreams) >= needed
