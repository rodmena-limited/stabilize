"""Which stages cannot start while others have not completed."""

from __future__ import annotations

from collections import defaultdict, deque
from typing import TYPE_CHECKING

from stabilize.dag.edges import JUMP_BYPASS, is_dead_edge
from stabilize.dag.multi_merge import has_passed, unfired
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from stabilize.models.stage import StageExecution


def is_gated(stage: StageExecution) -> bool:
    return bool(stage.milestone_ref_id) and bool(stage.milestone_status)


def held_by(seeds: set[str], stages: Sequence[StageExecution]) -> set[str]:
    """The seeds, and every NOT_STARTED stage that cannot start while no seed completes."""
    return _held(seeds, stages, through_gates=True, merges_wait=False)


def cut_off(stages: Sequence[StageExecution]) -> set[str]:
    """The halted stages, and those that can never start because of one.

    A stage whose milestone is among them is not: it is skipped, and the stages behind it go on.
    """
    halted = {stage.ref_id for stage in stages if stage.status.is_halt}
    return _held(halted, stages, through_gates=False, merges_wait=False) if halted else set()


def cut_off_by(stage: StageExecution, stages: Sequence[StageExecution]) -> set[str]:
    """*stage*, which has halted, and the stages that it alone keeps from their start."""
    return _held({stage.ref_id}, stages, through_gates=False, merges_wait=False)


def waiting_for(stage: StageExecution, stages: Sequence[StageExecution]) -> set[str]:
    """*stage* and the stages that cannot start before it has completed, as long as it still can."""
    return _held({stage.ref_id}, stages, through_gates=True, merges_wait=True)


def _held(seeds: set[str], stages: Sequence[StageExecution], *, through_gates: bool, merges_wait: bool) -> set[str]:
    """The seeds, and every NOT_STARTED stage that cannot start while no seed completes.

    With *merges_wait* a multi-merge stage does not let the stages behind it start while an upstream that can
    still start it waits for a seed.
    """
    known = {stage.ref_id: stage for stage in stages}
    dependents: dict[str, list[StageExecution]] = defaultdict(list)
    for stage in stages:
        if stage.status != WorkflowStatus.NOT_STARTED and not (merges_wait and _can_run_again(stage)):
            continue
        for ref_id in stage.requisite_stage_ref_ids:
            dependents[ref_id].append(stage)
        if through_gates and _waits_on_milestone(stage):
            dependents[str(stage.milestone_ref_id)].append(stage)
    held = set(seeds)
    blocks = set(seeds)
    pending = deque(seeds)
    while pending:
        for stage in dependents.get(pending.popleft(), ()):
            if stage.ref_id in held:
                continue
            if stage.status == WorkflowStatus.NOT_STARTED and _cannot_start(stage, held, blocks, known, through_gates):
                held.add(stage.ref_id)
            elif stage.ref_id in blocks or not (merges_wait and _waits_for_more(stage, blocks, known)):
                continue
            blocks.add(stage.ref_id)
            pending.append(stage.ref_id)
    return held


def _waits_on_milestone(stage: StageExecution) -> bool:
    return is_gated(stage) and stage.milestone_status != WorkflowStatus.NOT_STARTED.name


def _can_run_again(stage: StageExecution) -> bool:
    return stage.join_type == JoinType.MULTI_MERGE and not stage.status.is_halt and not has_passed(stage)


def _waits_for_more(stage: StageExecution, blocks: set[str], known: Mapping[str, StageExecution]) -> bool:
    if stage.join_type != JoinType.MULTI_MERGE:
        return False
    upstreams = [known[ref_id] for ref_id in stage.requisite_stage_ref_ids if ref_id in known]
    return any(upstream.ref_id in blocks for upstream in unfired(stage, upstreams))


def _cannot_start(
    stage: StageExecution,
    held: set[str],
    blocks: set[str],
    known: Mapping[str, StageExecution],
    through_gates: bool,
) -> bool:
    if through_gates and _waits_on_milestone(stage) and stage.milestone_ref_id in held:
        return True
    if stage.context.get(JUMP_BYPASS):
        return False
    upstreams = [known[ref_id] for ref_id in stage.requisite_stage_ref_ids if ref_id in known]
    live = [upstream.ref_id for upstream in upstreams if not is_dead_edge(stage, upstream)]
    stuck = sum(ref_id in blocks for ref_id in live)
    if not stuck:
        return False
    if stage.join_type == JoinType.OR:
        activated = stage.context.get("_activated_branches")
        return activated is None or any(ref_id in blocks for ref_id in live if ref_id in activated)
    if stage.join_type == JoinType.AND or (stage.join_type == JoinType.N_OF_M and stage.join_threshold <= 0):
        return True
    needed = stage.join_threshold if stage.join_type == JoinType.N_OF_M else 1
    return len(live) - stuck < needed
