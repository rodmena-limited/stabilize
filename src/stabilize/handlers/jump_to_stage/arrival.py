"""What a jump finds at a target behind it: a stage that still waits, or one that another branch reached first."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from stabilize.dag.multi_merge import is_open
from stabilize.dag.startable import IN_PROGRESS
from stabilize.models.stage import StageExecution
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable

    from stabilize.models.workflow import Workflow

RESTARTED_AT = "_restarted_at"


class TargetStarted(Exception):  # noqa: N818
    """Raised inside the transaction of a jump when a stage that it resets has started since the jump was read."""


def with_parents(execution: Workflow, stage: StageExecution) -> list[StageExecution]:
    known = {one.id: one for one in execution.stages}
    found = [stage]
    while (parent := known.get(found[-1].parent_stage_id or "")) is not None:
        found.append(parent)
    return found


def _before(execution: Workflow, stage: StageExecution) -> list[StageExecution]:
    """The stages that *stage* or a parent of it requires, directly or through others."""
    known = {one.ref_id: one for one in execution.stages}
    found: dict[str, StageExecution] = {}
    pending = with_parents(execution, stage)
    while pending:
        for ref_id in pending.pop().requisite_stage_ref_ids & known.keys():
            if ref_id not in found:
                found[ref_id] = known[ref_id]
                pending.append(known[ref_id])
    return list(found.values())


def is_behind(execution: Workflow, source: StageExecution, target: StageExecution) -> bool:
    """True when *target* requires *source*, or a stage that *source* is a synthetic stage of."""
    before = {stage.id for stage in _before(execution, target)}
    return any(stage.id in before for stage in with_parents(execution, source))


def last_restart(execution: Workflow, source: StageExecution) -> int | None:
    """When *source*, or a stage before it, was last restarted. A later restart than the start of *source* is left out.

    A jump after a restart passes the time on to the stages that it runs again.
    """
    found = [int(stage.context.get(RESTARTED_AT) or 0) for stage in with_parents(execution, source)]
    for stage in _before(execution, source):
        restarted_at = int(stage.context.get(RESTARTED_AT) or 0)
        if source.start_time is None or restarted_at <= source.start_time:
            found.append(restarted_at)
    return max(found) or None


def is_firing(stage: StageExecution) -> bool:
    """True for a multi-merge stage in the middle of a run."""
    return stage.join_type == JoinType.MULTI_MERGE and stage.status in IN_PROGRESS


def _waits_or_is_old(stage: StageExecution, restarted_at: int | None) -> bool:
    """True when *stage* has not started, or when its last run is older than the restart that led to the jump."""
    if stage.status == WorkflowStatus.NOT_STARTED:
        return True
    began = stage.start_time if stage.start_time is not None else stage.end_time
    return restarted_at is not None and (began or 0) < restarted_at


def has_gone_on(target: StageExecution, restarted_at: int | None) -> bool:
    """True when the target of a jump has started or was skipped, unless that was before the restart.

    A multi-merge stage between two runs still waits for more.
    """
    return not _waits_or_is_old(target, restarted_at) and not is_open(target)


def old_followers(
    stages: Iterable[StageExecution], target: StageExecution, restarted_at: int | None
) -> list[StageExecution]:
    """Of *stages*, which follow *target* in the order of the graph, those that a jump after a restart runs again."""
    if restarted_at is None:
        return []
    scope = {target.ref_id}
    found: list[StageExecution] = []
    for stage in stages:
        if stage.requisite_stage_ref_ids <= scope and _waits_or_is_old(stage, restarted_at):
            scope.add(stage.ref_id)
            found.append(stage)
    return found


Mutation = Callable[[StageExecution], Any]


def _run_again(stage: StageExecution, mutate: Mutation, restarted_at: int | None) -> Any:
    result = mutate(stage)
    if restarted_at is not None:
        stage.context[RESTARTED_AT] = restarted_at
    return result


def reset_target(mutate: Mutation, restarted_at: int | None) -> Mutation:
    """*mutate* for the target of a jump, refused with TargetStarted when it has started since the jump was read."""

    def guarded(stage: StageExecution) -> Any:
        if is_firing(stage) or has_gone_on(stage, restarted_at):
            raise TargetStarted
        return _run_again(stage, mutate, restarted_at)

    return guarded


def reset_follower(mutate: Mutation, restarted_at: int | None) -> Mutation:
    """*mutate* for a stage behind the target, refused when it has started since the jump was read."""

    def guarded(stage: StageExecution) -> Any:
        if not _waits_or_is_old(stage, restarted_at):
            raise TargetStarted
        return _run_again(stage, mutate, restarted_at)

    return guarded
