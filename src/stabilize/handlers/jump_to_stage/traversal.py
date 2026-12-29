"""DAG traversal utilities for jump operations."""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING

from stabilize.dag.startable import by_ref_id, has_begun

if TYPE_CHECKING:
    from collections.abc import Iterable
    from collections.abc import Set as AbstractSet

    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow


def _dependents(execution: Workflow) -> dict[str, list[StageExecution]]:
    """The stages that name each ref_id as a requisite."""
    dependents: dict[str, list[StageExecution]] = defaultdict(list)
    for stage in execution.stages:
        for ref_id in stage.requisite_stage_ref_ids:
            dependents[ref_id].append(stage)
    return dependents


def get_downstream_stages(
    execution: Workflow,
    target_ref_id: str,
) -> list[StageExecution]:
    """Get all stages that depend on the target stage (directly or transitively).

    WARNING: This performs a naive transitive closure that does NOT respect
    fan-in boundaries. A fan-in stage (with multiple upstream branches) will
    be included even if only one of its upstreams is in the target's
    downstream chain. For reset/skip operations, use
    ``get_resettable_downstream_stages`` or ``get_skippable_downstream_stages``
    instead.

    Args:
        execution: The workflow execution containing all stages
        target_ref_id: The ref_id of the target stage

    Returns:
        List of stages that depend on the target (directly or transitively)
    """
    dependents = _dependents(execution)
    downstream: list[StageExecution] = []
    visited: set[str] = set()
    pending = [target_ref_id]
    while pending:
        for stage in dependents.get(pending.pop(), ()):
            if stage.ref_id not in visited:
                visited.add(stage.ref_id)
                downstream.append(stage)
                pending.append(stage.ref_id)
    return downstream


def _path_between(execution: Workflow, target_ref_id: str, source_ref_id: str) -> list[StageExecution]:
    """The stages downstream of the target that the source depends on, and the source, when the target is upstream."""
    downstream = get_downstream_stages(execution, target_ref_id)
    requisites = {stage.ref_id: stage.requisite_stage_ref_ids for stage in downstream}
    if source_ref_id not in requisites:
        return []
    on_path = {source_ref_id}
    pending = [source_ref_id]
    while pending:
        for ref_id in requisites[pending.pop()]:
            if ref_id in requisites and ref_id not in on_path:
                on_path.add(ref_id)
                pending.append(ref_id)
    return [stage for stage in downstream if stage.ref_id in on_path]


def _enclosed_by(execution: Workflow, scope: Iterable[str]) -> list[StageExecution]:
    """The stages whose requisites all lie in *scope* or among the stages returned."""
    dependents = _dependents(execution)
    enclosed: list[StageExecution] = []
    known = set(scope)
    outside: dict[str, int] = {}
    pending = list(known)
    while pending:
        for stage in dependents.get(pending.pop(), ()):
            if stage.ref_id in known:
                continue
            left = outside.get(stage.ref_id, len(stage.requisite_stage_ref_ids)) - 1
            outside[stage.ref_id] = left
            if left == 0:
                known.add(stage.ref_id)
                enclosed.append(stage)
                pending.append(stage.ref_id)
    return enclosed


def readers_outside(execution: Workflow, scope: AbstractSet[str]) -> dict[str, set[str]]:
    """For each stage in *scope*, the stages outside it that have begun and depend on it directly or through *scope*."""
    requisites = {stage.ref_id: stage.requisite_stage_ref_ids for stage in execution.stages}
    readers: dict[str, set[str]] = defaultdict(set)
    known = by_ref_id(execution.stages)
    for stage in execution.stages:
        if stage.ref_id in scope or not has_begun(stage, known):
            continue
        pending = [stage.ref_id]
        while pending:
            for ref_id in requisites.get(pending.pop(), set()) & scope:
                if stage.ref_id not in readers[ref_id]:
                    readers[ref_id].add(stage.ref_id)
                    pending.append(ref_id)
    return readers


def get_resettable_downstream_stages(
    execution: Workflow,
    target_ref_id: str,
    source_ref_id: str | None = None,
) -> list[StageExecution]:
    """Get the stages a backward jump resets besides its target.

    Every stage on the path from the target to the source is included. Any other
    stage is included only if all of its prerequisites are in the reset scope, so
    a fan-in stage off that path keeps its result when one of its upstreams is
    not run again.

    Args:
        execution: The workflow execution containing all stages
        target_ref_id: The ref_id of the jump target stage
        source_ref_id: The ref_id of the stage that jumps; without it no path is added

    Returns:
        List of downstream stages to reset (excludes the target itself)
    """
    path = _path_between(execution, target_ref_id, source_ref_id) if source_ref_id is not None else []
    return [*path, *_enclosed_by(execution, {target_ref_id, *(stage.ref_id for stage in path)})]


def get_skippable_downstream_stages(
    execution: Workflow,
    source_ref_id: str,
) -> list[StageExecution]:
    """Get downstream stages that can be safely skipped for a forward jump.

    Like ``get_resettable_downstream_stages``, this respects fan-in
    boundaries. A stage is only considered skippable if ALL of its
    prerequisite stages are within the skip scope.

    Args:
        execution: The workflow execution containing all stages
        source_ref_id: The ref_id of the source stage (jumping from)

    Returns:
        List of downstream stages safe to skip (excludes the source itself)
    """
    return _enclosed_by(execution, {source_ref_id})


def get_skipped_stages(
    execution: Workflow,
    source_stage: StageExecution,
    target_stage: StageExecution,
) -> list[StageExecution]:
    """Get stages that should be skipped when jumping forward.

    These are stages that are exclusively downstream of the source
    (all their upstreams are in the source's downstream chain) but are
    NOT the target or in the target's downstream chain.

    Fan-in stages with upstream dependencies outside the source's
    downstream chain are automatically excluded.

    Args:
        execution: The workflow execution containing all stages
        source_stage: The stage jumping from
        target_stage: The stage jumping to

    Returns:
        List of stages to mark as SKIPPED
    """
    source_downstream = {s.ref_id for s in get_skippable_downstream_stages(execution, source_stage.ref_id)}

    # Get target and all stages downstream of target
    target_chain = {target_stage.ref_id}
    for s in get_downstream_stages(execution, target_stage.ref_id):
        target_chain.add(s.ref_id)

    # Skipped = downstream of source BUT NOT in target chain
    skipped_ref_ids = source_downstream - target_chain

    return [s for s in execution.stages if s.ref_id in skipped_ref_ids]


def get_released_stages(
    execution: Workflow,
    source_stage: StageExecution,
    target_stage: StageExecution | None,
    skipped: Iterable[StageExecution],
) -> list[StageExecution]:
    """The stages a forward jump leaves to start: behind the source or a skipped stage, but not behind the target.

    Without *target_stage*, which is for a target that the jump does not run, those behind the target are included.
    """
    passed = {source_stage.ref_id, *(stage.ref_id for stage in skipped)}
    behind_target: set[str] = set()
    if target_stage is not None:
        behind_target = {target_stage.ref_id}
        behind_target.update(s.ref_id for s in get_downstream_stages(execution, target_stage.ref_id))
    return [
        stage
        for stage in execution.stages
        if stage.ref_id not in passed and stage.ref_id not in behind_target and stage.requisite_stage_ref_ids & passed
    ]
