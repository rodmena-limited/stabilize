"""Predicate-based readiness evaluation for stage execution.

Provides pure functions to evaluate whether a stage is ready to execute
based on its upstream dependencies. Join types:
- AND join (WCP-3): Wait for ALL upstreams
- OR join (WCP-7): Wait only for activated branches
- MULTI_MERGE (WCP-8): Fire once per upstream completion
- DISCRIMINATOR (WCP-9): Fire on first upstream, ignore rest
- N_OF_M (WCP-30): Fire when N upstreams complete

Usage:
    from stabilize.dag.readiness import evaluate_readiness, PredicatePhase
    result = evaluate_readiness(stage, upstream_stages)
    match result.phase:
        case PredicatePhase.READY:
            # Proceed with stage execution
            pass
        case PredicatePhase.NOT_READY:
            # Re-queue for later
            pass
        case PredicatePhase.SKIP:
            # Skip this stage
            pass
        case PredicatePhase.UNDEFINED:
            # Error during evaluation
            pass
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.dynamic_parent import can_add_upstreams, is_open_dynamic_parent
from stabilize.dag.edges import PRUNED, PRUNED_FROM, is_dead_edge
from stabilize.dag.multi_merge import (
    MM_CONSUMED,
    MM_FIRINGS,
    MM_TRIGGER,
    has_passed,
    is_open,
    multi_merge_candidates,
)
from stabilize.dag.passes import waits_for_this_pass
from stabilize.dag.readiness_types import PredicatePhase, ReadinessResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from stabilize.models.stage import StageExecution

__all__ = [
    "MM_CONSUMED",
    "MM_FIRINGS",
    "MM_TRIGGER",
    "PRUNED",
    "PRUNED_FROM",
    "PredicatePhase",
    "ReadinessResult",
    "check_recursive_failures",
    "evaluate_readiness",
    "is_dead_edge",
    "multi_merge_candidates",
]


def evaluate_readiness(
    stage: StageExecution,
    upstream_stages: Sequence[StageExecution | None],
    jump_bypass: bool = False,
) -> ReadinessResult:
    """Pure function: check if stage is ready to execute.

    Dispatches to the appropriate join-type evaluator based on stage.join_type.

    Args:
        stage: The stage being evaluated
        upstream_stages: The stages this stage depends on; None entries are ignored
        jump_bypass: If True, skip prerequisite checks (for dynamic routing)

    Returns:
        ReadinessResult with phase and supporting information.
    """
    from stabilize.models.stage import JoinType

    present = [u for u in upstream_stages if u is not None]

    # Early exit: jump bypass skips all prerequisite checks
    if jump_bypass:
        return ReadinessResult(
            phase=PredicatePhase.READY,
            reason="Jump bypass enabled, skipping prerequisite checks",
        )

    # No upstream dependencies = ready
    if not present:
        return ReadinessResult(
            phase=PredicatePhase.READY,
            reason="No upstream dependencies",
        )

    # Drop edges a split de-selected, and edges from stages that were
    # themselves pruned. Absence of a marker means live, so a graph written by
    # an earlier version behaves exactly as it did before.
    live_upstreams = [u for u in present if not is_dead_edge(stage, u)]

    if not live_upstreams:
        return ReadinessResult(
            phase=PredicatePhase.PRUNE,
            reason="No live upstream branch reaches this stage",
        )

    live_upstreams = [u for u in live_upstreams if not is_open_dynamic_parent(stage, u)]

    if not live_upstreams:
        return ReadinessResult(
            phase=PredicatePhase.READY,
            reason="Instance added at run time; its multi-instance parent has started",
        )

    if waits_for_this_pass(stage, live_upstreams):
        return ReadinessResult(
            phase=PredicatePhase.NOT_READY,
            reason="Reset by a jump, and no upstream has completed since",
            active_upstream_ids=[u.id for u in live_upstreams],
        )

    # Dispatch based on join type
    join_type = stage.join_type

    if join_type == JoinType.OR:
        return _evaluate_or_join(stage, live_upstreams)
    if join_type == JoinType.MULTI_MERGE:
        return _evaluate_multi_merge(stage, live_upstreams)
    if join_type == JoinType.DISCRIMINATOR:
        return _evaluate_discriminator(stage, live_upstreams)
    if join_type == JoinType.N_OF_M:
        return _evaluate_n_of_m(stage, live_upstreams)
    # Default: AND join
    return _evaluate_and_join(stage, live_upstreams)


def _evaluate_and_join(
    stage: StageExecution,
    upstream_stages: list[StageExecution],
) -> ReadinessResult:
    """AND-join (WCP-3): Wait for ALL upstreams to complete.

    Logic:
    1. If any upstream halted (TERMINAL/CANCELED/STOPPED), return SKIP
    2. If all upstreams have completed, return READY
    3. Otherwise, return NOT_READY
    """
    return _evaluate_all(upstream_stages, "")


def _evaluate_all(upstream_stages: list[StageExecution], chosen: str) -> ReadinessResult:
    """Wait for each of *upstream_stages*; *chosen* says in the reason which ones they are."""
    from stabilize.models.status import ACTIVE_STATUSES, HALT_STATUSES

    subject = f"{chosen} upstream stages".strip().capitalize()
    failed_ids = [upstream.id for upstream in upstream_stages if upstream.status in HALT_STATUSES]
    if failed_ids:
        return ReadinessResult(
            phase=PredicatePhase.SKIP,
            reason=f"{subject} halted: {', '.join(failed_ids)}",
            failed_upstream_ids=failed_ids,
        )

    not_complete = [upstream for upstream in upstream_stages if not has_passed(upstream)]
    if not not_complete:
        return ReadinessResult(
            phase=PredicatePhase.READY,
            reason=f"All {chosen} upstream stages complete".replace("  ", " "),
        )

    active_ids = [u.id for u in not_complete if u.status in ACTIVE_STATUSES or is_open(u)]
    if active_ids:
        return ReadinessResult(
            phase=PredicatePhase.NOT_READY,
            reason=f"{subject} still active: {', '.join(active_ids)}",
            active_upstream_ids=active_ids,
        )

    not_complete_ids = [upstream.id for upstream in not_complete]
    return ReadinessResult(
        phase=PredicatePhase.NOT_READY,
        reason=f"{subject} not complete: {', '.join(not_complete_ids)}",
        active_upstream_ids=not_complete_ids,
    )


def _evaluate_or_join(
    stage: StageExecution,
    upstream_stages: list[StageExecution],
) -> ReadinessResult:
    """OR-join (WCP-7): Wait only for branches activated by the paired OR-split.

    The paired OR-split records activated branch ref_ids in the join stage's
    context as '_activated_branches'. Only those upstreams are checked.
    If '_activated_branches' is not set, falls back to AND-join behavior.
    """
    activated_branches: list[str] | None = stage.context.get("_activated_branches")
    if activated_branches is None:
        return _evaluate_and_join(stage, upstream_stages)

    activated_set = set(activated_branches)
    relevant_upstreams = [u for u in upstream_stages if u.ref_id in activated_set]
    if not relevant_upstreams:
        return ReadinessResult(
            phase=PredicatePhase.READY,
            reason="No activated branches to wait for",
        )
    return _evaluate_all(relevant_upstreams, "activated")


def _evaluate_multi_merge(
    stage: StageExecution,
    upstream_stages: list[StageExecution],
) -> ReadinessResult:
    """Multi-merge (WCP-8): fire once per upstream completion.

    The caller records the upstreams it has fired for, and their completion does
    not trigger another firing. A stage that a jump has reset and that has no
    other upstream to fire for runs once.
    """
    from stabilize.models.status import HALT_STATUSES

    candidates = multi_merge_candidates(stage, upstream_stages)
    if candidates:
        return ReadinessResult(
            phase=PredicatePhase.READY,
            reason=f"Multi-merge: unconsumed upstream {candidates[0]} completed",
        )

    if all(u.status in HALT_STATUSES for u in upstream_stages):
        return ReadinessResult(
            phase=PredicatePhase.SKIP,
            reason="All upstream stages halted",
            failed_upstream_ids=[u.id for u in upstream_stages],
        )

    fired = stage.context.get(MM_TRIGGER) or stage.context.get(MM_FIRINGS)
    if not fired and all(u.status.is_complete and not is_open(u) for u in upstream_stages):
        return ReadinessResult(
            phase=PredicatePhase.READY,
            reason="Multi-merge: reset by a jump, and no upstream completes again",
        )

    return ReadinessResult(
        phase=PredicatePhase.NOT_READY,
        reason="No unconsumed upstream completion",
        active_upstream_ids=[u.id for u in upstream_stages],
    )


def _evaluate_discriminator(
    stage: StageExecution,
    upstream_stages: list[StageExecution],
) -> ReadinessResult:
    """Discriminator (WCP-9): Fire on first upstream completion, ignore rest.

    Uses '_join_fired' context flag to track if the discriminator has already
    fired. Returns SKIP for subsequent completions until all upstreams are done
    (reset).

    CONCURRENCY NOTE: This is a pure function that reads '_join_fired' from context.
    The CALLER is responsible for atomically setting '_join_fired=True' using
    store_stage(stage, expected_phase=...) AFTER this function returns READY and
    BEFORE proceeding with execution. Failure to do so will cause race conditions
    where multiple upstreams can fire the discriminator simultaneously.
    """
    from stabilize.models.status import HALT_STATUSES

    join_fired = stage.context.get("_join_fired", False)

    if join_fired:
        # Already fired - check if all upstreams are done (reset condition)
        all_done = all(u.status.is_complete for u in upstream_stages)
        if all_done:
            # Reset: clear the flag so discriminator can fire again
            # Caller should handle this
            return ReadinessResult(
                phase=PredicatePhase.NOT_READY,
                reason="Discriminator already fired, waiting for reset (all upstreams done)",
            )
        return ReadinessResult(
            phase=PredicatePhase.NOT_READY,
            reason="Discriminator already fired, ignoring subsequent completions",
        )

    # Not yet fired - check if any upstream has completed
    for upstream in upstream_stages:
        if has_passed(upstream):
            return ReadinessResult(
                phase=PredicatePhase.READY,
                reason=f"Discriminator: first upstream {upstream.id} completed",
            )

    # Check if all halted
    all_halted = all(u.status in HALT_STATUSES for u in upstream_stages)
    if all_halted:
        return ReadinessResult(
            phase=PredicatePhase.SKIP,
            reason="All upstream stages halted before discriminator fired",
            failed_upstream_ids=[u.id for u in upstream_stages],
        )

    return ReadinessResult(
        phase=PredicatePhase.NOT_READY,
        reason="Discriminator waiting for first upstream to complete",
        active_upstream_ids=[u.id for u in upstream_stages],
    )


def _evaluate_n_of_m(
    stage: StageExecution,
    upstream_stages: list[StageExecution],
) -> ReadinessResult:
    """N-of-M join (WCP-30): Fire when N of M upstreams complete.

    Uses stage.join_threshold as N. Tracks completed branches in
    '_completed_branches' context key.

    CONCURRENCY NOTE: This is a pure function that reads '_join_fired' from context.
    The CALLER is responsible for atomically setting '_join_fired=True' using
    store_stage(stage, expected_phase=...) AFTER this function returns READY and
    BEFORE proceeding with execution. Failure to do so will cause race conditions
    where multiple upstreams can fire the N-of-M join simultaneously.
    """
    from stabilize.models.status import HALT_STATUSES

    threshold = stage.join_threshold
    if threshold <= 0:
        # Invalid threshold, fall back to AND-join
        return _evaluate_and_join(stage, upstream_stages)

    join_fired = stage.context.get("_join_fired", False)
    if join_fired:
        return ReadinessResult(
            phase=PredicatePhase.NOT_READY,
            reason="N-of-M join already fired",
        )

    # Count completed upstreams
    completed_ids: list[str] = []
    failed_ids: list[str] = []
    active_ids: list[str] = []

    for upstream in upstream_stages:
        if has_passed(upstream):
            completed_ids.append(upstream.id)
        elif upstream.status in HALT_STATUSES:
            failed_ids.append(upstream.id)
        else:
            active_ids.append(upstream.id)

    if len(completed_ids) >= threshold:
        return ReadinessResult(
            phase=PredicatePhase.READY,
            reason=f"N-of-M join: {len(completed_ids)}/{threshold} upstreams complete",
        )

    # Check if threshold is still achievable
    remaining_possible = len(completed_ids) + len(active_ids)
    may_still_be_left_out = bool(active_ids) and not completed_ids and not failed_ids
    if (
        remaining_possible < threshold
        and not may_still_be_left_out
        and not any(can_add_upstreams(u) for u in upstream_stages)
    ):
        return ReadinessResult(
            phase=PredicatePhase.SKIP,
            reason=f"N-of-M join: only {remaining_possible} possible completions, need {threshold}",
            failed_upstream_ids=failed_ids,
        )

    if active_ids:
        return ReadinessResult(
            phase=PredicatePhase.NOT_READY,
            reason=f"N-of-M join: {len(completed_ids)}/{threshold} complete, waiting",
            active_upstream_ids=active_ids,
        )

    return ReadinessResult(
        phase=PredicatePhase.NOT_READY,
        reason=f"N-of-M join: {len(completed_ids)}/{threshold} complete, {len(failed_ids)} failed",
        active_upstream_ids=[],
    )


def check_recursive_failures(
    stage: StageExecution,
    upstream_stages: list[StageExecution],
) -> list[str]:
    """Check for halted upstreams recursively through NOT_STARTED stages.

    When an upstream stage is NOT_STARTED, we need to check if any of
    its upstreams have failed, as the failure may not have propagated yet.

    Args:
        stage: The stage being evaluated
        upstream_stages: List of direct upstream stages

    Returns:
        List of failed upstream stage IDs found recursively.
    """
    from stabilize.models.status import HALT_STATUSES, WorkflowStatus

    return [
        upstream.id
        for upstream in upstream_stages
        if upstream.status in HALT_STATUSES
        or (upstream.status == WorkflowStatus.NOT_STARTED and upstream.any_upstream_stages_failed())
    ]
