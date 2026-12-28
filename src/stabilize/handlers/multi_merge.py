"""Firing a multi-merge stage again for an upstream it has not fired for, and keeping it open until then (WCP-8)."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from stabilize.dag.concurrency import mutex_claim
from stabilize.dag.edges import PRUNED
from stabilize.dag.merge import LAST_OUTPUTS
from stabilize.dag.multi_merge import (
    MM_CONSUMED,
    MM_DUE,
    MM_FIRINGS,
    MM_OPEN,
    MM_TRIGGER,
    consume,
    is_open,
    multi_merge_candidates,
    unfired,
)
from stabilize.dag.startable import can_fire_more, closes
from stabilize.handlers.jump_to_stage.reset import reset_stage_for_retry, reset_tasks
from stabilize.handlers.reentry import kept_and_removed, stored
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import StartStage

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.persistence.store.transaction import StoreTransaction

logger = logging.getLogger(__name__)


def next_firing(stage: StageExecution, trigger: str = "") -> StartStage:
    """The message on which a multi-merge stage fires again, or lets the stages behind it start."""
    return StartStage(
        execution_type=stage.execution.type.value,
        execution_id=stage.execution.id,
        stage_id=stage.id,
        triggering_upstream_ref_id=trigger,
    )


def may_fire_more(repository: WorkflowStore, stage: StageExecution, upstreams: list[StageExecution]) -> bool:
    """Whether an upstream that *stage* has not fired for has completed or can still complete."""
    left = unfired(stage, upstreams)
    if any(upstream.status != WorkflowStatus.NOT_STARTED for upstream in left):
        return True
    return bool(left) and can_fire_more(stage, repository.retrieve(stage.execution.id).stages)


def closing_merges(repository: WorkflowStore, execution_id: str, upstreams: list[StageExecution]) -> list[StartStage]:
    """The messages that let the stages behind go on for each open merge in *upstreams* that cannot fire any more."""
    merges = {upstream.ref_id for upstream in upstreams if is_open(upstream)}
    if not merges:
        return []
    read = repository.retrieve(execution_id)
    return [next_firing(one) for one in read.stages if one.ref_id in merges and closes(one, read.stages)]


def stays_open(repository: WorkflowStore, stage: StageExecution) -> bool:
    """Record on a multi-merge stage whose run ends whether an upstream can still start another run."""
    if stage.join_type != JoinType.MULTI_MERGE:
        return False
    stage.context.pop(MM_OPEN, None)
    stage.context.pop(MM_DUE, None)
    if stage.context.get(PRUNED):
        return False
    upstreams = repository.get_upstream_stages(stage.execution.id, stage.ref_id) or []
    if not may_fire_more(repository, stage, upstreams):
        return False
    stage.context[MM_OPEN] = True
    return True


def leave_out(stage: StageExecution, trigger: str) -> None:
    """Record that the run for *trigger* was skipped. The status and outputs of the last run stay."""
    consume(stage, trigger)
    skipped = {"trigger": trigger, "status": WorkflowStatus.SKIPPED.name, "outputs": {}}
    stage.context[MM_FIRINGS] = [*(stage.context.get(MM_FIRINGS) or ()), skipped]


def _in_order(firings: list[dict[str, Any]], stage: StageExecution) -> list[dict[str, Any]]:
    consumed = list(stage.context.get(MM_CONSUMED) or ())
    return sorted(firings, key=lambda f: consumed.index(f["trigger"]) if f.get("trigger") in consumed else -1)


def rearm(handler: Any, txn: StoreTransaction, stage: StageExecution, upstreams: list[StageExecution]) -> bool:
    """Re-arm a completed multi-merge stage for its next upstream, inside *txn*. True if re-armed.

    Archives the firing that completed, then resets the row and its synthetic stages in place and releases
    the mutex, and every claim of the synthetic stages. A deferred choice stays decided. The status
    assignment is direct because VALID_TRANSITIONS has no edge out of SUCCEEDED; reset_stage_for_retry sets
    the same precedent.
    """
    candidates = multi_merge_candidates(stage, upstreams)
    if not candidates:
        return False
    execution = stage.execution

    firings = list(stage.context.get(MM_FIRINGS) or ())
    firings.append(
        {
            "trigger": stage.context.pop(MM_TRIGGER, None),
            "status": stage.status.name,
            "outputs": dict(stage.outputs or {}),
        }
    )
    stage.context[MM_FIRINGS] = _in_order(firings, stage)
    stage.context.pop(MM_OPEN, None)
    stage.context[MM_DUE] = candidates[0]
    stage.context[LAST_OUTPUTS] = {"outputs": dict(stage.outputs or {}), "readers": None}

    completed_with = stage.status
    stage.status = WorkflowStatus.NOT_STARTED
    stage.start_time = None
    stage.end_time = None
    stage.outputs = {}
    reset_tasks(stage, handler.task_registry)
    txn.discard_signals(execution.id, stage.ref_id)
    if stage.mutex_key:
        txn.release_claim(execution.id, mutex_claim(stage.mutex_key), stage.id)

    kept, removed = kept_and_removed(stored(handler.repository, execution.id), stage.id)
    for child in kept:
        child.execution = execution
        child_completed_with = child.status
        reset_stage_for_retry(child, task_registry=handler.task_registry)
        txn.release_claims(execution.id, child.id)
        txn.discard_signals(execution.id, child.ref_id)
        txn.store_stage(child)
        handler.record_stage_change(child, child_completed_with)
    for child in removed:
        txn.discard_signals(execution.id, child.ref_id)
        txn.remove_stage(child.id)
    stage.context.pop("_on_failure_planned", None)

    txn.store_stage(stage)
    handler.record_stage_change(stage, completed_with)
    txn.push_message(next_firing(stage, candidates[0]))
    logger.info(
        "Multi-merge %s re-armed for upstream %s (%d firing(s) so far)",
        stage.name,
        candidates[0],
        len(firings),
    )
    return True
