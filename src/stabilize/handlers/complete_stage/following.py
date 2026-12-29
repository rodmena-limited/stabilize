"""What a stage that has completed starts: the stages behind it, its parent, or the end of the workflow."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from stabilize.dag.edges import PRUNED_FROM
from stabilize.queue.messages import CompleteWorkflow, ContinueParentStage, StartStage

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store.transaction import StoreTransaction

logger = logging.getLogger(__name__)


@dataclass
class Following:
    """The stages behind one that completed: those its split chose, and those it left out."""

    activated: list[StageExecution] = field(default_factory=list)
    left_out: list[StageExecution] = field(default_factory=list)


def what_follows(handler: Any, stage: StageExecution, *, split: bool = True) -> Following:
    """The stages behind *stage*. Without *split* its conditions are not evaluated and all of them follow."""
    downstream = handler.repository.get_downstream_stages(stage.execution.id, stage.ref_id)
    if not split:
        return Following(downstream)
    return Following(*handler._apply_split_logic(stage, downstream))


def start_following(txn: StoreTransaction, stage: StageExecution, following: Following) -> None:
    """Start the stages behind *stage* inside *txn*, or drive its parent or the workflow when there are none."""
    execution = stage.execution
    kind = execution.type.value
    logger.debug(
        "Stage %s is followed by %d stage(s), and its split left out %d; parent=%s",
        stage.name,
        len(following.activated),
        len(following.left_out),
        stage.parent_stage_id,
    )
    for downstream in following.left_out:
        dead_edges = set(downstream.context.get(PRUNED_FROM) or ())
        dead_edges.add(stage.ref_id)
        downstream.context[PRUNED_FROM] = sorted(dead_edges)
        txn.store_stage(downstream)
    behind = [*following.activated, *following.left_out]
    for downstream in behind:
        txn.push_message(StartStage(execution_type=kind, execution_id=execution.id, stage_id=downstream.id))
    if behind:
        return
    if stage.synthetic_stage_owner is None:
        txn.push_message(CompleteWorkflow(execution_type=kind, execution_id=execution.id))
    elif stage.parent_stage_id:
        logger.info("Pushing ContinueParentStage for parent %s from child %s", stage.parent_stage_id, stage.name)
        txn.push_message(
            ContinueParentStage(
                execution_type=kind,
                execution_id=execution.id,
                stage_id=stage.parent_stage_id,
                phase=stage.synthetic_stage_owner,
            )
        )
