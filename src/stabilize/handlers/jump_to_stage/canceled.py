"""Cancels and failures that a jump must not undo: of its stage and its parents, or of a stage that it resets."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.concurrency import cancel_claim
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import CancelStage

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store import StoreTransaction
    from stabilize.queue.messages import JumpToStage


class SourceCanceled(Exception):  # noqa: N818
    """Raised inside the transaction of a jump whose stage, or a parent of it, has ended since the jump was read."""


class SiblingFailed(Exception):  # noqa: N818
    """Raised inside the transaction of a jump when a stage beside the jumping one has failed since it was read."""


def has_left(stage: StageExecution, source_id: str) -> bool:
    """True when the end of *stage*, the source of a jump or a parent of it, leaves the jump without effect."""
    if stage.id == source_id:
        return stage.status in {WorkflowStatus.CANCELED, WorkflowStatus.SKIPPED}
    return stage.status.is_complete


def is_requested(txn: StoreTransaction, message: JumpToStage, stage_id: str) -> bool:
    """True when a region cancel has asked for the end of the stage and the stage has not handled it yet."""
    return txn.claim_owner(message.execution_id, cancel_claim(stage_id)) is not None


def require_live(txn: StoreTransaction, message: JumpToStage, stage: StageExecution) -> None:
    if has_left(stage, message.stage_id) or is_requested(txn, message, stage.id):
        raise SourceCanceled


def cancel_of(message: JumpToStage, stage_id: str) -> CancelStage:
    return CancelStage(execution_type=message.execution_type, execution_id=message.execution_id, stage_id=stage_id)


def ask_again(txn: StoreTransaction, message: JumpToStage, stage_id: str) -> None:
    """Request the cancel of a stage once more, after a jump has deleted its messages and claims."""
    txn.acquire_claim(message.execution_id, cancel_claim(stage_id), stage_id)
    txn.push_message(cancel_of(message, stage_id))
