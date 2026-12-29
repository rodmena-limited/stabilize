"""The SUCCEEDED / FAILED_CONTINUE / SKIPPED completion: store, mark, and fan out in one transaction."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.errors import ConcurrencyError
from stabilize.handlers.complete_stage.following import Following, start_following, what_follows
from stabilize.handlers.live_children import cancel_messages
from stabilize.handlers.multi_merge import next_firing, stays_open
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import CompleteStage, CompleteWorkflow
from stabilize.stages.dynamic_instance import INSTANCE_COUNT
from stabilize.stages.runtime_instances import add_counted_instances

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution


def _any(handler: object) -> Any:
    return handler


class CompleteStageFanOutMixin:
    """Completes a stage and starts what follows it, retrying the whole transaction on a version conflict."""

    def _complete_and_fan_out(self, stage: StageExecution, status: WorkflowStatus, message: CompleteStage) -> None:
        self_: Any = self
        self_.retry_on_concurrency_error(
            lambda: self._fan_out_once(stage, status, message),
            f"completing stage {stage.id}",
        )

    def _fan_out_once(self, stage: StageExecution, status: WorkflowStatus, message: CompleteStage) -> None:
        handler = _any(self)
        counted = stage.context.get(INSTANCE_COUNT)
        try:
            with handler.repository.transaction(handler.queue) as txn:
                self._fan_out_in(txn, stage, status, message)
        except ConcurrencyError:
            stage.context.pop(INSTANCE_COUNT, None)
            if counted is not None:
                stage.context[INSTANCE_COUNT] = counted
            raise

    def _halt_in(self, txn: Any, stage: StageExecution, status: WorkflowStatus, message: CompleteStage) -> None:
        """A halted stage: store it, mark the delivery, cancel its children and complete the workflow or the parent."""
        handler = _any(self)
        txn.store_stage(stage)
        handler.record_stage_end(stage)
        handler.mark_in(txn, message, "CompleteStage")
        for cancel in cancel_messages(stage, message):
            txn.push_message(cancel)
        if stage.synthetic_stage_owner is None or stage.parent_stage_id is None:
            txn.push_message(
                CompleteWorkflow(
                    execution_type=message.execution_type,
                    execution_id=message.execution_id,
                )
            )
        else:
            txn.push_message(
                CompleteStage(
                    execution_type=message.execution_type,
                    execution_id=message.execution_id,
                    stage_id=stage.parent_stage_id,
                )
            )

    def _fan_out_in(self, txn: Any, stage: StageExecution, status: WorkflowStatus, message: CompleteStage) -> None:
        """Store the completed stage, mark the delivery and start what follows, inside *txn*.

        Behind a multi-merge stage that can run again nothing starts yet. It gets a StartStage of its own, which
        reads the upstreams after this commit.
        """
        handler = _any(self)
        more = stays_open(handler.repository, stage)
        following = Following() if more else what_follows(handler, stage)
        join = add_counted_instances(txn, stage, [*following.activated, *following.left_out])
        txn.store_stage(stage)
        handler.record_stage_end(stage)
        handler._update_join_tracking(stage, [one for one in following.activated if one is not join], txn)
        handler.mark_in(txn, message, "CompleteStage")
        if status == WorkflowStatus.FAILED_CONTINUE:
            for cancel in cancel_messages(stage, message):
                txn.push_message(cancel)
        if more:
            txn.push_message(next_firing(stage))
            return
        start_following(txn, stage, following)
