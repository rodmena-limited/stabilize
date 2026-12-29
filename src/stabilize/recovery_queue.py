"""What recovery asks about the queued messages of a workflow, answered from one read of the queue."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.queue.pending_targets import PendingTargets

if TYPE_CHECKING:
    from stabilize.queue import Queue


class PendingView:
    """The questions recovery asks. A message that a worker is handling counts as queued."""

    def has_pending_message_for_task(self, task_id: str) -> bool:
        raise NotImplementedError

    def has_pending_message_for_stage(self, stage_id: str) -> bool:
        raise NotImplementedError

    def has_pending_message_for_execution(self, execution_id: str) -> bool:
        raise NotImplementedError

    def has_completion(self, execution_id: str) -> bool:
        """Whether a CompleteWorkflow is queued."""
        raise NotImplementedError

    def has_ending(self, execution_id: str) -> bool:
        """Whether a CancelWorkflow, a CancelStage or a CompleteWorkflow is queued."""
        raise NotImplementedError

    def has_stage_end(self, stage_id: str) -> bool:
        """Whether a CancelStage or a SkipStage is queued."""
        raise NotImplementedError

    def is_continued(self, stage_id: str) -> bool:
        """Whether a ContinueParentStage is queued."""
        raise NotImplementedError

    def has_signal(self, stage_id: str, row_id: int) -> bool:
        """Whether the message that delivers the stored signal *row_id* is queued."""
        raise NotImplementedError

    def has_wake(self, stage_id: str, token: str) -> bool:
        """Whether the wake with *token* is queued."""
        raise NotImplementedError


class QueueView(PendingView):
    """Answers from one read of the queue.

    A delayed poll of a task does not count as a message for the workflow, and a signal or a wake does not
    count as a message for its stage or workflow: neither replaces a message that was lost.
    """

    def __init__(self, targets: PendingTargets) -> None:
        self._targets = targets

    def has_pending_message_for_task(self, task_id: str) -> bool:
        return task_id in self._targets.tasks

    def has_pending_message_for_stage(self, stage_id: str) -> bool:
        return stage_id in self._targets.stages

    def has_pending_message_for_execution(self, execution_id: str) -> bool:
        return execution_id in self._targets.executions

    def has_completion(self, execution_id: str) -> bool:
        return execution_id in self._targets.completions

    def has_ending(self, execution_id: str) -> bool:
        return execution_id in self._targets.endings

    def has_stage_end(self, stage_id: str) -> bool:
        return stage_id in self._targets.stage_ends

    def is_continued(self, stage_id: str) -> bool:
        return stage_id in self._targets.continued

    def has_signal(self, stage_id: str, row_id: int) -> bool:
        return row_id in self._targets.signal_rows

    def has_wake(self, stage_id: str, token: str) -> bool:
        return token in self._targets.wakes


class LookupView(PendingView):
    """Answers from a queue that has no ``pending_targets``: any message for the target counts."""

    def __init__(self, queue: Any) -> None:
        self._queue = queue

    def has_pending_message_for_task(self, task_id: str) -> bool:
        return bool(self._queue.has_pending_message_for_task(task_id))

    def has_pending_message_for_stage(self, stage_id: str) -> bool:
        return bool(self._queue.has_pending_message_for_stage(stage_id))

    def has_pending_message_for_execution(self, execution_id: str) -> bool:
        return bool(self._queue.has_pending_message_for_execution(execution_id))

    def has_completion(self, execution_id: str) -> bool:
        return self.has_pending_message_for_execution(execution_id)

    def has_ending(self, execution_id: str) -> bool:
        return self.has_pending_message_for_execution(execution_id)

    def has_stage_end(self, stage_id: str) -> bool:
        return self.has_pending_message_for_stage(stage_id)

    def is_continued(self, stage_id: str) -> bool:
        return self.has_pending_message_for_stage(stage_id)

    def has_signal(self, stage_id: str, row_id: int) -> bool:
        return self.has_pending_message_for_stage(stage_id)

    def has_wake(self, stage_id: str, token: str) -> bool:
        return self.has_pending_message_for_stage(stage_id)


def pending_view(queue: Queue | PendingView, execution_id: str) -> PendingView:
    """The view of the messages queued for *execution_id*; a view is returned as it is."""
    if isinstance(queue, PendingView):
        return queue
    targets_of = getattr(queue, "pending_targets", None)
    targets = targets_of([execution_id]) if callable(targets_of) else None
    return QueueView(targets) if isinstance(targets, PendingTargets) else LookupView(queue)
