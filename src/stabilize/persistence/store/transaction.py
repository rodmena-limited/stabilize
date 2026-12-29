"""Abstract transaction interface for atomic store + queue operations."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from stabilize.persistence.store.waiting import Waiting

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow
    from stabilize.queue.messages import Message


class StoreTransaction(ABC):
    """Abstract interface for atomic store + queue transactions.

    Implementations must ensure that store_stage() and push_message()
    are committed atomically - either both succeed or both are rolled back.
    """

    @property
    def is_atomic(self) -> bool:
        """Whether this transaction provides true database-level atomicity.

        Returns True if all operations within this transaction are guaranteed
        to either all succeed or all fail atomically (no partial state).

        Override this in subclasses. Default is False for safety.
        """
        return False

    @abstractmethod
    def store_stage(self, stage: StageExecution, expected_phase: str | None = None) -> None:
        """Store or update a stage within the transaction.

        Args:
            stage: The stage to store
            expected_phase: If provided, adds status check to WHERE clause for
                           phase-aware optimistic locking (CAS pattern).
        """

    @abstractmethod
    def update_workflow_status(self, workflow: Workflow, *, expected_status: str) -> None:
        """Write the workflow's status, start and end time over a row that still holds expected_status.

        Raises:
            ConcurrencyError: the row holds another status, or no row matched; nothing was written.
        """

    def set_config_version(self, workflow_id: str, config_version: str) -> None:
        """Record the configuration fingerprint of a workflow within the transaction."""
        return

    @abstractmethod
    def push_message(self, message: Message, delay: float = 0) -> None:
        """Push a message to the queue within the transaction."""

    @abstractmethod
    def mark_message_processed(
        self,
        message_id: str,
        handler_type: str | None = None,
        execution_id: str | None = None,
    ) -> bool:
        """Mark a message as successfully processed within the transaction.

        This ensures that message processing is only marked complete if
        the transaction commits successfully.

        Raises:
            DuplicateDeliveryError: the message was already marked processed, so this
            delivery is a duplicate and its transaction must roll back.
        """

    def acquire_claim(
        self,
        execution_id: str,
        claim_key: str,
        stage_id: str,
        steal_if_owner_terminal: bool = False,
    ) -> bool:
        """Atomically acquire a named claim for a stage within the transaction.

        Used to serialize sibling stages competing for the same resource —
        mutex keys (WCP-17/39/40) and deferred-choice groups (WCP-16) — via a
        unique (execution_id, claim_key) row. The per-stage-row CAS cannot do
        this: two DIFFERENT stages each pass their own row's CAS.

        Args:
            execution_id: The workflow execution
            claim_key: Namespaced key, e.g. "mutex:<key>" or "choice:<group>"
            stage_id: The stage attempting to acquire
            steal_if_owner_terminal: Transfer the claim when the current
                owner stage has reached a terminal status (mutex release
                semantics). Leave False for claims that are decided once
                (deferred choice).

        Returns:
            True if this stage holds the claim (newly acquired, already
            owned, or transferred); False if another live stage holds it.

        Note:
            The default implementation returns True (no enforcement) so
            custom store transactions without claim support keep their
            existing behavior.
        """
        return True

    def store_workflow(self, workflow: Workflow) -> None:
        """Insert a new workflow with its stages and tasks inside the transaction."""
        raise NotImplementedError(f"{type(self).__name__} cannot store workflows")

    def purge_stage_messages(self, stage_id: str, *, except_message_id: str | None = None) -> int:
        """Delete the queued messages that target *stage_id* or its tasks, except *except_message_id*.

        A deleted message that has been delivered counts as processed. A worker that still holds it gets
        DuplicateDeliveryError before it acts on the stage, or when it marks the message.

        Returns:
            The number of messages deleted
        """
        return 0

    def release_claims(self, execution_id: str, stage_id: str) -> int:
        """Delete the stage_claims rows owned by *stage_id*."""
        return 0

    def release_claim(self, execution_id: str, claim_key: str, stage_id: str) -> bool:
        """Delete the claim *claim_key* if *stage_id* owns it. True when it did."""
        return False

    def count_claims(self, execution_id: str, prefix: str) -> int:
        """How many claims of *execution_id* have a key starting with *prefix*."""
        return 0

    def claim_owner(self, execution_id: str, claim_key: str) -> str | None:
        """The stage that holds *claim_key* in *execution_id*, or None."""
        return None

    def remove_stage(self, stage_id: str, *, except_message_id: str | None = None) -> None:
        """Delete a synthetic stage, its tasks, its claims and its queued messages, except *except_message_id*."""
        raise NotImplementedError(f"{type(self).__name__} cannot remove stages")

    def lock_stage(self, stage_id: str) -> str | None:
        """Lock the stage row until this transaction ends and return its status name; None when unsupported."""
        return None

    def consume_signal(
        self,
        execution_id: str,
        stage_ref_id: str,
        signal_name: str | None = None,
        *,
        row_id: int | None = None,
    ) -> dict[str, Any] | None:
        """Consume one pending signal of a stage on the transaction's connection; None when nothing waits."""
        return None

    def buffer_signal(
        self,
        execution_id: str,
        stage_ref_id: str,
        signal_name: str,
        signal_data: dict[str, Any] | None = None,
        *,
        consumed: bool = False,
        user: str = "",
        persistent: bool = True,
    ) -> int:
        """Store a signal row on the transaction's connection; 0 when the store has no signal table."""
        return 0

    def pending_signal_count(self, execution_id: str, stage_ref_id: str) -> int | None:
        """The unconsumed signals of a stage, as this transaction sees them; None when it cannot count them."""
        return None

    def discard_signals(self, execution_id: str, stage_ref_id: str) -> int:
        """Delete the pending signals of a stage on the transaction's connection."""
        return 0

    def try_lock_recovery(self, key: str) -> bool:
        """Take the recovery lock for *key* for this transaction; False when another sweep holds it."""
        return True

    def lock_admission(self, key: str) -> None:
        """Serialize admission for ``key`` until this transaction ends."""
        raise NotImplementedError(f"{type(self).__name__} does not support admission control")

    def count_running(self, pipeline_config_id: str) -> int:
        """Workflows of the config that hold a slot: RUNNING, or PAUSED after they had started."""
        raise NotImplementedError(f"{type(self).__name__} does not support admission control")

    def buffered_ids(self, pipeline_config_id: str, queue_table: str | None = None) -> list[str]:
        """BUFFERED workflow ids of the config, oldest (lowest id) first."""
        raise NotImplementedError(f"{type(self).__name__} does not support admission control")

    def oldest_waiting(self, pipeline_config_id: str) -> str | None:
        """The lowest id among the BUFFERED workflows of the config on any queue table, or None."""
        return next(iter(self.buffered_ids(pipeline_config_id)), None)

    def waiting_line(
        self,
        pipeline_config_id: str,
        queue_table: str,
        *,
        now: int,
        running: int | None = None,
        most: int | None = None,
    ) -> list[Waiting]:
        """BUFFERED workflows of the config on *queue_table*, lowest id first, at most *most* of them.

        With *running*, the number of taken slots, only those that leave the line, canceled or past their
        start time expiry, and those whose limit is above that number. A store that cannot tell without
        loading the workflows returns the whole line, with a limit of None.
        """
        return [
            Waiting(one, None, self.workflow_status(one)[1], False)
            for one in self.buffered_ids(pipeline_config_id, queue_table=queue_table)
        ]

    def wake_other_tables(self, pipeline_config_id: str, queue_table: str, *, now: int, running: int) -> int:
        """Queue one StartWaitingWorkflows on each other queue table where ``waiting_line`` is not empty.

        A table that already holds one that no worker has claimed gets no second one. Returns the number queued.
        """
        return 0

    def workflow_status(self, workflow_id: str) -> tuple[str | None, bool]:
        """The workflow's status name and is_canceled flag as this transaction sees them."""
        raise NotImplementedError(f"{type(self).__name__} does not support admission control")

    def paused_stage_ids(self, workflow_id: str) -> list[str]:
        """Ids of the workflow's PAUSED stages as this transaction sees them, lowest first."""
        raise NotImplementedError(f"{type(self).__name__} does not support pause control")

    def count_slot_holders(self, execution_id: str, key: str) -> int:
        """Stages of the concurrency key that hold a slot, as this transaction sees them."""
        raise NotImplementedError(f"{type(self).__name__} does not support stage concurrency limits")

    def waiting_stage_ids(self, execution_id: str, key: str, limit: int) -> list[str]:
        """Up to *limit* NOT_STARTED stages of the concurrency key marked as waiting, longest wait first."""
        raise NotImplementedError(f"{type(self).__name__} does not support stage concurrency limits")

    def mutex_waiter_ids(self, execution_id: str, mutex_key: str) -> list[str]:
        """Ids of the NOT_STARTED stages of the workflow that declare *mutex_key*, lowest first."""
        return []

    def expedite_stage_start(self, stage_id: str) -> bool:
        """Make a delayed, unclaimed, unprocessed StartStage of *stage_id* deliverable now; False when there is none."""
        return False

    def has_queued_stage_start(self, stage_id: str, *, except_message_id: str | None = None) -> bool:
        """Whether an unprocessed StartStage of *stage_id* is queued, apart from the delivery *except_message_id*."""
        return False

    def push_outside_delivery(self, message: Message) -> None:
        """Push a message that belongs to no handler delivery; no worker continues with it."""
        self.push_message(message)


def workflow_control_key(workflow_id: str) -> str:
    """The lock key that serializes pausing and resuming one workflow."""
    return f"workflow-control:{workflow_id}"
