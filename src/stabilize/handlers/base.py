"""Base message handler classes.

This module provides the base classes for all message handlers in the
pipeline execution engine.
"""

from __future__ import annotations

import logging
import time
from abc import ABC, abstractmethod
from datetime import timedelta
from typing import TYPE_CHECKING, Generic, TypeVar

from stabilize.dag.merge import LAST_OUTPUTS
from stabilize.errors import ConcurrencyError
from stabilize.errors.delivery import DuplicateDeliveryError
from stabilize.handlers.conflict_retry import retry_conflicts
from stabilize.handlers.event_recording import EventRecordingMixin
from stabilize.models.status import RUN_COMPLETE_STATUSES, WorkflowStatus, validate_transition
from stabilize.persistence.store import WorkflowNotFoundError
from stabilize.queue.messages import (
    InvalidStageId,
    InvalidTaskId,
    InvalidWorkflowId,
    Message,
    StageLevel,
    TaskLevel,
    WorkflowLevel,
    get_message_type_name,
)
from stabilize.resilience.config import HandlerConfig, get_handler_config

if TYPE_CHECKING:
    from collections.abc import Callable

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store import WorkflowStore
    from stabilize.persistence.store.transaction import StoreTransaction
    from stabilize.queue import Queue

from stabilize.handlers.signal_cleanup import drop_context_signals

logger = logging.getLogger(__name__)

M = TypeVar("M", bound=Message)


class MessageHandler(ABC, Generic[M]):
    """Base class for message handlers.

    Each handler processes a specific type of message.
    """

    @property
    @abstractmethod
    def message_type(self) -> type[M]:
        """Return the type of message this handler processes."""

    @abstractmethod
    def handle(self, message: M) -> None:
        """Handle a message."""


class StabilizeHandler(EventRecordingMixin, MessageHandler[M], ABC):
    """Base handler with common utilities.

    Provides helper methods for retrieving executions, stages, and tasks,
    as well as the startNext() implementation.

    Attributes:
        queue: The message queue for pushing messages
        repository: The workflow store for persistence
        retry_delay: Delay before re-queuing messages (from config or override)
        handler_config: Configuration for retry behavior and other settings
    """

    def __init__(
        self,
        queue: Queue,
        repository: WorkflowStore,
        retry_delay: timedelta | None = None,
        handler_config: HandlerConfig | None = None,
        event_recorder: EventRecorder | None = None,
    ) -> None:
        self.queue = queue
        self.repository = repository
        self.handler_config = handler_config or get_handler_config()
        # Use explicit retry_delay if provided, otherwise use config
        self.retry_delay = retry_delay or timedelta(seconds=self.handler_config.handler_retry_delay_seconds)
        # Event recording is optional - use provided recorder or global instance
        self._event_recorder = event_recorder

    # ========== Execution Retrieval ==========

    def mark_in(self, txn: StoreTransaction, message: Message, handler_type: str) -> None:
        """Mark the delivered *message* processed inside *txn*; a message without an id is not marked."""
        message_id = getattr(message, "message_id", None)
        if message_id:
            txn.mark_message_processed(
                message_id=message_id,
                handler_type=handler_type,
                execution_id=getattr(message, "execution_id", None),
            )

    def push_marked(
        self,
        message: Message,
        handler_type: str,
        *pushes: Message | tuple[Message, timedelta | None],
    ) -> None:
        """Mark *message* processed and push its successors in one transaction."""
        with self.repository.transaction(self.queue) as txn:
            self.mark_in(txn, message, handler_type)
            for push in pushes:
                successor, delay = push if isinstance(push, tuple) else (push, None)
                txn.push_message(successor, delay.total_seconds() if delay else 0)

    def is_superseded(self, message: StageLevel, stage: StageExecution, handler_type: str) -> bool:
        """True for a message that recovery rebuilt from an earlier version of the stage row; it is marked processed."""
        expected = getattr(message, "expected_version", None)
        if expected is None or expected == stage.version:
            return False
        logger.info(
            "Ignoring %s for stage %s (%s): it was rebuilt for version %s and the stage has version %s",
            handler_type,
            stage.name,
            stage.id,
            expected,
            stage.version,
        )
        self.push_marked(message, handler_type)
        return True

    def with_execution(
        self,
        message: WorkflowLevel,
        block: Callable[[Workflow], None],
        load: Callable[[str], Workflow | None] | None = None,
    ) -> None:
        """Execute a block with the execution for a message.

        Args:
            message: Message containing execution ID
            block: Function to call with the execution
            load: Reads the execution; ``retrieve`` by default. The block is not called when it returns None.
        """
        try:
            execution = (load or self.repository.retrieve)(message.execution_id)
        except WorkflowNotFoundError:
            logger.error("Execution not found: %s", message.execution_id)
            # Use atomic transaction with deduplication to prevent infinite retries
            with self.repository.transaction(self.queue) as txn:
                if hasattr(message, "message_id") and message.message_id:
                    txn.mark_message_processed(
                        message_id=message.message_id,
                        handler_type="with_execution",
                        execution_id=message.execution_id,
                    )
                txn.push_message(
                    InvalidWorkflowId(
                        execution_type=message.execution_type,
                        execution_id=message.execution_id,
                    )
                )
            return
        except Exception as e:
            logger.error("Failed to retrieve execution %s: %s", message.execution_id, e)
            raise

        if execution is not None:
            block(execution)

    def with_stage(
        self,
        message: StageLevel,
        block: Callable[[StageExecution], None],
        load: Callable[[str], StageExecution | None] | None = None,
    ) -> None:
        """Execute a block with the stage for a message.

        Args:
            message: Message containing stage ID
            block: Function to call with the stage
            load: Reads the stage; ``retrieve_stage`` by default. The block is not called when it returns None.
        """
        try:
            stage = (load or self.repository.retrieve_stage)(message.stage_id)
        except ValueError:
            logger.error("Stage not found: %s", message.stage_id)
            # Use atomic transaction with deduplication to prevent infinite retries
            with self.repository.transaction(self.queue) as txn:
                if hasattr(message, "message_id") and message.message_id:
                    txn.mark_message_processed(
                        message_id=message.message_id,
                        handler_type="with_stage",
                        execution_id=message.execution_id,
                    )
                txn.push_message(
                    InvalidStageId(
                        execution_type=message.execution_type,
                        execution_id=message.execution_id,
                        stage_id=message.stage_id,
                    )
                )
            return
        except Exception as e:
            logger.error("Failed to retrieve stage %s: %s", message.stage_id, e)
            raise

        if stage is None or not self._stage_belongs_to_message(stage, message):
            return

        self._refuse_discarded(stage, message)
        block(stage)

    def _refuse_discarded(self, stage: StageExecution, message: StageLevel) -> None:
        """Raise DuplicateDeliveryError for a message that a jump or a restart of *stage* has discarded.

        *stage* must have been read before: a reset that commits after this check changes the version that
        the handler stores the stage against.
        """
        message_id = getattr(message, "message_id", None)
        may_be_reset = any(task.generation for task in stage.tasks) if stage.tasks else stage.version > 0
        if message_id and may_be_reset and self.repository.is_message_processed(message_id):
            raise DuplicateDeliveryError(message_id)

    def _stage_belongs_to_message(
        self,
        stage: StageExecution,
        message: StageLevel,
    ) -> bool:
        """Return True when the stage belongs to message.execution_id.

        Otherwise refuse the message: mark it processed and emit InvalidStageId.
        """
        owner_id = stage.execution.id if stage.has_execution() else None
        if owner_id == message.execution_id:
            return True

        logger.warning(
            "Refusing %s for stage %s: message claims workflow %s but the stage belongs to %s",
            get_message_type_name(message),
            message.stage_id,
            message.execution_id,
            owner_id or "<no workflow>",
        )

        message_id = getattr(message, "message_id", None)
        with self.repository.transaction(self.queue) as txn:
            if message_id:
                txn.mark_message_processed(
                    message_id=message_id,
                    handler_type="with_stage",
                    execution_id=message.execution_id,
                )
            txn.push_message(
                InvalidStageId(
                    execution_type=message.execution_type,
                    execution_id=message.execution_id,
                    stage_id=message.stage_id,
                )
            )
        return False

    def with_task(
        self,
        message: TaskLevel,
        block: Callable[[StageExecution, TaskExecution], None],
    ) -> None:
        """Execute a block with the stage and task for a message.

        Args:
            message: Message containing task ID
            block: Function to call with (stage, task)
        """

        def on_stage(stage: StageExecution) -> None:
            task = self._find_task(stage, message.task_id)
            if task is None:
                logger.error("Task not found: %s", message.task_id)
                # Use atomic transaction with deduplication to prevent infinite retries
                with self.repository.transaction(self.queue) as txn:
                    if hasattr(message, "message_id") and message.message_id:
                        txn.mark_message_processed(
                            message_id=message.message_id,
                            handler_type="with_task",
                            execution_id=message.execution_id,
                        )
                    txn.push_message(
                        InvalidTaskId(
                            execution_type=message.execution_type,
                            execution_id=message.execution_id,
                            stage_id=message.stage_id,
                            task_id=message.task_id,
                        )
                    )
            else:
                block(stage, task)

        self.with_stage(message, on_stage)

    def _find_task(
        self,
        stage: StageExecution,
        task_id: str,
    ) -> TaskExecution | None:
        """Find a task by ID in a stage."""
        for task in stage.tasks:
            if task.id == task_id:
                return task
        return None

    # ========== Stage Navigation ==========

    def run_stage_finalizers(self, stage: StageExecution) -> None:
        """Execute registered finalizers for a stage entering a terminal state.

        Best-effort: failures are logged and never prevent stage/workflow
        completion. Finalizers are removed from the registry once executed.
        """
        try:
            from stabilize.finalizers import get_finalizer_registry

            results = get_finalizer_registry().execute(stage.id)
            failed = [r for r in results if not r.success]
            if failed:
                logger.warning(
                    "Stage %s: %d/%d finalizers failed: %s",
                    stage.name,
                    len(failed),
                    len(results),
                    [r.name for r in failed],
                )
        except Exception as e:
            logger.warning("Error executing finalizers for stage %s: %s", stage.name, e)

    def current_time_millis(self) -> int:
        """Get current time in milliseconds."""
        return int(time.time() * 1000)

    def retry_on_concurrency_error(
        self,
        func: Callable[[], None],
        context: str = "operation",
    ) -> None:
        """Execute a function with retry on ConcurrencyError.

        Uses resilient-circuit's RetryWithBackoffPolicy for consistent retry behavior.
        Configuration comes from handler_config settings.
        Set concurrency_max_retries to 0 to disable retries entirely.

        Args:
            func: The function to execute
            context: Description for logging (e.g., "completing task", "starting stage")

        Raises:
            ConcurrencyError: If max retries exceeded
        """
        config = self.handler_config
        retry_conflicts(func, context, config.concurrency_max_retries, config.get_backoff_config())

    # ========== State Transition Helpers ==========

    def set_stage_status(
        self,
        stage: StageExecution,
        new_status: WorkflowStatus,
    ) -> None:
        """Set stage status with validation.

        Validates the transition is allowed before setting the status.

        Args:
            stage: The stage to update
            new_status: The new status to set

        Raises:
            InvalidStateTransitionError: If the transition is not allowed
        """
        old_status = stage.status
        validate_transition(
            stage.status,
            new_status,
            entity_type="stage",
            entity_id=stage.id,
        )
        stage.status = new_status
        if new_status in RUN_COMPLETE_STATUSES:
            stage.context.pop(LAST_OUTPUTS, None)
        if new_status.is_complete:
            drop_context_signals(stage, new_status)
        self.record_status_transition("stage", stage.id, _workflow_id_of(stage), old_status, new_status, stage.version)

    def set_task_status(
        self,
        task: TaskExecution,
        new_status: WorkflowStatus,
    ) -> None:
        """Set task status with validation.

        Validates the transition is allowed before setting the status.

        Args:
            task: The task to update
            new_status: The new status to set

        Raises:
            InvalidStateTransitionError: If the transition is not allowed
        """
        validate_transition(
            task.status,
            new_status,
            entity_type="task",
            entity_id=task.id,
        )
        task.status = new_status

    def claim_workflow_status(
        self,
        txn: StoreTransaction,
        workflow: Workflow,
        new_status: WorkflowStatus,
        *,
        validate: bool = True,
    ) -> None:
        """Move the workflow to new_status in txn, over a row that still holds the status this handler read.

        Writes the workflow's start and end time as they stand, then records the
        status change. The caller sets those times first.

        Raises:
            InvalidStateTransitionError: validate is set and the transition is not allowed
            ConcurrencyError: the row holds another status; the workflow object is left as it was
        """
        old_status = workflow.status
        if validate:
            validate_transition(old_status, new_status, entity_type="workflow", entity_id=workflow.id)
        workflow.status = new_status
        try:
            txn.update_workflow_status(workflow, expected_status=old_status.name)
        except ConcurrencyError:
            workflow.status = old_status
            raise
        version = workflow.stages[0].version if workflow.stages else 1
        self.record_status_transition("workflow", workflow.id, workflow.id, old_status, new_status, version)


def _workflow_id_of(stage: StageExecution) -> str:
    try:
        return stage.execution.id
    except ValueError:
        return ""
