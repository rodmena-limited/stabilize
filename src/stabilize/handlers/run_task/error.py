"""Task error handling logic."""

from __future__ import annotations

import logging
from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from stabilize.error_codes import classify_error
from stabilize.errors import (
    BulkheadCapacityError,
    PermanentError,
    error_text,
    is_store_unavailable,
    is_transient,
    truncate_error,
)
from stabilize.errors.delivery import DuplicateDeliveryError
from stabilize.finalizers import get_finalizer_registry
from stabilize.handlers.run_task.generation import same_generation
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.committed_marks import delivery_exempt
from stabilize.persistence.save_window import keep_saving
from stabilize.persistence.tenancy import TenancyModeChanged, TenantContextError, TenantMismatchError
from stabilize.queue.messages import CompleteTask
from stabilize.resilience.bulkhead_slots import CAPACITY_RETRY_SECONDS

if TYPE_CHECKING:
    from collections.abc import Callable

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.persistence.transaction import TransactionHelper
    from stabilize.queue.messages import RunTask
    from stabilize.tasks.interface import Task

logger = logging.getLogger(__name__)

LONGEST_RETRY_AFTER_SECONDS = 365 * 86400.0

NOT_ABOUT_THE_DATA = (TenancyModeChanged, TenantMismatchError, TenantContextError, DuplicateDeliveryError)


def store_refused(error: Exception) -> bool:
    """Whether a save failed because of what was saved, so that a redelivery would fail the same way."""
    return not isinstance(error, NOT_ABOUT_THE_DATA) and not is_store_unavailable(error)


def stale_generation(stage: StageExecution, message: RunTask) -> bool:
    task = next((t for t in stage.tasks if t.id == message.task_id), None)
    return task is not None and not same_generation(task, message)


def _set_failure(stage: StageExecution, message: RunTask, details: dict[str, Any]) -> None:
    """Keep why the task failed on its stage and on the task itself."""
    stage.context["exception"] = details
    for task in stage.tasks:
        if task.id == message.task_id:
            task.set_exception_details(details)


def handle_cancellation(
    stage: StageExecution,
    task_model: TaskExecution,
    task: Task,
    message: RunTask,
    repository: WorkflowStore,
    txn_helper: TransactionHelper,
    retry_on_concurrency_error: Callable[[Callable[[], None], str], None],
) -> None:
    """Handle execution cancellation.

    Uses atomic transaction for stage update + message push.
    Retries on ConcurrencyError with exponential backoff when storing stage.

    Args:
        stage: The stage execution
        task_model: The task execution model
        task: The task implementation
        message: The RunTask message
        repository: The workflow store
        txn_helper: Transaction helper for atomic operations
        retry_on_concurrency_error: Function to retry on concurrency errors
    """
    won = {"value": False}

    def do_cancel() -> None:
        won["value"] = False
        complete = CompleteTask(
            execution_type=message.execution_type,
            execution_id=message.execution_id,
            stage_id=message.stage_id,
            task_id=message.task_id,
            generation=message.generation,
            status=WorkflowStatus.CANCELED,
        )
        fresh_stage = repository.retrieve_stage(message.stage_id)
        if stale_generation(fresh_stage, message):
            txn_helper.execute_atomic(source_message=message, handler_name="RunTask")
            return
        fresh_task = next((t for t in fresh_stage.tasks if t.id == message.task_id), None)
        if fresh_task is None or fresh_task.status != WorkflowStatus.RUNNING:
            txn_helper.execute_atomic(source_message=message, handler_name="RunTask")
            return
        won["value"] = txn_helper.execute_atomic(
            stage=fresh_stage,
            source_message=message,
            messages_to_push=[(complete, None)],
            handler_name="RunTask",
        )

    retry_on_concurrency_error(do_cancel, f"canceling task {message.task_id}")
    if not won["value"] or not hasattr(task, "on_cancel"):
        return
    try:
        with delivery_exempt():
            result = task.on_cancel(stage)
    except Exception as exc:
        logger.error("on_cancel raised for task %s: %s", task_model.name, exc)
        return
    if result is None:
        return
    context = result.context if isinstance(result.context, dict) else None
    outputs = result.outputs if isinstance(result.outputs, dict) else None
    if not context and not outputs:
        return

    def keep_cancel_result() -> None:
        fresh_stage = repository.retrieve_stage(message.stage_id)
        if stale_generation(fresh_stage, message):
            txn_helper.execute_atomic(source_message=message, handler_name="RunTask")
            return
        if context:
            fresh_stage.context.update(context)
        if outputs:
            fresh_stage.outputs.update(outputs)
        txn_helper.execute_atomic(stage=fresh_stage, handler_name="RunTask")

    try:
        retry_on_concurrency_error(keep_cancel_result, f"saving on_cancel result of task {message.task_id}")
    except Exception as exc:
        logger.warning("Could not save the on_cancel result of task %s: %s", task_model.name, exc)


def handle_exception(
    stage: StageExecution,
    task_model: TaskExecution,
    task: Task,
    message: RunTask,
    exception: Exception,
    repository: WorkflowStore,
    txn_helper: TransactionHelper,
    get_backoff_fn: Callable[[StageExecution, TaskExecution, RunTask, int], timedelta],
    retry_on_concurrency_error: Callable[[Callable[[], None], str], None],
    recorder: EventRecorder | None,
) -> None:
    """Handle task execution exception.

    A BulkheadCapacityError re-queues the task without spending an attempt.
    Otherwise is_transient() determines if the error should be retried.
    Transient errors are rescheduled with exponential backoff.
    Permanent errors are marked as terminal.

    Uses atomic transaction for stage update + message push.

    Args:
        stage: The stage execution
        task_model: The task execution model
        task: The task implementation
        message: The RunTask message
        exception: The exception that occurred
        repository: The workflow store
        txn_helper: Transaction helper for atomic operations
        get_backoff_fn: Function to get backoff period
        retry_on_concurrency_error: Function to retry on concurrency errors
        recorder: The event recorder of the handler, if it has one
    """
    if isinstance(exception, BulkheadCapacityError):
        requeue_for_capacity(task_model, message, exception, txn_helper)
        return

    # Check if exception is retryable (transient)
    if is_transient(exception):
        logger.info(
            "Task %s encountered transient error, will retry: %s",
            task_model.name,
            exception,
        )

        current_attempts = message.retry_count or 0
        max_attempts = message.max_attempts or 10

        if current_attempts + 1 < max_attempts:
            _handle_transient_retry(
                stage,
                task_model,
                message,
                exception,
                current_attempts,
                max_attempts,
                repository,
                txn_helper,
                get_backoff_fn,
                retry_on_concurrency_error,
                recorder,
            )
            return

        # Max attempts exceeded - treat as terminal
        logger.warning(
            "Task %s exceeded max retry attempts (%d), marking as terminal",
            task_model.name,
            max_attempts,
        )

    # Permanent error or max retries exceeded - mark as terminal
    _mark_terminal(
        task_model,
        message,
        exception,
        repository,
        txn_helper,
        retry_on_concurrency_error,
    )


def requeue_for_capacity(
    task_model: TaskExecution, message: RunTask, exception: BulkheadCapacityError, txn_helper: TransactionHelper
) -> None:
    """Queue the RunTask again with its retry count unchanged: the task function was not started."""
    delay = retry_after_floor(exception).total_seconds() or CAPACITY_RETRY_SECONDS
    logger.info(
        "Task %s was not started, its bulkhead had no slot; queued again in %.1fs, attempts unchanged: %s",
        task_model.name,
        delay,
        exception,
    )
    txn_helper.execute_atomic(
        source_message=message,
        messages_to_push=[(replace(message, message_id=None), delay)],
        handler_name="RunTask",
    )


def retry_after_floor(exception: BaseException) -> timedelta:
    """The longest retry_after carried by the exception or its causes, at most a year; zero when none says."""
    from stabilize.errors.chain import walk_causes

    hints = [
        float(hint)
        for exc in walk_causes(exception)
        if isinstance(hint := getattr(exc, "retry_after", None), (int, float)) and hint > 0
    ]
    return timedelta(seconds=min(max(hints), LONGEST_RETRY_AFTER_SECONDS)) if hints else timedelta(0)


def _handle_transient_retry(
    stage: StageExecution,
    task_model: TaskExecution,
    message: RunTask,
    exception: Exception,
    current_attempts: int,
    max_attempts: int,
    repository: WorkflowStore,
    txn_helper: TransactionHelper,
    get_backoff_fn: Callable[[StageExecution, TaskExecution, RunTask, int], timedelta],
    retry_on_concurrency_error: Callable[[Callable[[], None], str], None],
    recorder: EventRecorder | None,
) -> None:
    """Handle transient error with retry."""
    next_attempt = current_attempts + 1
    delay = max(get_backoff_fn(stage, task_model, message, next_attempt + 1), retry_after_floor(exception))

    retry_message = replace(message, message_id=None, retry_count=next_attempt)
    task_model.set_exception_details({"details": {"error": truncate_error(error_text(exception))}})

    def _record_retry() -> None:
        if recorder is not None:
            recorder.record_task_retried(
                task=task_model,
                workflow_id=message.execution_id,
                attempt=next_attempt,
                source_handler="RunTaskHandler",
            )

    # Check for context_update from TransientError (stateful retries)
    # Note: bulkman wraps exceptions in BulkheadError, so we need to
    # check __cause__ chain to find the original TransientError
    from stabilize.errors.chain import walk_causes

    context_update = next(
        (update for exc in walk_causes(exception) if (update := getattr(exc, "context_update", None))),
        None,
    )

    if context_update:
        # CRITICAL: Reload stage from DB before storing to get latest version.
        def do_update_context() -> None:
            fresh_stage = repository.retrieve_stage(message.stage_id)
            if stale_generation(fresh_stage, message):
                txn_helper.execute_atomic(source_message=message, handler_name="RunTask")
                return
            fresh_stage.context.update(context_update)
            # Atomic: store stage with context update + push retry message
            txn_helper.execute_atomic(
                stage=fresh_stage,
                source_message=message,
                messages_to_push=[(retry_message, delay.total_seconds())],
                handler_name="RunTask",
                during_txn=_record_retry,
            )

        try:
            retry_on_concurrency_error(do_update_context, f"updating context for task {task_model.name}")
        except Exception as e:
            if not store_refused(e):
                raise
            reason = f"its context_update could not be stored: {type(e).__name__}: {error_text(e)}"
            refused = PermanentError(f"{error_text(exception)}; {reason}", cause=exception)
            _mark_terminal(task_model, message, refused, repository, txn_helper, retry_on_concurrency_error)
            return
    else:

        def do_push_retry() -> None:
            txn_helper.execute_atomic(
                source_message=message,
                messages_to_push=[(retry_message, delay.total_seconds())],
                handler_name="RunTask",
                during_txn=_record_retry,
            )

        keep_saving(do_push_retry, f"queueing the retry of task {task_model.name}")

    logger.debug(
        "Task %s rescheduled for retry %d/%d with delay %s",
        task_model.name,
        next_attempt + 1,
        max_attempts,
        delay,
    )


def _mark_terminal(
    task_model: TaskExecution,
    message: RunTask,
    exception: Exception,
    repository: WorkflowStore,
    txn_helper: TransactionHelper,
    retry_on_concurrency_error: Callable[[Callable[[], None], str], None],
) -> None:
    """Mark task as terminal due to permanent error or max retries exceeded."""
    # Get error code for classification
    error_code = classify_error(exception)

    # Truncate error message to prevent oversized storage
    error_str = truncate_error(error_text(exception))

    exception_details = {
        "details": {
            "error": error_str,
            "errors": [error_str],
            "transient": is_transient(exception),
            "error_code": error_code.value,
        }
    }

    def do_mark_terminal() -> None:
        # Re-fetch stage to get current version on each retry attempt
        fresh_stage = repository.retrieve_stage(message.stage_id)
        if stale_generation(fresh_stage, message):
            txn_helper.execute_atomic(source_message=message, handler_name="RunTask")
            return

        _set_failure(fresh_stage, message, exception_details)
        status = fresh_stage.failure_status(default=WorkflowStatus.TERMINAL)

        # Execute any registered finalizers for this stage
        try:
            registry = get_finalizer_registry()
            finalizer_results = registry.execute(fresh_stage.id, timeout=30.0)
            if finalizer_results:
                failed_finalizers = [r for r in finalizer_results if not r.success]
                if failed_finalizers:
                    logger.warning(
                        "Stage %s: %d/%d finalizers failed",
                        fresh_stage.id,
                        len(failed_finalizers),
                        len(finalizer_results),
                    )
        except Exception as e:
            logger.warning(
                "Error executing finalizers for stage %s: %s",
                fresh_stage.id,
                e,
            )

        # Atomic: store stage + mark processed + push CompleteTask together
        txn_helper.execute_atomic_critical(
            stage=fresh_stage,
            source_message=message,
            messages_to_push=[
                (
                    CompleteTask(
                        execution_type=message.execution_type,
                        execution_id=message.execution_id,
                        stage_id=message.stage_id,
                        task_id=message.task_id,
                        generation=message.generation,
                        status=status,
                        original_status=WorkflowStatus.TERMINAL,
                    ),
                    None,
                )
            ],
            handler_name="RunTask_ErrorHandling",
        )

    retry_on_concurrency_error(do_mark_terminal, f"marking task {message.task_id} terminal")


def complete_with_error(
    stage: StageExecution,
    task_model: TaskExecution,
    message: RunTask,
    error: str,
    repository: WorkflowStore,
    txn_helper: TransactionHelper,
    retry_on_concurrency_error: Callable[[Callable[[], None], str], None],
) -> None:
    """Complete task with an error.

    Uses atomic transaction for stage update + message push.
    Retries on ConcurrencyError with exponential backoff.

    Args:
        stage: The stage execution
        task_model: The task execution model
        message: The RunTask message
        error: The error message
        repository: The workflow store
        txn_helper: Transaction helper for atomic operations
        retry_on_concurrency_error: Function to retry on concurrency errors
    """
    # Truncate error message to prevent oversized storage
    truncated_error = truncate_error(error)

    def do_complete() -> None:
        # Re-fetch stage to get current version on each retry attempt
        fresh_stage = repository.retrieve_stage(message.stage_id)
        if stale_generation(fresh_stage, message):
            txn_helper.execute_atomic(source_message=message, handler_name="RunTask")
            return

        _set_failure(fresh_stage, message, {"details": {"error": truncated_error}})

        # Atomic: store stage + mark processed + push CompleteTask together
        txn_helper.execute_atomic_critical(
            stage=fresh_stage,
            source_message=message,
            messages_to_push=[
                (
                    CompleteTask(
                        execution_type=message.execution_type,
                        execution_id=message.execution_id,
                        stage_id=message.stage_id,
                        task_id=message.task_id,
                        generation=message.generation,
                        status=WorkflowStatus.TERMINAL,
                    ),
                    None,
                )
            ],
            handler_name="RunTask_ErrorHandling",
        )

    retry_on_concurrency_error(do_complete, f"completing task {message.task_id} with error")
