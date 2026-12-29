"""Task result processing logic."""

from __future__ import annotations

import logging
import time
from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from stabilize.errors import truncate_error
from stabilize.handlers.suspend_wake import arm_wake, clear_wake
from stabilize.models.failure import error_in
from stabilize.models.stage.completion_records import record_jump
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import CompleteTask, JumpToStage
from stabilize.tasks.interface import RetryableTask

if TYPE_CHECKING:
    from collections.abc import Callable

    from resilient_circuit import ExponentialDelay

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution
    from stabilize.persistence.store import StoreTransaction
    from stabilize.persistence.transaction import TransactionHelper
    from stabilize.queue.messages import Message, RunTask
    from stabilize.tasks.registry import TaskRegistry
    from stabilize.tasks.result import TaskResult

logger = logging.getLogger(__name__)


def process_result(
    stage: StageExecution,
    task_model: TaskExecution,
    result: TaskResult,
    message: RunTask,
    txn_helper: TransactionHelper,
    get_backoff_fn: Callable[[StageExecution, TaskExecution, RunTask, int], timedelta],
    recorder: EventRecorder | None,
) -> None:
    """Process a task result.

    Uses atomic transactions to ensure stage updates and message pushes
    are committed together. This prevents orphaned workflows where the
    stage is saved but the continuation message is lost.

    Args:
        stage: The stage execution
        task_model: The task execution model
        result: The task result to process
        message: The original RunTask message
        txn_helper: Transaction helper for atomic operations
        get_backoff_fn: Function to get backoff period for retries
        recorder: The event recorder of the handler, if it has one
    """
    # Store outputs in stage (with defensive type checks for user-defined tasks)
    if result.context and isinstance(result.context, dict):
        stage.context.update(result.context)
    if result.outputs and isinstance(result.outputs, dict):
        stage.outputs.update(result.outputs)

    if result.status == WorkflowStatus.REDIRECT and not result.target_stage_ref_id:
        result = replace(result, status=WorkflowStatus.TERMINAL)
        stage.context["error"] = "REDIRECT result without target_stage_ref_id"
    stage.scheduled_time = result.scheduled_time if result.status == WorkflowStatus.RUNNING else None

    if result.status in (WorkflowStatus.TERMINAL, WorkflowStatus.FAILED_CONTINUE):
        error = error_in((result.context or {}).get("error"))
        if error is not None:
            task_model.set_exception_details({"details": {"error": truncate_error(error)}})

    # Handle based on status - use atomic transactions
    if result.status == WorkflowStatus.RUNNING:
        _handle_running(stage, task_model, message, txn_helper, get_backoff_fn)

    elif result.status == WorkflowStatus.REDIRECT and result.target_stage_ref_id:
        _handle_redirect(stage, task_model, result, message, txn_helper)

    elif result.status in {
        WorkflowStatus.SUCCEEDED,
        WorkflowStatus.REDIRECT,
        WorkflowStatus.SKIPPED,
        WorkflowStatus.FAILED_CONTINUE,
        WorkflowStatus.STOPPED,
    }:
        _handle_success_like(stage, result, message, txn_helper)

    elif result.status == WorkflowStatus.SUSPENDED:
        _handle_suspended(stage, task_model, result, message, txn_helper, recorder)

    elif result.status == WorkflowStatus.CANCELED:
        _handle_canceled(stage, result, message, txn_helper)

    elif result.status == WorkflowStatus.TERMINAL:
        _handle_terminal(stage, result, message, txn_helper)

    else:
        _handle_unhandled(stage, task_model, result, message, txn_helper)


def _handle_running(
    stage: StageExecution,
    task_model: TaskExecution,
    message: RunTask,
    txn_helper: TransactionHelper,
    get_backoff_fn: Callable[[StageExecution, TaskExecution, RunTask, int], timedelta],
) -> None:
    """Handle RUNNING status - task needs to be re-executed."""
    delay = get_backoff_fn(stage, task_model, message, 1)
    if isinstance(stage.scheduled_time, int) and not isinstance(stage.scheduled_time, bool):
        until_scheduled = timedelta(milliseconds=stage.scheduled_time - int(time.time() * 1000))
        delay = max(delay, until_scheduled)

    txn_helper.execute_atomic(
        stage=stage,
        source_message=message,
        messages_to_push=[(replace(message, message_id=None, retry_count=0), delay.total_seconds())],
        handler_name="RunTask",
    )

    logger.debug(
        "Task %s still running, re-queuing with %s delay",
        task_model.name,
        delay,
    )


def _handle_redirect(
    stage: StageExecution,
    task_model: TaskExecution,
    result: TaskResult,
    message: RunTask,
    txn_helper: TransactionHelper,
) -> None:
    """Handle REDIRECT status - dynamic routing to a different stage."""
    target = result.target_stage_ref_id
    if target is None:
        raise ValueError("REDIRECT result without target_stage_ref_id")

    logger.info("Task %s requested jump to stage %s", task_model.name, target)
    record_jump(stage, task_model, target, result.context or {}, result.outputs or {})

    # Atomic: store stage + mark processed + push JumpToStage + CompleteTask
    txn_helper.execute_atomic(
        stage=stage,
        source_message=message,
        messages_to_push=[
            (
                JumpToStage(
                    execution_type=message.execution_type,
                    execution_id=message.execution_id,
                    stage_id=message.stage_id,
                    target_stage_ref_id=target,
                    jump_context=result.context or {},
                    jump_outputs=result.outputs or {},
                ),
                None,
            ),
            (
                CompleteTask(
                    execution_type=message.execution_type,
                    execution_id=message.execution_id,
                    stage_id=message.stage_id,
                    task_id=message.task_id,
                    generation=message.generation,
                    status=result.status,
                ),
                None,
            ),
        ],
        handler_name="RunTask",
    )


def _handle_success_like(
    stage: StageExecution,
    result: TaskResult,
    message: RunTask,
    txn_helper: TransactionHelper,
) -> None:
    """Handle success-like statuses (SUCCEEDED, SKIPPED, FAILED_CONTINUE, STOPPED)."""
    txn_helper.execute_atomic(
        stage=stage,
        source_message=message,
        messages_to_push=[
            (
                CompleteTask(
                    execution_type=message.execution_type,
                    execution_id=message.execution_id,
                    stage_id=message.stage_id,
                    task_id=message.task_id,
                    generation=message.generation,
                    status=result.status,
                ),
                None,
            )
        ],
        handler_name="RunTask",
    )


def _handle_suspended(
    stage: StageExecution,
    task_model: TaskExecution,
    result: TaskResult,
    message: RunTask,
    txn_helper: TransactionHelper,
    recorder: EventRecorder | None,
) -> None:
    """The task waits for a signal (WCP-23/24).

    A pending signal is consumed in the transaction that saves the resumed stage,
    so a save that rolls back leaves the signal where it was. Without one, the
    task and stage are stored SUSPENDED and the only message pushed is the wake
    the result asked for with wake_after.
    """
    from stabilize.queue.messages import RunTask as RunTaskMsg

    logger.info("Task %s suspended, waiting for signal", task_model.name)
    repository = txn_helper.repository
    store_backed = repository.supports_signal_storage()
    signal_keys = ("_signal_name", "_signal_data", "_buffered_signals")
    before = {key: stage.context[key] for key in signal_keys if key in stage.context}
    resumed = False

    def resume_or_wait(txn: StoreTransaction) -> list[tuple[Message, float | None]]:
        nonlocal resumed
        txn.lock_stage(stage.id)
        for key in signal_keys:
            stage.context.pop(key, None)
        stage.context.update(before)
        task_model.status = WorkflowStatus.SUSPENDED
        stage.status = WorkflowStatus.SUSPENDED
        signal: dict[str, Any] | None = None
        buffered = list(stage.context.get("_buffered_signals", []))
        if buffered:
            signal = buffered.pop(0)
            if buffered:
                stage.context["_buffered_signals"] = buffered
            else:
                stage.context.pop("_buffered_signals", None)
        elif store_backed:
            signal = txn.consume_signal(stage.execution.id, stage.ref_id)
        resumed = bool(signal)
        if not signal:
            return arm_wake(stage, result, message.execution_type)
        clear_wake(stage)
        stage.context["_signal_name"] = signal.get("signal_name", "")
        stage.context["_signal_data"] = signal.get("signal_data", {})
        stage.status = WorkflowStatus.RUNNING
        task_model.status = WorkflowStatus.RUNNING
        return [
            (
                RunTaskMsg(
                    execution_type=message.execution_type,
                    execution_id=message.execution_id,
                    stage_id=message.stage_id,
                    task_id=task_model.id,
                    generation=task_model.generation,
                    task_type=message.task_type,
                ),
                None,
            )
        ]

    def record_suspension() -> None:
        if resumed:
            return
        if recorder is not None:
            recorder.record_stage_suspended(stage, source_handler="RunTaskHandler")

    txn_helper.execute_atomic(
        stage=stage,
        source_message=message,
        handler_name="RunTask",
        during_txn=record_suspension,
        within=resume_or_wait,
    )


def _handle_canceled(
    stage: StageExecution,
    result: TaskResult,
    message: RunTask,
    txn_helper: TransactionHelper,
) -> None:
    """Handle CANCELED status."""
    status = stage.failure_status(default=result.status)

    txn_helper.execute_atomic(
        stage=stage,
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
                    original_status=result.status,
                ),
                None,
            )
        ],
        handler_name="RunTask",
    )


def _handle_terminal(
    stage: StageExecution,
    result: TaskResult,
    message: RunTask,
    txn_helper: TransactionHelper,
) -> None:
    """Handle TERMINAL status."""
    status = stage.failure_status(default=result.status)

    txn_helper.execute_atomic(
        stage=stage,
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
                    original_status=result.status,
                ),
                None,
            )
        ],
        handler_name="RunTask",
    )


def _handle_unhandled(
    stage: StageExecution,
    task_model: TaskExecution,
    result: TaskResult,
    message: RunTask,
    txn_helper: TransactionHelper,
) -> None:
    """Handle unhandled status - treat as error to prevent workflow hang."""
    logger.warning(
        "Unhandled task status %s for task %s, treating as TERMINAL",
        result.status,
        task_model.name,
    )
    status = stage.failure_status(default=WorkflowStatus.TERMINAL)

    txn_helper.execute_atomic(
        stage=stage,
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
                    original_status=result.status,
                ),
                None,
            )
        ],
        handler_name="RunTask",
    )


def get_backoff_period(
    stage: StageExecution,
    task_model: TaskExecution,
    message: RunTask,
    attempt: int,
    task_registry: TaskRegistry,
    task_backoff: ExponentialDelay,
    current_time_fn: Callable[[], int],
) -> timedelta:
    """Calculate backoff period for retry with exponential backoff and jitter.

    Uses configurable ExponentialDelay for consistent backoff calculation.

    Args:
        stage: The stage execution context
        task_model: The task execution model
        message: The RunTask message
        attempt: The current attempt number (1-based)
        task_registry: Registry for looking up task implementations
        task_backoff: Configured exponential delay calculator
        current_time_fn: Function to get current time in milliseconds

    Returns:
        The calculated backoff period
    """
    from stabilize.handlers.run_task.execution import resolve_task
    from stabilize.tasks.registry import TaskNotFoundError

    # Try to get the task and use its backoff if it's a RetryableTask
    try:
        task = resolve_task(message.task_type, task_model, task_registry)
        if isinstance(task, RetryableTask):
            elapsed = timedelta(milliseconds=current_time_fn() - (task_model.start_time or 0))
            return task.get_dynamic_backoff_period(stage, elapsed)
    except TaskNotFoundError:
        pass

    # Use configured ExponentialDelay for consistent backoff
    return timedelta(seconds=task_backoff.for_attempt(attempt))
