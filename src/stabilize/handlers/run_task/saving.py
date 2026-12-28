"""Saving a completed task's result, and what happens when the save fails."""

from __future__ import annotations

import logging
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from stabilize.handlers.conflict_retry import retry_conflicts
from stabilize.handlers.run_task import held_results
from stabilize.handlers.run_task.error import NOT_ABOUT_THE_DATA, complete_with_error, store_refused
from stabilize.handlers.run_task.execution import resolve_task
from stabilize.handlers.run_task.generation import same_generation
from stabilize.handlers.run_task.result import get_backoff_period, process_result
from stabilize.models.stage.displaced_request import DISPLACED_REQUEST, displaced_record
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.save_window import keep_saving
from stabilize.tasks.registry import TaskNotFoundError

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import timedelta

    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution
    from stabilize.queue.messages import RunTask
    from stabilize.resilience.config import HandlerConfig
    from stabilize.tasks.result import TaskResult

logger = logging.getLogger(__name__)


def save_or_hold(handler: Any, task_model: TaskExecution, result: TaskResult, message: RunTask) -> None:
    """Save result, for as long as the delivery may; then hold it and re-raise for the redelivery.

    If the store refuses the result itself, the task completes TERMINAL with the reason,
    because a redelivery would be refused the same way.
    """
    try:
        handler._process_result_safely(message.stage_id, task_model.id, result, message)
    except NOT_ABOUT_THE_DATA:
        raise
    except Exception as e:
        if not store_refused(e):
            held_results.hold(task_model, result, handler.repository, message.stage_id)
            logger.exception(
                "Task %s completed but its result could not be saved; holding it for the redelivery",
                task_model.id,
            )
            raise
        logger.error("Task %s completed but its result cannot be stored: %s", task_model.name, e)
        stage = handler.repository.retrieve_stage(message.stage_id)
        complete_with_error(
            stage,
            task_model,
            message,
            f"Task result could not be stored: {type(e).__name__}: {e}",
            handler.repository,
            handler.txn_helper,
            handler.retry_error_save,
        )


class RunTaskSavingMixin:
    """How the RunTask handler saves a result: the retrying reload, the drop rules, the backoff."""

    repository: Any
    txn_helper: Any
    task_registry: Any
    _task_backoff: Any
    event_recorder: Any
    handler_config: HandlerConfig

    def retry_on_concurrency_error(self, func: Any, context: str = "operation") -> None:
        raise NotImplementedError

    def retry_error_save(self, func: Callable[[], None], context: str = "operation") -> None:
        """Save a task's failure under the ``error_handling_*`` settings, which allow more conflicts."""
        config = self.handler_config
        retries, backoff = config.error_handling_max_retries, config.get_error_handling_backoff_config()
        keep_saving(lambda: retry_conflicts(func, context, retries, backoff), context)

    def current_time_millis(self) -> int:
        raise NotImplementedError

    def _save_result(self, task_model: TaskExecution, result: TaskResult, message: RunTask) -> None:
        save_or_hold(self, task_model, result, message)

    def _with_displaced_request(
        self, stage: StageExecution, task_model: TaskExecution, result: TaskResult, message: RunTask
    ) -> TaskResult:
        """The result, carrying a record of the request keys its context replaces in the stage's context."""
        if not isinstance(result.context, dict) or not result.context:
            return result
        try:
            task = resolve_task(message.task_type, task_model, self.task_registry)
        except TaskNotFoundError:
            return result
        keys = getattr(task, "request_context_keys", ())
        record = displaced_record(stage.context, result.context, keys) if isinstance(keys, tuple) else None
        if record is None:
            return result
        return replace(result, context={**result.context, DISPLACED_REQUEST: record})

    def _record_result_changes(self, stage: StageExecution, result: TaskResult, message: RunTask) -> None:
        """context.updated and outputs.updated for the keys a result changes, held for the result's transaction."""
        recorder = self.event_recorder
        if recorder is None:
            return
        from stabilize.events.base import EntityType

        if isinstance(result.context, dict) and result.context:
            recorder.record_context_updated(
                EntityType.STAGE,
                stage.id,
                message.execution_id,
                result.context,
                version=stage.version,
                source_handler="RunTask",
                held=True,
            )
        if isinstance(result.outputs, dict) and result.outputs:
            recorder.record_outputs_updated(
                EntityType.STAGE,
                stage.id,
                message.execution_id,
                result.outputs,
                version=stage.version,
                source_handler="RunTask",
                held=True,
            )

    def _process_result_safely(
        self,
        stage_id: str,
        task_id: str,
        result: TaskResult,
        message: RunTask,
    ) -> None:
        """Process result with retry on concurrency error."""

        def do_process() -> None:
            # Always reload stage to get latest version
            stage = self.repository.retrieve_stage(stage_id)
            if not stage:
                logger.error("Stage %s not found processing result", stage_id)
                return

            # Find task model
            task_model = next((t for t in stage.tasks if t.id == task_id), None)
            if not task_model:
                logger.error("Task %s not found in stage %s", task_id, stage_id)
                return
            if task_model.status != WorkflowStatus.RUNNING:
                logger.warning(
                    "Dropping the result of task %s; the task is %s, not RUNNING",
                    task_model.name,
                    task_model.status.name,
                )
                self.txn_helper.execute_atomic(source_message=message, handler_name="RunTask")
                return
            if not same_generation(task_model, message):
                logger.warning(
                    "Dropping the result of task %s generation %s; the task is at generation %s",
                    task_model.name,
                    message.generation,
                    task_model.generation,
                )
                self.txn_helper.execute_atomic(source_message=message, handler_name="RunTask")
                return

            saved = self._with_displaced_request(stage, task_model, result, message)
            self._record_result_changes(stage, saved, message)
            process_result(
                stage,
                task_model,
                saved,
                message,
                self.txn_helper,
                self._get_backoff_period,
                self.event_recorder,
            )

        what = f"processing result for task {task_id}"
        keep_saving(lambda: self.retry_on_concurrency_error(do_process, what), what)

    def _get_backoff_period(
        self,
        stage: StageExecution,
        task_model: TaskExecution,
        message: RunTask,
        attempt: int = 1,
    ) -> timedelta:
        """Calculate backoff period for retry."""
        return get_backoff_period(
            stage,
            task_model,
            message,
            attempt,
            self.task_registry,
            self._task_backoff,
            self.current_time_millis,
        )
