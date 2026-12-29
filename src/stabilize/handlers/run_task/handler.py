"""RunTaskHandler - executes tasks.

This is the handler that actually runs task implementations.
It handles execution, retries, timeouts, and result processing.

Uses bulkman for bulkhead pattern (per-task-type isolation) and
resilient_circuit for circuit breaker protection.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from datetime import timedelta
from typing import TYPE_CHECKING, ClassVar

from resilient_circuit import ExponentialDelay

from stabilize.errors import (
    DeliveryPostponedError,
    DuplicateDeliveryError,
    TaskTimeoutError,
    TransientVerificationError,
    VerificationError,
    is_transient,
)
from stabilize.handlers.base import StabilizeHandler
from stabilize.handlers.run_task import held_results
from stabilize.handlers.run_task.error import (
    complete_with_error,
    handle_cancellation,
    handle_exception,
)
from stabilize.handlers.run_task.execution import execute_with_timeout, resolve_task
from stabilize.handlers.run_task.generation import same_generation
from stabilize.handlers.run_task.guards import (
    CONVERTED_BASE_EXCEPTIONS,
    as_task_error,
    complete_timed_out,
    ungated_skip,
    with_gate_record,
)
from stabilize.handlers.run_task.lease import build_task_lease
from stabilize.handlers.run_task.saving import RunTaskSavingMixin
from stabilize.handlers.run_task.turns import TurnDelays
from stabilize.handlers.run_task.verification import verify_task_outputs
from stabilize.metrics import Timer
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.tenancy import TenancyModeChanged, TenantContextError, TenantMismatchError
from stabilize.persistence.transaction import TransactionHelper
from stabilize.queue.messages import CompleteTask, PauseTask, RunTask
from stabilize.resilience.bulkheads import TaskBulkheadManager
from stabilize.resilience.cancellation import register_token, unregister_token
from stabilize.resilience.circuits import WorkflowCircuitFactory
from stabilize.resilience.config import HandlerConfig, ResilienceConfig
from stabilize.resilience.process_executor import ProcessIsolatedTaskExecutor
from stabilize.resilience.timeouts import TimeoutManager
from stabilize.tasks.handles import bind_engine, is_in_memory
from stabilize.tasks.interface import RetryableTask
from stabilize.tasks.loop_steps import LoopSteps, bind_loop_steps
from stabilize.tasks.registry import TaskNotFoundError, TaskRegistry

if TYPE_CHECKING:
    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue
    from stabilize.tasks.interface import Task

logger = logging.getLogger(__name__)


class RunTaskHandler(StabilizeHandler[RunTask], RunTaskSavingMixin):
    """Handler for RunTask messages.

    This is where tasks are actually executed. The handler:
    1. Resolves the task implementation
    2. Checks for cancellation/pause
    3. Checks for timeout
    4. Executes the task
    5. Processes the result
    """

    # Class-level lock to track tasks currently being executed (prevents duplicate execution)
    # Maps task_id -> start_time (monotonic) for staleness detection
    _executing_tasks: ClassVar[dict[tuple[str, int], float]] = {}
    _executing_lock = threading.Lock()

    def __init__(
        self,
        queue: Queue,
        repository: WorkflowStore,
        task_registry: TaskRegistry,
        retry_delay: timedelta | None = None,
        bulkhead_manager: TaskBulkheadManager | None = None,
        circuit_factory: WorkflowCircuitFactory | None = None,
        handler_config: HandlerConfig | None = None,
        event_recorder: EventRecorder | None = None,
    ) -> None:
        super().__init__(queue, repository, retry_delay, handler_config, event_recorder=event_recorder)
        self.task_registry = task_registry
        self.txn_helper = TransactionHelper(repository, queue, self.handler_config)
        self.timeout_manager = TimeoutManager(self.handler_config.default_task_timeout_seconds)

        # Create backoff calculator from config
        self._task_backoff = ExponentialDelay(
            min_delay=timedelta(milliseconds=self.handler_config.task_backoff_min_delay_ms),
            max_delay=timedelta(milliseconds=self.handler_config.task_backoff_max_delay_ms),
            factor=int(self.handler_config.concurrency_backoff_factor),
            jitter=self.handler_config.concurrency_jitter,
        )

        # Check isolation mode
        self.isolation_mode = os.environ.get("STABILIZE_ISOLATION_MODE", "thread").lower()
        self.process_executor = ProcessIsolatedTaskExecutor() if self.isolation_mode == "process" else None

        worker_id = getattr(queue, "worker_id", None)
        self.task_lease = build_task_lease(repository, worker_id if isinstance(worker_id, str) else None)
        self.turns = TurnDelays(self.retry_delay)

        # Initialize resilience components with defaults if not provided
        if bulkhead_manager is None or circuit_factory is None:
            config = ResilienceConfig.from_env()
            self.bulkhead_manager = bulkhead_manager or TaskBulkheadManager(config)
            self.circuit_factory = circuit_factory or WorkflowCircuitFactory(config)
        else:
            self.bulkhead_manager = bulkhead_manager
            self.circuit_factory = circuit_factory

    @property
    def message_type(self) -> type[RunTask]:
        return RunTask

    def handle(self, message: RunTask) -> None:
        """Handle the RunTask message."""

        def on_task(stage: StageExecution, task_model: TaskExecution) -> None:
            execution = stage.execution

            # IDEMPOTENCY CHECK: Only run tasks that are in RUNNING state
            if task_model.status != WorkflowStatus.RUNNING:
                if task_model.status.is_complete:
                    logger.debug(
                        "Ignoring RunTask for %s - already completed with status %s",
                        task_model.name,
                        task_model.status,
                    )
                else:
                    logger.warning(
                        "Ignoring RunTask for %s - unexpected status %s (expected RUNNING)",
                        task_model.name,
                        task_model.status,
                    )
                held_results.take(task_model)
                if message.message_id:
                    with self.repository.transaction(self.queue) as txn:
                        txn.mark_message_processed(message.message_id)
                return
            if not same_generation(task_model, message):
                logger.info(
                    "Ignoring RunTask for %s - generation %s is not the task's %s",
                    task_model.name,
                    message.generation,
                    task_model.generation,
                )
                held_results.take(task_model)
                self.txn_helper.execute_atomic(source_message=message, handler_name="RunTask")
                return

            held = held_results.take(task_model)
            if held is not None:
                logger.warning("Saving the held result of task %s instead of executing it again", task_model.name)
                self._save_result(task_model, held, message)
                return

            # Resolve task implementation
            try:
                task = resolve_task(message.task_type, task_model, self.task_registry)
            except TaskNotFoundError as e:
                logger.error("Task type not found: %s", message.task_type)
                complete_with_error(
                    stage,
                    task_model,
                    message,
                    str(e),
                    self.repository,
                    self.txn_helper,
                    self.retry_error_save,
                )
                return

            if execution.is_canceled or execution.status.is_complete:
                handle_cancellation(
                    stage,
                    task_model,
                    task,
                    message,
                    self.repository,
                    self.txn_helper,
                    self.retry_error_save,
                )
                return

            if execution.status == WorkflowStatus.PAUSED:
                # Atomic: mark message processed + push PauseTask
                self.txn_helper.execute_atomic(
                    source_message=message,
                    messages_to_push=[
                        (
                            PauseTask(
                                execution_type=message.execution_type,
                                execution_id=message.execution_id,
                                stage_id=message.stage_id,
                                task_id=message.task_id,
                                generation=message.generation,
                            ),
                            None,
                        )
                    ],
                    handler_name="RunTask",
                )
                return

            # Check for manual skip
            if stage.context.get("manualSkip"):
                # Atomic: mark message processed + push CompleteTask
                self.txn_helper.execute_atomic(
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
                                status=WorkflowStatus.SKIPPED,
                            ),
                            None,
                        )
                    ],
                    handler_name="RunTask",
                )
                return

            # Stage-level elapsed time check
            stage_timeout_ms = stage.context.get("stageTimeoutMs")
            paused_ms = int(stage.context.get("_paused_ms") or 0)
            if stage_timeout_ms is not None and stage.start_time:
                stage_elapsed_ms = self.current_time_millis() - stage.start_time - paused_ms
                if stage_elapsed_ms > stage_timeout_ms:
                    logger.info(
                        "Stage %s exceeded stage timeout (%dms > %dms)",
                        stage.name,
                        stage_elapsed_ms,
                        stage_timeout_ms,
                    )
                    complete_with_error(
                        stage,
                        task_model,
                        message,
                        f"Stage exceeded timeout ({stage_elapsed_ms}ms > {stage_timeout_ms}ms)",
                        self.repository,
                        self.txn_helper,
                        self.retry_error_save,
                    )
                    return

            # Total-lifecycle timeout for RetryableTask (execute_with_timeout only caps single calls)
            if isinstance(task, RetryableTask) and task_model.start_time:
                elapsed_ms = self.current_time_millis() - task_model.start_time - paused_ms
                allowed_ms = task.get_dynamic_timeout(stage).total_seconds() * 1000
                if elapsed_ms > allowed_ms:
                    logger.info(
                        "RetryableTask %s exceeded total timeout (%dms > %dms)",
                        task_model.name,
                        elapsed_ms,
                        int(allowed_ms),
                    )
                    complete_timed_out(
                        self,
                        stage,
                        task_model,
                        task,
                        message,
                        f"Task exceeded total timeout ({elapsed_ms}ms > {int(allowed_ms)}ms)",
                    )
                    return

            execution_key = (task_model.id, task_model.generation)
            self._take_turn(execution_key, task_model.name)
            leased = False
            register_token(task_model.id)
            try:
                leased = self._take_lease(task_model)
                self.turns.forget(task_model.id)
                self._refuse_a_handled_redelivery(message)
                self._run(stage, task_model, task, message)
            finally:
                with RunTaskHandler._executing_lock:
                    RunTaskHandler._executing_tasks.pop(execution_key, None)
                unregister_token(task_model.id)
                if leased:
                    self._release_lease(task_model)

        with bind_engine(self.repository, self.queue):
            self.with_task(message, on_task)

    def _take_turn(self, execution_key: tuple[str, int], name: str) -> None:
        """Record that this process executes the task, or postpone the delivery while an earlier run is active."""
        task_id, generation = execution_key
        with RunTaskHandler._executing_lock:
            running = next((key for key in RunTaskHandler._executing_tasks if key[0] == task_id), None)
            if running is None:
                RunTaskHandler._executing_tasks[execution_key] = time.monotonic()
                return
        raise DeliveryPostponedError(
            f"Task {name} generation {running[1]} is still executing in this process; generation {generation} waits",
            self.turns.next(task_id),
        )

    def _take_lease(self, task_model: TaskExecution) -> bool:
        """Acquire the task's lease when leases are on, or postpone the delivery while another worker holds it."""
        if self.task_lease is None:
            return False
        if self.task_lease.acquire(task_model.id):
            return True
        raise DeliveryPostponedError(
            f"Another worker holds the lease of task {task_model.name} ({task_model.id})",
            self.turns.next(task_model.id, self.task_lease.seconds_left(task_model.id)),
        )

    def _refuse_a_handled_redelivery(self, message: RunTask) -> None:
        """Raise when an earlier delivery of the message ended while this one waited for its turn."""
        message_id = message.message_id
        if message_id and message.attempts != 1 and self.repository.is_message_processed(message_id):
            raise DuplicateDeliveryError(message_id)

    def _release_lease(self, task_model: TaskExecution) -> None:
        if self.task_lease is None:
            return
        try:
            self.task_lease.release(task_model.id)
        except Exception as error:
            logger.warning(
                "The lease of task %s could not be released and ends within %d s: %s",
                task_model.name,
                self.task_lease.ttl_ms // 1000,
                error,
            )

    def _loop_steps(self, stage: StageExecution, task_model: TaskExecution) -> LoopSteps | None:
        """Where the task's agent loops store their steps; None where another run could not read them."""
        if self.process_executor is not None or is_in_memory(self.repository):
            return None
        return LoopSteps(self.repository, self.queue, stage, task_model, self.retry_error_save)

    def _run(self, stage: StageExecution, task_model: TaskExecution, task: Task, message: RunTask) -> None:
        """Execute the task and save how it ended."""
        try:
            result = ungated_skip(task, stage, task_model)
            if result is None:
                timeout = self.timeout_manager.get_task_timeout(stage, task)
                with (
                    Timer(
                        "task_duration_seconds",
                        task_type=message.task_type,
                        task_name=task_model.name,
                    ),
                    bind_loop_steps(self._loop_steps(stage, task_model)),
                ):
                    result = execute_with_timeout(
                        task,
                        stage,
                        timeout,
                        message,
                        self.bulkhead_manager,
                        self.circuit_factory,
                        self.process_executor,
                    )
                result = with_gate_record(result, task, stage, task_model)

            verify_task_outputs(stage, result, self.task_registry)
        except TaskTimeoutError as e:
            logger.info("Task %s timed out: %s", task_model.name, e)
            complete_timed_out(self, stage, task_model, task, message, str(e))
        except TransientVerificationError as e:
            logger.info(
                "Verification pending for task %s, will retry: %s",
                task_model.name,
                e,
            )
            handle_exception(
                stage,
                task_model,
                task,
                message,
                e,
                self.repository,
                self.txn_helper,
                self._get_backoff_period,
                self.retry_error_save,
                self.event_recorder,
            )
        except VerificationError as e:
            logger.error("Verification failed for task %s: %s", task_model.name, e)
            complete_with_error(
                stage,
                task_model,
                message,
                str(e),
                self.repository,
                self.txn_helper,
                self.retry_error_save,
            )
        except (TenancyModeChanged, TenantMismatchError, TenantContextError, DeliveryPostponedError):
            raise
        except Exception as e:
            if is_transient(e):
                logger.debug(
                    "Transient error executing task %s: %s",
                    task_model.name,
                    e,
                )
            else:
                logger.exception("Error executing task %s", task_model.name)
            handle_exception(
                stage,
                task_model,
                task,
                message,
                e,
                self.repository,
                self.txn_helper,
                self._get_backoff_period,
                self.retry_error_save,
                self.event_recorder,
            )
        except CONVERTED_BASE_EXCEPTIONS as e:
            logger.error("Task %s raised %s", task_model.name, type(e).__name__)
            handle_exception(
                stage,
                task_model,
                task,
                message,
                as_task_error(e),
                self.repository,
                self.txn_helper,
                self._get_backoff_period,
                self.retry_error_save,
                self.event_recorder,
            )
        else:
            self._save_result(task_model, result, message)
