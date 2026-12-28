"""Bulkhead management for Stabilize.

Provides per-task-type bulkheads using BulkheadThreading from bulkman.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import TYPE_CHECKING, Any, TypeVar

from bulkman.config import BulkheadConfig as BulkmanConfig
from bulkman.config import ExecutionResult
from bulkman.exceptions import BulkheadShutdownError, BulkheadTimeoutError
from bulkman.threading import BulkheadThreading

from stabilize import metrics
from stabilize.errors import BulkheadCapacityError
from stabilize.resilience.bulkhead_env import env_name
from stabilize.resilience.bulkhead_slots import (
    CAPACITY_RETRY_SECONDS,
    WAIT_LOG_SECONDS,
    Call,
    Reservation,
    SlotLedger,
    bound_reservation,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from stabilize.resilience.config import BulkheadConfig, ResilienceConfig

logger = logging.getLogger(__name__)

T = TypeVar("T")

DEFAULT_NAME = "default"


def _bulkhead(name: str, config: BulkheadConfig) -> BulkheadThreading:
    return BulkheadThreading(
        BulkmanConfig(
            name=f"stabilize_{name}",
            max_concurrent_calls=config.max_concurrent,
            max_queue_size=config.max_queue_size,
            timeout_seconds=config.timeout_seconds,
            circuit_breaker_enabled=False,
        )
    )


class TaskBulkheadManager:
    """Manages per-task-type bulkheads.

    Each configured task type gets its own BulkheadThreading instance with an
    independent thread pool and capacity limit. Every other task type shares
    the default bulkhead.

    Example:
        config = ResilienceConfig.from_env()
        manager = TaskBulkheadManager(config)

        result = manager.execute_with_timeout(
            task_type="shell",
            func=task.execute,
            stage,
            timeout=60.0
        )
    """

    def __init__(self, config: ResilienceConfig) -> None:
        """Initialize bulkhead manager with per-task-type bulkheads.

        Args:
            config: Resilience configuration with bulkhead settings
        """
        self._bulkheads: dict[str, BulkheadThreading] = {}
        self._by_env_name: dict[str, BulkheadThreading] = {}
        self._config = config
        self._shutdown = threading.Event()
        self._slots = SlotLedger()
        self._seen: dict[str, BulkheadThreading] = {}
        self._seen_lock = threading.Lock()

        for task_type, bulkhead_config in config.bulkheads:
            bulkhead = _bulkhead(task_type, bulkhead_config)
            self._bulkheads[task_type] = bulkhead
            self._by_env_name.setdefault(env_name(task_type), bulkhead)
            logger.debug(
                "Created bulkhead for task type %r with max_concurrent=%s", task_type, bulkhead_config.max_concurrent
            )

        self._default_bulkhead = _bulkhead(DEFAULT_NAME, config.default_bulkhead)

    def get(self, task_type: str) -> BulkheadThreading:
        """Get the bulkhead for a task type.

        A configured name matches a task type exactly, or when both give the same
        name once upper-cased with every character outside A-Z and 0-9 replaced by ``_``.

        Args:
            task_type: The task type (shell, python, http, docker, ssh)

        Returns:
            The BulkheadThreading instance for this task type,
            or the default bulkhead if no configured name matches
        """
        found = self._seen.get(task_type)
        if found is None:
            found = self._bulkheads.get(task_type) or self._by_env_name.get(env_name(task_type), self._default_bulkhead)
            with self._seen_lock:
                self._seen[task_type] = found
        return found

    @property
    def is_shutdown(self) -> bool:
        """Whether shutdown() has been entered on this manager.

        Once true, every underlying bulkhead is terminal: an execute attempt
        raises instead of returning an ExecutionResult.
        """
        return self._shutdown.is_set()

    def execute_with_timeout(
        self,
        task_type: str,
        func: Callable[..., T],
        *args: Any,
        timeout: float | None = None,
        **kwargs: Any,
    ) -> ExecutionResult:
        """Execute a function through the appropriate bulkhead; the timeout counts from when the function starts.

        Args:
            task_type: The task type to select the bulkhead
            func: The function to execute
            *args: Positional arguments for the function
            timeout: Timeout in seconds (overrides bulkhead default)
            **kwargs: Keyword arguments for the function

        Returns:
            ExecutionResult with success/failure status and result/error

        Raises:
            BulkheadCapacityError: The function was not started: no slot within ``bulkhead_wait_seconds``
            BulkheadFullError: The bulkhead's queue is full
            BulkheadShutdownError: The manager shut down before the function started
            BulkheadTimeoutError: The function ran longer than the timeout
        """
        bulkhead = self.get(task_type)
        limit = timeout if timeout is not None else bulkhead.config.timeout_seconds
        call = Call(func)
        submitted = time.monotonic()
        future = bulkhead.execute(call, *args, **kwargs)
        reservation = bound_reservation(bulkhead)
        if reservation is not None:
            reservation.submitted()
        future.add_done_callback(self._slots.slot_freed)
        future.add_done_callback(call.settle)

        call.settled.wait(self._config.bulkhead_wait_seconds)
        if not call.began.is_set() and not future.done() and not future.cancel():
            call.settled.wait()
        if not call.began.is_set():
            waited = time.monotonic() - submitted
            if self._shutdown.is_set():
                raise BulkheadShutdownError(f"BulkheadThreading '{bulkhead.name}' shut down before the call started")
            raise BulkheadCapacityError(
                f"No slot in bulkhead '{bulkhead.name}' (limit {bulkhead.config.max_concurrent_calls}) "
                f"after {waited:.1f}s; the call was not started",
                retry_after=CAPACITY_RETRY_SECONDS,
            )

        self._record_wait(task_type, bulkhead, call.started - submitted)
        remaining = None if limit is None else max(0.0, limit - (time.monotonic() - call.started))
        try:
            return future.result(timeout=remaining)
        except TimeoutError:
            raise BulkheadTimeoutError(
                f"BulkheadThreading '{bulkhead.name}' execution timed out after {limit}s"
            ) from None

    @staticmethod
    def _record_wait(task_type: str, bulkhead: BulkheadThreading, waited: float) -> None:
        metrics.histogram("task_bulkhead_wait_seconds", waited, task_type=task_type, bulkhead=bulkhead.name)
        if waited > WAIT_LOG_SECONDS:
            logger.info(
                "A %s task waited %.1fs for a slot in bulkhead '%s' (limit %d)",
                task_type,
                waited,
                bulkhead.name,
                bulkhead.config.max_concurrent_calls,
            )

    def reserve(self, task_type: str) -> Reservation | None:
        """Hold one execution slot of the task type's bulkhead for a claimed RunTask; None when it has none free."""
        return self._slots.reserve(self.get(task_type))

    def saturated(self) -> frozenset[str]:
        """The task types seen so far whose bulkhead has no free execution slot."""
        with self._seen_lock:
            seen = list(self._seen.items())
        full = {id(bulkhead) for bulkhead in {found for _, found in seen} if self._slots.full(bulkhead)}
        return frozenset(task_type for task_type, bulkhead in seen if id(bulkhead) in full)

    def on_slot_freed(self, listener: Callable[[], None]) -> None:
        """Call *listener* when a slot frees after a bulkhead was reported saturated."""
        self._slots.listen(listener)

    def forget_listener(self, listener: Callable[[], None]) -> None:
        self._slots.forget(listener)

    def get_all_stats(self) -> dict[str, dict[str, Any]]:
        """Get statistics for all bulkheads.

        Returns:
            Dict mapping task type to bulkhead statistics
        """
        stats = {}
        for name, bulkhead in self._bulkheads.items():
            stats[name] = bulkhead.get_stats()
        stats[DEFAULT_NAME] = self._default_bulkhead.get_stats()
        return stats

    def shutdown(self, wait: bool = True, timeout: float | None = None) -> None:
        """Shutdown all bulkheads.

        Distributes timeout budget across bulkheads. If a bulkhead finishes
        quickly, remaining time is redistributed to subsequent bulkheads.

        Idempotent: calling this more than once is safe.

        Args:
            wait: Whether to wait for pending tasks to complete
            timeout: Maximum time to wait for shutdown (total across all bulkheads)
        """
        self._shutdown.set()

        start = time.monotonic()
        remaining = timeout

        for name, bulkhead in self._bulkheads.items():
            logger.debug("Shutting down bulkhead '%s'", name)
            if remaining is not None and remaining <= 0:
                bulkhead.shutdown(wait=False)
            else:
                bulkhead.shutdown(wait=wait, timeout=remaining)

            if timeout is not None:
                elapsed = time.monotonic() - start
                remaining = timeout - elapsed

        if remaining is not None and remaining <= 0:
            self._default_bulkhead.shutdown(wait=False)
        else:
            self._default_bulkhead.shutdown(wait=wait, timeout=remaining)

        logger.info("All bulkheads shut down")
