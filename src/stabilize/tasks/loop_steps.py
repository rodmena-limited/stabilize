"""The steps of an agent loop, kept on the stage's row while the task runs, so that another run goes on from them."""

from __future__ import annotations

import copy
import logging
import threading
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from ulid import ULID

from stabilize.errors import TransientError
from stabilize.errors.delivery import DeliveryPostponedError
from stabilize.errors.store_errors import is_store_unavailable
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.tenancy import TenancyModeChanged, TenantContextError, TenantMismatchError
from stabilize.tasks.result import TaskResult

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from stabilize.models.stage import StageExecution
    from stabilize.models.task import TaskExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue

logger = logging.getLogger(__name__)

AGENT_LOOP_KEY = "_agent_loop"
BEHIND_SECONDS = 1.0
_FOR_THE_HANDLER = (TenancyModeChanged, TenantMismatchError, TenantContextError, DeliveryPostponedError)


class LoopSteps:
    """What one delivery of a task stores about the agent loops the task runs.

    A task may run several loops one after another. They are told apart by their order and by the name of the
    class that runs them. A loop that starts while another one is open is not stored, and it ends the storing of
    the open one unless it runs inside a tool of that loop.
    """

    def __init__(
        self,
        store: WorkflowStore,
        queue: Queue,
        stage: StageExecution,
        task: TaskExecution,
        save: Callable[[Callable[[], None], str], None],
    ) -> None:
        self._store = store
        self._queue = queue
        self._stage_id = stage.id
        self._task_id = task.id
        self._generation = task.generation
        self._save = save
        record = _record_of(stage)
        self._mark = record.get("mark")
        mine = record if record.get("of") == [task.id, task.generation] else {}
        self._ended: list[dict[str, Any]] = list(mine.get("ended") or [])
        self._name = mine.get("name")
        self._state: dict[str, Any] | None = mine.get("state")
        self._opened = 0
        self._busy = False
        self._on = True
        self._lock = threading.Lock()

    def begin(self, name: str) -> tuple[bool, TaskResult | None, dict[str, Any] | None]:
        """Whether the next loop is stored, the result it had in an earlier run, and else the steps it had made."""
        with self._lock:
            if self._busy:
                self._on = False
                return False, None, None
            self._busy = True
            place = self._opened
            self._opened += 1
            if place < len(self._ended) and self._ended[place]["name"] == name:
                return True, _result(self._ended[place]), None
            known = place == len(self._ended) and self._name == name
            state = self._state if known else None
            del self._ended[place:]
            self._name, self._state = name, None
            return True, None, copy.deepcopy(state)

    def end(self, name: str, result: TaskResult | None) -> None:
        with self._lock:
            self._busy = False
            if result is not None and self._opened > len(self._ended):
                self._ended.append(
                    {
                        "name": name,
                        "status": result.status.name,
                        "context": copy.deepcopy(result.context),
                        "outputs": copy.deepcopy(result.outputs),
                    }
                )

    def store(self, name: str, state: dict[str, Any]) -> None:
        """Store the loop's state on the stage's row.

        Raises:
            DeliveryPostponedError: The task has ended, its workflow is canceled, or another run is further along.
            TransientError: The store is unavailable.
        """
        if not self._on and self._mark is None:
            return
        record: dict[str, Any] = {"of": [self._task_id, self._generation], "mark": str(ULID())}
        if self._on:
            record |= {"ended": self._ended, "name": name, "state": state}
        try:
            self._save(lambda: self._write(record), f"storing a step of task {self._task_id}")
        except _FOR_THE_HANDLER:
            raise
        except Exception as error:
            if is_store_unavailable(error):
                raise TransientError(f"A step of the agent loop could not be stored: {error}", cause=error) from error
            logger.warning("The steps of task %s cannot be stored, and it goes on without: %s", self._task_id, error)
            self._on, self._mark = False, None
            return
        self._mark = record["mark"] if "state" in record else None

    def _write(self, record: dict[str, Any]) -> None:
        stage = self._store.retrieve_stage(self._stage_id)
        task = next((t for t in stage.tasks if t.id == self._task_id), None)
        if (
            task is None
            or task.status != WorkflowStatus.RUNNING
            or task.generation != self._generation
            or stage.execution.is_canceled
            or stage.execution.status.is_complete
        ):
            raise DeliveryPostponedError(f"Task {self._task_id} has ended or is canceled", timedelta(0))
        mark = _record_of(stage).get("mark")
        if mark == record["mark"]:
            return
        if mark != self._mark:
            raise DeliveryPostponedError(
                f"Another run of task {self._task_id} is further along", timedelta(seconds=BEHIND_SECONDS)
            )
        stage.context[AGENT_LOOP_KEY] = record
        with self._store.transaction(self._queue) as txn:
            txn.store_stage(stage)


class OpenLoop:
    """One agent loop of a running task. Outside a processor it stores nothing."""

    def __init__(self, name: str, steps: LoopSteps | None) -> None:
        stored, self.result, self.state = steps.begin(name) if steps is not None else (False, None, None)
        self._name = name
        self._steps = steps if stored else None

    def save(self, state: dict[str, Any]) -> None:
        """Store the state that another run of the task goes on from."""
        if self._steps is not None:
            self._steps.store(self._name, state)

    def close(self) -> None:
        if self._steps is not None:
            self._steps.end(self._name, self.result)


_steps: ContextVar[LoopSteps | None] = ContextVar("stabilize_loop_steps", default=None)


@contextmanager
def bind_loop_steps(steps: LoopSteps | None) -> Iterator[None]:
    token = _steps.set(steps)
    try:
        yield
    finally:
        _steps.reset(token)


@contextmanager
def open_loop(name: str) -> Iterator[OpenLoop]:
    """The next agent loop of the task that runs on this thread; a loop inside one of its tools is not stored."""
    loop = OpenLoop(name, _steps.get())
    token = _steps.set(None)
    try:
        yield loop
    finally:
        _steps.reset(token)
        loop.close()


def clear_loop(stage: StageExecution, task_id: str) -> None:
    """Forget the steps of the task's agent loops, once the task has ended."""
    of = _record_of(stage).get("of")
    if of and of[0] == task_id:
        del stage.context[AGENT_LOOP_KEY]


def _record_of(stage: StageExecution) -> dict[str, Any]:
    record = stage.context.get(AGENT_LOOP_KEY)
    return record if isinstance(record, dict) else {}


def _result(ended: dict[str, Any]) -> TaskResult:
    return TaskResult(
        status=WorkflowStatus[ended["status"]],
        context=copy.deepcopy(ended["context"]),
        outputs=copy.deepcopy(ended["outputs"]),
    )
