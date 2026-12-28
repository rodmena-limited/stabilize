"""Results of tasks that completed but could not be saved, kept for the redelivery."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.task import TaskExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.tasks.result import TaskResult


@dataclass(frozen=True)
class HeldResult:
    start_time: int | None
    result: TaskResult
    stage_id: str | None
    origin: tuple[Any, ...]


_held: dict[str, HeldResult] = {}
_lock = threading.Lock()


def _origin(store: WorkflowStore | None) -> tuple[Any, ...]:
    return tuple(getattr(store, name, None) for name in ("connection_string", "schema", "tenant"))


def hold(
    task_model: TaskExecution,
    result: TaskResult,
    store: WorkflowStore | None = None,
    stage_id: str | None = None,
) -> None:
    """Keep result for the next delivery of this execution of the task."""
    with _lock:
        _held[task_model.id] = HeldResult(task_model.start_time, result, stage_id, _origin(store))


def take(task_model: TaskExecution) -> TaskResult | None:
    """Return and forget the held result, only if it belongs to this execution."""
    with _lock:
        held = _held.pop(task_model.id, None)
    if held is None or held.start_time != task_model.start_time:
        return None
    return held.result


def drop_finished(store: WorkflowStore) -> int:
    """Forget each result held for *store* whose task no longer waits for it; returns how many."""
    origin = _origin(store)
    with _lock:
        waiting = [(task_id, held) for task_id, held in _held.items() if held.origin == origin and held.stage_id]
    dropped = 0
    for task_id, held in waiting:
        if held.stage_id is None or _still_wanted(store, held.stage_id, task_id, held.start_time):
            continue
        with _lock:
            if _held.get(task_id) is held:
                del _held[task_id]
                dropped += 1
    return dropped


def _still_wanted(store: WorkflowStore, stage_id: str, task_id: str, start_time: int | None) -> bool:
    try:
        stage = store.retrieve_stage(stage_id)
    except ValueError:
        return False
    task = next((t for t in stage.tasks if t.id == task_id), None)
    return task is not None and task.status == WorkflowStatus.RUNNING and task.start_time == start_time


def clear() -> None:
    with _lock:
        _held.clear()
