"""Tasks that wait for the state of the other stages of their workflow."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Any

from stabilize import StageExecution, TaskResult
from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.interface import RetryableTask

Statuses = dict[str, S]


class Until(RetryableTask):
    """Answers RUNNING until *met* accepts the stages of the workflow by ref_id, and then *result*."""

    def __init__(self, store: Any, met: Callable[[Statuses], bool], result: TaskResult) -> None:
        self.store, self.met, self.result = store, met, result

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=20)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)

    def execute(self, s: StageExecution) -> TaskResult:
        statuses = {one.ref_id: one.status for one in self.store.retrieve(s.execution.id).stages}
        return self.result if self.met(statuses) else TaskResult.running()


def ended(ref: str) -> Callable[[Statuses], bool]:
    return lambda statuses: statuses[ref].is_complete


def never(_statuses: Statuses) -> bool:
    return False
