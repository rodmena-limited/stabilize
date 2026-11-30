from __future__ import annotations

from datetime import timedelta
from typing import Any

from stabilize import StageExecution, TaskExecution, TaskResult
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import AddMultiInstance
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.tasks.interface import RetryableTask, Task
from tests.audit_support import make_processor

RUNS: dict[str, int] = {}
RELEASED: set[tuple[str, str]] = set()
JOIN = "mi_mi_join"


class Hold(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=100)

    def execute(self, stage: StageExecution) -> TaskResult:
        if (stage.execution.id, stage.ref_id) in RELEASED:
            return TaskResult.success()
        return TaskResult.running()


class Mark(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RUNS[stage.ref_id] = RUNS.get(stage.ref_id, 0) + 1
        return TaskResult.success(outputs={"ran": stage.ref_id})


class Boom(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.terminal("the instance failed")


class WorkStageBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "work"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("mark", "mark", stage_start=True, stage_end=True)]


class GatedStageBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "gated"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("hold", "hold", stage_start=True, stage_end=True)]


class BrokenStageBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "broken"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("boom", "boom", stage_start=True, stage_end=True)]


TASKS = {"hold": Hold, "mark": Mark, "boom": Boom}


def held(ref: str, needs: set[str] | None = None) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="holdparent",
        name=ref,
        requisite_stage_ref_ids=set(needs or set()),
        tasks=[TaskExecution.create("hold", "hold", stage_start=True, stage_end=True)],
    )


def processor(repository: WorkflowStore, queue: Queue) -> Any:
    return make_processor(repository, queue, TASKS, task_backoff_min_delay_ms=100, task_backoff_max_delay_ms=100)


def by_ref(repository: WorkflowStore, workflow_id: str) -> dict[str, StageExecution]:
    return {s.ref_id: s for s in repository.retrieve(workflow_id).stages}


def add(queue: Queue, wf: Any, parent: StageExecution, context: dict[str, Any] | None = None) -> None:
    queue.push(
        AddMultiInstance(
            execution_type=wf.type.value,
            execution_id=wf.id,
            stage_id=parent.id,
            instance_context=dict(context or {}),
        )
    )


def reset() -> None:
    register_builder(WorkStageBuilder())
    register_builder(GatedStageBuilder())
    register_builder(BrokenStageBuilder())
    RUNS.clear()
    RELEASED.clear()
