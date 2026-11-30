from __future__ import annotations

import time

from stabilize import StageExecution, TaskResult
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.stages.builder import get_default_factory
from stabilize.tasks.builtins import BUILTIN_ALIASES
from stabilize.tasks.interface import Task
from tests.audit_support import drive, make_processor, stage, start

RAN: dict[str, float] = {}


class Mark(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RAN[stage.execution.id] = time.monotonic()
        return TaskResult.success()


def _timer(context: dict[str, object]) -> StageExecution:
    return StageExecution(ref_id="wait", type="timer", name="wait", context=dict(context), tasks=[])


def test_every_builtin_task_alias_names_a_registered_stage_builder() -> None:
    factory = get_default_factory()
    missing = sorted(alias for alias in BUILTIN_ALIASES if not factory.has(alias))
    assert missing == [], f"builtin task names with no stage builder: {missing}"


def test_a_timer_stage_with_no_task_holds_what_follows_until_it_is_due(repository: WorkflowStore, queue: Queue) -> None:
    began = time.monotonic()
    wf = start(repository, queue, [_timer({"duration_seconds": 1.5}), stage("then", ["mark"], needs={"wait"})])
    processor = make_processor(repository, queue, {"mark": Mark})
    drive(processor, repository, wf.id, timeout=1.0, idle=0.6)
    early = RAN.get(wf.id)
    assert early is None, f"the stage after a timer stage ran {early - began:.2f} s in, before the 1.5 s timer was due"
    result = drive(processor, repository, wf.id, timeout=10.0, idle=2.5)
    assert result.status == WorkflowStatus.SUCCEEDED
    assert RAN[wf.id] - began >= 1.5


def test_a_timer_stage_with_no_due_time_fails_and_what_follows_does_not_run(
    repository: WorkflowStore, queue: Queue
) -> None:
    wf = start(repository, queue, [_timer({}), stage("then", ["mark"], needs={"wait"})])
    processor = make_processor(repository, queue, {"mark": Mark})
    result = drive(processor, repository, wf.id, timeout=10.0, idle=1.5)
    assert wf.id not in RAN, "the stage after a timer stage with no due time ran"
    assert result.status == WorkflowStatus.TERMINAL
