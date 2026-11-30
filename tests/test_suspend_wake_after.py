from __future__ import annotations

import inspect
import time
from datetime import timedelta
from typing import Any

from stabilize import StageExecution, TaskResult
from stabilize.hitl import send_signal
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.recovery import WorkflowRecovery
from stabilize.tasks.interface import Task
from tests.audit_support import drive, drop_first, make_processor, stage, start

RUNS: dict[str, list[dict[str, Any]]] = {}
NO_WAKE_AFTER = "TaskResult.suspend has no wake_after"


def _has_wake_after() -> bool:
    return "wake_after" in inspect.signature(TaskResult.suspend).parameters


class Waiter(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        runs = RUNS.setdefault(stage.execution.id, [])
        seen = {
            "at": time.monotonic(),
            "signal": stage.context.get("_signal_name"),
            "data": stage.context.get("_signal_data"),
            "engine_keys": sorted(k for k in stage.context if k.startswith("_wake")),
        }
        runs.append(seen)
        plan = list(stage.context["plan"])
        if len(runs) > len(plan):
            return TaskResult.success(outputs={"woken_by": seen["signal"]})
        step = plan[len(runs) - 1]
        if step is None:
            return TaskResult.suspend()
        return TaskResult.suspend(wake_after=timedelta(seconds=step), wake_signal="test.backstop")


def _engine(repository: WorkflowStore, queue: Queue, plan: list[float | None]) -> tuple[Any, Any, StageExecution]:
    wf = start(repository, queue, [stage("wait", ["waiter"], context={"plan": plan})])
    processor = make_processor(repository, queue, {"waiter": Waiter})
    return wf, processor, wf.stages[0]


def _stage(repository: WorkflowStore, workflow_id: str) -> StageExecution:
    return repository.retrieve(workflow_id).stages[0]


def test_a_suspended_task_is_woken_once_under_the_name_it_chose(repository: WorkflowStore, queue: Queue) -> None:
    assert _has_wake_after(), NO_WAKE_AFTER
    wf, processor, _ = _engine(repository, queue, [0.6])
    result = drive(processor, repository, wf.id, timeout=10.0, idle=2.5)
    runs = RUNS[wf.id]
    assert result.status == WorkflowStatus.SUCCEEDED
    assert len(runs) == 2, f"the task ran {len(runs)} time(s)"
    assert runs[1]["at"] - runs[0]["at"] >= 0.6
    assert runs[1]["signal"] == "test.backstop"
    assert runs[1]["data"] == {}
    assert runs[1]["engine_keys"] == []
    assert not queue.has_pending_message_for_stage(wf.stages[0].id)


def test_a_wake_left_by_an_earlier_suspension_does_not_resume_a_later_one(
    repository: WorkflowStore, queue: Queue
) -> None:
    assert _has_wake_after(), NO_WAKE_AFTER
    wf, processor, waiting = _engine(repository, queue, [0.8, 60.0])
    drive(processor, repository, wf.id, timeout=2.0, idle=0.3)
    assert _stage(repository, wf.id).status == WorkflowStatus.SUSPENDED
    send_signal(queue, wf.id, waiting.id, "outside", store=repository)
    drive(processor, repository, wf.id, timeout=5.0, idle=2.0)
    runs = RUNS[wf.id]
    assert [run["signal"] for run in runs] == [None, "outside"], (
        f"the wake queued for the first suspension resumed the second: {[run['signal'] for run in runs]}"
    )
    assert _stage(repository, wf.id).status == WorkflowStatus.SUSPENDED
    queue.purge_workflow(wf.id)


def test_recovery_reissues_a_due_wake_whose_message_is_gone(repository: WorkflowStore, queue: Queue) -> None:
    assert _has_wake_after(), NO_WAKE_AFTER
    wf, processor, waiting = _engine(repository, queue, [1.0])
    drive(processor, repository, wf.id, timeout=2.0, idle=0.2)
    assert _stage(repository, wf.id).status == WorkflowStatus.SUSPENDED
    recovery = WorkflowRecovery(repository, queue)
    early = [r for r in recovery.recover_pending_workflows() if r.workflow_id == wf.id]
    assert [r.status for r in early] == ["skipped"], "recovery acted while the wake was still queued"
    drive(processor, repository, wf.id, timeout=3.0, idle=1.5, drop=drop_first("SignalStage"))
    assert len(RUNS[wf.id]) == 1
    assert not queue.has_pending_message_for_stage(waiting.id)
    late = [r for r in recovery.recover_pending_workflows() if r.workflow_id == wf.id]
    assert [r.status for r in late] == ["recovered"], f"recovery left a due wake unsent: {late}"
    result = drive(processor, repository, wf.id, timeout=5.0, idle=1.5)
    assert result.status == WorkflowStatus.SUCCEEDED
    assert [run["signal"] for run in RUNS[wf.id]] == [None, "test.backstop"]


def test_suspend_without_wake_after_queues_nothing_and_waits_for_a_signal(
    repository: WorkflowStore, queue: Queue
) -> None:
    wf, processor, waiting = _engine(repository, queue, [None])
    drive(processor, repository, wf.id, timeout=2.0, idle=1.0)
    suspended = _stage(repository, wf.id)
    assert suspended.status == WorkflowStatus.SUSPENDED
    assert not queue.has_pending_message_for_stage(waiting.id)
    assert [k for k in suspended.context if k.startswith("_wake")] == []
    swept = [r for r in WorkflowRecovery(repository, queue).recover_pending_workflows() if r.workflow_id == wf.id]
    assert [r.status for r in swept] == ["skipped"]
    send_signal(queue, wf.id, waiting.id, "outside", store=repository)
    result = drive(processor, repository, wf.id, timeout=5.0, idle=1.5)
    assert result.status == WorkflowStatus.SUCCEEDED
    assert [run["signal"] for run in RUNS[wf.id]] == [None, "outside"]
