from __future__ import annotations

import threading
from datetime import timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, TaskResult, Workflow
from stabilize.models.status import WorkflowStatus
from stabilize.persistence import committed_marks
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import SignalStage
from stabilize.tasks.handles import current_engine
from stabilize.tasks.interface import Task
from tests.audit_support import drive, make_processor, stage, start

SEEN: dict[str, dict[str, Any]] = {}


def _held(state: Any) -> dict[str, int]:
    return {"bare_pushes": len(state.bare_pushes), "pushes": len(state.pushes), "marked": len(state.marked)}


class Pusher(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        handles = current_engine()
        assert handles is not None
        state = committed_marks._state()
        before = _held(state)
        for _ in range(int(stage.context["count"])):
            message = SignalStage(
                execution_type=stage.execution.type.value,
                execution_id=stage.execution.id,
                stage_id=stage.id,
                signal_name="test.wake",
            )
            if stage.context["how"] == "bare":
                handles.queue.push(message, delay=timedelta(hours=1))
            else:
                with handles.store.transaction(handles.queue) as txn:
                    txn.push_message(message, delay=3600)
        SEEN[stage.execution.id] = {
            "thread": threading.current_thread().name,
            "active": state.active,
            "before": before,
            "after": _held(state),
        }
        return TaskResult.success()


@pytest.mark.parametrize("count", [50, 2000])
@pytest.mark.parametrize("how", ["bare", "transaction"])
def test_pushes_from_a_task_leave_nothing_on_the_thread_that_ran_it(
    file_repository: WorkflowStore, file_queue: Queue, how: str, count: int
) -> None:
    wf = start(file_repository, file_queue, [stage("s", ["pusher"], context={"count": count, "how": how})])
    processor = make_processor(file_repository, file_queue, {"pusher": Pusher})
    result = drive(processor, file_repository, wf.id, timeout=120.0, idle=2.0)
    file_queue.purge_workflow(wf.id)
    assert result.status == WorkflowStatus.SUCCEEDED
    seen = SEEN[wf.id]
    assert seen["thread"] != threading.current_thread().name
    assert seen["active"] is False
    grown = {key: seen["after"][key] - seen["before"][key] for key in seen["after"]}
    assert grown == {"bare_pushes": 0, "pushes": 0, "marked": 0}, (
        f"{count} {how} pushes from Task.execute on {seen['thread']} left {grown} on that thread's delivery state"
    )


def test_starting_workflows_from_an_application_thread_leaves_nothing_on_it(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    orchestrator = Orchestrator(file_queue, store=file_repository)
    seen: dict[str, Any] = {}
    started: list[str] = []

    def application_thread() -> None:
        state = committed_marks._state()
        before = _held(state)
        for n in range(200):
            wf = Workflow.create(application="test", name=f"app-{n}", stages=[stage("s", ["pusher"])])
            file_repository.store(wf)
            orchestrator.start(wf)
            started.append(wf.id)
        seen.update(before=before, after=_held(state), active=state.active)

    thread = threading.Thread(target=application_thread, name="application-thread")
    thread.start()
    thread.join(timeout=120)
    for workflow_id in started:
        file_queue.purge_workflow(workflow_id)
    assert not thread.is_alive()
    assert len(started) == 200
    assert seen["active"] is False
    grown = {key: seen["after"][key] - seen["before"][key] for key in seen["after"]}
    assert grown == {"bare_pushes": 0, "pushes": 0, "marked": 0}, (
        f"200 Orchestrator.start calls on one application thread left {grown} on its delivery state"
    )


def test_a_bare_push_while_a_delivery_is_active_is_still_recorded_and_reported(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    wf = start(file_repository, file_queue, [stage("s", ["pusher"], context={"count": 0, "how": "bare"})])
    message = SignalStage(
        execution_type=wf.type.value, execution_id=wf.id, stage_id=wf.stages[0].id, signal_name="test.wake"
    )
    committed_marks.begin_delivery()
    try:
        file_queue.push(message, delay=timedelta(hours=1))
    finally:
        committed_marks.end_delivery()
    reasons = committed_marks.delivery_defects(None)
    committed_marks.clear_committed()
    file_queue.purge_workflow(wf.id)
    assert reasons == ["SignalStage was pushed outside any store transaction"]
