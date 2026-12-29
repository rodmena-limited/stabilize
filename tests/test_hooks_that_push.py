"""Task hooks and finalizers that send messages in a transaction of their own."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, Task, TaskResult
from stabilize.finalizers import get_finalizer_registry
from stabilize.models.stage.definition import stage_to_definition
from stabilize.models.status import WorkflowStatus as S
from stabilize.persistence import committed_marks
from stabilize.persistence.committed_marks import delivery_exempt
from stabilize.queue.messages import SignalStage
from stabilize.tasks.interface import RetryableTask
from stabilize.tasks.sub_workflow import SubWorkflowTask
from tests.flow_engine import Engine, by_ref, show, stage

CHILD = "_sub_workflow_id"


class Suspends(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.suspend()


def _signal(stage_id: str, execution_id: str) -> SignalStage:
    return SignalStage(execution_type="PIPELINE", execution_id=execution_id, stage_id=stage_id, signal_name="note")


def _sends(store: Any, queue: Any, sent: list[str]) -> Callable[[StageExecution, str], None]:
    def send(s: StageExecution, hook: str) -> None:
        with store.transaction(queue) as txn:
            txn.push_message(_signal(s.id, s.execution.id), delay=3600)
        sent.append(hook)

    return send


def _until(engine: Engine, wid: str, met: Callable[[Any], bool]) -> Any:
    for _ in range(600):
        wf = engine.store.retrieve(wid)
        if met(wf):
            return wf
        engine.processor.process_one()
    raise AssertionError(show(engine.store.retrieve(wid), engine))


@pytest.mark.parametrize("timeout", [False, True])
def test_a_canceled_sub_workflow_leaves_the_delivery_whole(
    file_repository: Any, file_queue: Any, timeout: bool
) -> None:
    child = {"application": "child", "name": "child", "stages": [stage_to_definition(stage("c0", "suspends"))]}
    context: dict[str, Any] = {"_sub_workflow_config": child}
    if timeout:
        context["sub_workflow_timeout_seconds"] = 1
    engine = Engine(file_repository, file_queue, {"sub": SubWorkflowTask(), "suspends": Suspends()})
    wid = engine.start([stage("parent", "sub", context=context)])
    wf = _until(engine, wid, lambda one: one.stages[0].context.get(CHILD))
    child_id = wf.stages[0].context[CHILD]
    _until(engine, child_id, lambda one: one.stages[0].status == S.SUSPENDED)
    if not timeout:
        Orchestrator(file_queue, store=file_repository).cancel(file_repository.retrieve(wid), "operator", "enough")
    wf = engine.drive(wid, timeout=20, idle=5)
    assert wf.status == (S.TERMINAL if timeout else S.CANCELED), show(wf, engine)
    after = engine.drive(child_id, timeout=10)
    assert after.status == S.CANCELED, show(after, engine)
    assert engine.processor.delivery_defects == []


class Hooked(RetryableTask):
    """Sends a message from each of its hooks."""

    def __init__(self, send: Callable[[StageExecution, str], None], ends: str) -> None:
        self.send, self.ends = send, ends

    def get_timeout(self) -> timedelta:
        return timedelta(milliseconds=50) if self.ends == "on_timeout" else timedelta(minutes=1)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=100)

    def execute(self, s: StageExecution) -> TaskResult:
        if self.ends == "finalizer":
            get_finalizer_registry().register(s.id, "sends", lambda: self.send(s, "finalizer"))
        return TaskResult.success() if self.ends in ("on_cleanup", "finalizer") else TaskResult.running()

    def on_cancel(self, s: StageExecution) -> TaskResult | None:
        self.send(s, "on_cancel")
        return None

    def on_timeout(self, s: StageExecution) -> TaskResult | None:
        self.send(s, "on_timeout")
        return None

    def on_cleanup(self, s: StageExecution) -> None:
        self.send(s, "on_cleanup")


@pytest.mark.parametrize("hook", ["on_cancel", "on_timeout", "on_cleanup", "finalizer"])
def test_a_hook_that_sends_a_message_leaves_the_delivery_whole(
    file_repository: Any, file_queue: Any, hook: str
) -> None:
    sent: list[str] = []
    engine = Engine(file_repository, file_queue, {"hooked": Hooked(_sends(file_repository, file_queue, sent), hook)})
    wid = engine.start([stage("one", "hooked")])
    if hook == "on_cancel":
        wf = _until(engine, wid, lambda one: by_ref(one, "one").tasks[0].status == S.RUNNING)
        Orchestrator(file_queue, store=file_repository).cancel(wf, "operator", "enough")
    wf = engine.drive(wid, timeout=10)
    file_queue.purge_workflow(wid)
    assert wf.status.is_complete, show(wf, engine)
    assert hook in sent, sent
    assert engine.processor.delivery_defects == []


@pytest.mark.parametrize("exempt", [False, True])
def test_only_the_push_of_a_handler_has_to_mark_its_message(
    file_repository: Any, file_queue: Any, exempt: bool
) -> None:
    engine = Engine(file_repository, file_queue, {"suspends": Suspends()})
    wid = engine.start([stage("one", "suspends")])
    signal = _signal(file_repository.retrieve(wid).stages[0].id, wid)

    def push() -> None:
        with file_repository.transaction(file_queue) as txn:
            txn.push_message(signal, delay=3600)

    committed_marks.begin_delivery()
    try:
        if exempt:
            with delivery_exempt():
                push()
        else:
            push()
    finally:
        committed_marks.end_delivery()
    reasons = committed_marks.delivery_defects("7")
    committed_marks.clear_committed()
    file_queue.purge_workflow(wid)
    assert reasons == ([] if exempt else ["a transaction pushed without marking 7"])
