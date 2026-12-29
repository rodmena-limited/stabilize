"""Who holds a slot of a limited pipeline, and how many signals a stage keeps when they arrive at once."""

from __future__ import annotations

import threading
import uuid
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, SubWorkflowTask, Task, TaskResult, Workflow
from stabilize.handlers.signal_stage import SignalStageHandler
from stabilize.launcher import WorkflowLauncher
from stabilize.models.stage.definition import stage_to_definition
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import SignalStage
from stabilize.resilience.config import HandlerConfig
from tests.flow_engine import Engine, by_ref, show, stage


class Waits(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success() if s.context.get("_signal_name") else TaskResult.suspend()


def _limited(engine: Engine, cfg: str, keep: bool = True) -> str:
    wf = Workflow.create(application="repro", name="limited", stages=[stage("s", "waits")], pipeline_config_id=cfg)
    wf.is_limit_concurrent, wf.max_concurrent_executions, wf.keep_waiting_pipelines = True, 1, keep
    engine.store.store(wf)
    Orchestrator(engine.queue, store=engine.store).start(wf)
    engine.processor.process_all(timeout=5.0)
    return wf.id


def _status(engine: Engine, wid: str) -> S:
    engine.processor.process_all(timeout=5.0)
    return engine.store.retrieve(wid).status


def _signal(engine: Engine, wid: str) -> None:
    waiting = by_ref(engine.store.retrieve(wid), "s")
    engine.queue.push(
        SignalStage(execution_type="PIPELINE", execution_id=wid, stage_id=waiting.id, signal_name="go", persistent=True)
    )


@pytest.mark.parametrize("then", ["unpaused", "canceled"])
def test_a_paused_workflow_keeps_its_slot_until_it_ends(repository: Any, queue: Any, then: str) -> None:
    engine = Engine(repository, queue, {"waits": Waits()})
    cfg = uuid.uuid4().hex
    control = Orchestrator(queue, store=repository)
    first = _limited(engine, cfg)
    repository.pause(first, "operator")
    second = _limited(engine, cfg)
    assert (_status(engine, first), _status(engine, second)) == (S.PAUSED, S.BUFFERED)
    if then == "unpaused":
        control.unpause(repository.retrieve(first))
        assert (_status(engine, first), _status(engine, second)) == (S.RUNNING, S.BUFFERED)
        _signal(engine, first)
        assert _status(engine, first) == S.SUCCEEDED
    else:
        control.cancel(repository.retrieve(first), "operator", "no longer needed")
        assert _status(engine, first) == S.CANCELED
    assert _status(engine, second) == S.RUNNING


def test_a_workflow_paused_in_the_line_holds_no_slot(repository: Any, queue: Any) -> None:
    engine = Engine(repository, queue, {"waits": Waits()})
    cfg = uuid.uuid4().hex
    first, waiting = _limited(engine, cfg), _limited(engine, cfg)
    repository.pause(waiting, "operator")
    third = _limited(engine, cfg)
    _signal(engine, first)
    assert _status(engine, first) == S.SUCCEEDED
    assert _status(engine, third) == S.RUNNING


def test_canceling_a_waiting_workflow_leaves_the_others_in_the_line(repository: Any, queue: Any) -> None:
    engine = Engine(repository, queue, {"waits": Waits()})
    cfg = uuid.uuid4().hex
    first, second, third = (_limited(engine, cfg, keep=False) for _ in range(3))
    Orchestrator(queue, store=repository).cancel(repository.retrieve(second), "operator", "not this one")
    assert [_status(engine, wid) for wid in (first, second, third)] == [S.RUNNING, S.CANCELED, S.BUFFERED]


def _persistent(wf: Workflow, name: str) -> SignalStage:
    return SignalStage(
        execution_type="PIPELINE", execution_id=wf.id, stage_id=wf.stages[0].id, signal_name=name, persistent=True
    )


def test_signals_that_arrive_at_once_stay_within_the_limit(file_repository: Any, file_queue: Any) -> None:
    handler = SignalStageHandler(file_queue, file_repository, handler_config=HandlerConfig(signal_buffer_max=2))
    together = threading.Barrier(8)

    def send(wf: Workflow, name: str) -> None:
        together.wait()
        handler.handle(_persistent(wf, name))

    for _ in range(12):
        wf = Workflow.create(application="repro", name="signals", stages=[stage("s", "waits")])
        file_repository.store(wf)
        threads = [threading.Thread(target=send, args=(wf, f"n{i}")) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        assert file_repository.pending_signal_count(wf.id, "s") == 2
    with file_repository.transaction(file_queue) as txn:
        assert txn.consume_signal(wf.id, "s") is not None
    handler.handle(_persistent(wf, "later"))
    handler.handle(_persistent(wf, "too many"))
    names = [row["signal_name"] for row in file_repository.pending_signals(wf.id, "s")]
    assert len(names) == 2
    assert names[-1] == "later"


def test_a_signal_for_a_stage_that_ends_meanwhile_leaves_no_row(
    file_repository: Any, file_queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    wf = Workflow.create(application="repro", name="signals", stages=[stage("s", "waits")])
    file_repository.store(wf)
    original = file_repository.retrieve_stage

    def read_then_end(stage_id: str) -> StageExecution:
        read: StageExecution = original(stage_id)
        ended = original(stage_id)
        ended.status = S.SUCCEEDED
        with file_repository.transaction(file_queue) as txn:
            txn.store_stage(ended)
        monkeypatch.setattr(file_repository, "retrieve_stage", original)
        return read

    monkeypatch.setattr(file_repository, "retrieve_stage", read_then_end)
    SignalStageHandler(file_queue, file_repository).handle(_persistent(wf, "late"))
    assert original(wf.stages[0].id).status == S.SUCCEEDED
    assert file_repository.pending_signal_count(wf.id, "s") == 0


def test_a_launcher_definition_passes_its_context_on(repository: Any, queue: Any) -> None:
    given = {"_max_jumps": 3, "env": "prod"}
    parsed = WorkflowLauncher(repository, queue).parse_execution({"context": given, "stages": []})
    assert parsed.context == given
    assert parsed.context is not given


@pytest.mark.parametrize(("workflow", "own", "ends"), [(1, 99, S.TERMINAL), (99, 1, S.TERMINAL), (3, 9, S.SUCCEEDED)])
def test_the_lower_recursion_limit_applies(
    file_repository: Any, file_queue: Any, workflow: int, own: int, ends: S
) -> None:
    engine = Engine(file_repository, file_queue, {"sub": SubWorkflowTask})
    child = {"application": "repro", "name": "child", "stages": [stage_to_definition(stage("c", "mark"))]}
    calls = stage("s", "sub", context={"_max_recursion_depth": own, "_sub_workflow_config": child})
    wf = engine.run([calls], context={"_recursion_depth": 2, "_max_recursion_depth": workflow})
    assert wf.status == ends, show(wf, engine)
