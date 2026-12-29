"""A jump or a start that arrives after a cancel, and the stages that the cancel leaves."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, Task, TaskResult, Workflow
from stabilize.handlers.jump_to_stage import JumpToStageHandler
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelRegion, CancelStage, JumpToStage
from tests.flow_engine import Engine, by_ref, show, stage


class Acts(Task):
    """Calls the function given for the stage, and counts the runs."""

    def __init__(self, **acts: Callable[[StageExecution], TaskResult]) -> None:
        self.acts, self.runs = acts, Counter[str]()

    def execute(self, stage: StageExecution) -> TaskResult:
        self.runs[stage.ref_id] += 1
        act = self.acts.get(stage.ref_id)
        return act(stage) if act else TaskResult.success()


def _jumps_after(queue: Any, monkeypatch: pytest.MonkeyPatch, act: Callable[[], None]) -> None:
    """Call *act* when a jump is due, and hand the jump out once no other message is left."""
    original, held = queue.poll_one, []

    def poll_one() -> Any:
        message = original()
        while isinstance(message, JumpToStage):
            held.append(message)
            act()
            message = original()
        return message or (held.pop(0) if held else None)

    monkeypatch.setattr(queue, "poll_one", poll_one)


def _lost(queue: Any, monkeypatch: pytest.MonkeyPatch, kind: type) -> list[Any]:
    original, lost = queue.poll_one, []

    def poll_one() -> Any:
        message = original()
        while isinstance(message, kind):
            lost.append(message)
            queue.ack(message)
            message = original()
        return message

    monkeypatch.setattr(queue, "poll_one", poll_one)
    return lost


def test_a_jump_that_arrives_after_the_cancel_starts_nothing(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    acts = Acts(b=lambda _stage: TaskResult.jump_to("a"))
    engine = Engine(repository, queue, {"acts": acts})
    wf = engine.start([stage("a", "acts"), stage("b", "acts", {"a"}), stage("c", "acts", {"b"})])
    operator = Orchestrator(queue, store=repository)
    _jumps_after(queue, monkeypatch, lambda: operator.cancel(repository.retrieve(wf), "operator", "enough"))
    engine.processor.process_all(timeout=20)
    ended = repository.retrieve(wf)
    assert ended.status == S.CANCELED, show(ended, engine)
    assert {s.ref_id: s.status for s in ended.stages} == {"a": S.SUCCEEDED, "b": S.CANCELED, "c": S.CANCELED}
    assert acts.runs == {"a": 1, "b": 1}


def test_a_stage_of_a_canceled_region_does_not_run_again_through_its_jump(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    acts = Acts(b=lambda _stage: TaskResult.jump_to("a"))
    engine = Engine(repository, queue, {"acts": acts})
    wf = engine.start([stage("a", "acts"), stage("b", "acts", {"a"}, cancel_region="r"), stage("other", "acts")])
    cancel = CancelRegion(execution_type="PIPELINE", execution_id=wf, region="r")
    _jumps_after(queue, monkeypatch, lambda: queue.push(cancel))
    engine.processor.process_all(timeout=20)
    ended = repository.retrieve(wf)
    assert ended.status == S.SUCCEEDED, show(ended, engine)
    assert by_ref(ended, "b").status == S.CANCELED
    assert acts.runs == {"a": 1, "b": 1, "other": 1}


def test_a_stage_canceled_while_its_jump_is_handled_stays_canceled(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    acts = Acts(b=lambda _stage: TaskResult.jump_to("a"))
    engine = Engine(repository, queue, {"acts": acts})
    check = JumpToStageHandler._check_jump_count
    canceled = []

    def cancel_then_check(self: Any, message: JumpToStage, execution: Workflow, *rest: Any) -> bool:
        if not canceled:
            canceled.append(message.stage_id)
            kind, ident = message.execution_type, message.execution_id
            queue.push(CancelStage(execution_type=kind, execution_id=ident, stage_id=message.stage_id))
            while by_ref(repository.retrieve(ident), "b").status != S.CANCELED:
                assert engine.processor.process_one()
        return check(self, message, execution, *rest)

    monkeypatch.setattr(JumpToStageHandler, "_check_jump_count", cancel_then_check)
    ended = engine.run([stage("a", "acts"), stage("b", "acts", {"a"})])
    assert len(canceled) == 1
    assert ended.status == S.CANCELED, show(ended, engine)
    assert {s.ref_id: s.status for s in ended.stages} == {"a": S.SUCCEEDED, "b": S.CANCELED}
    assert acts.runs == {"a": 1, "b": 1}


def _all_canceled(workflow: Workflow) -> bool:
    return all(part.status == S.CANCELED and part.end_time for one in workflow.stages for part in (one, *one.tasks))


def test_a_workflow_canceled_before_its_start_leaves_no_stage_open(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = Engine(repository, queue, {})
    wf = Workflow.create(application="repro", name="r", stages=[stage("a", "mark"), stage("b", "mark", {"a"})])
    repository.store(wf)
    lost = _lost(queue, monkeypatch, CancelStage)
    Orchestrator(queue, store=repository).cancel(wf, "operator", "not needed")
    Orchestrator(queue, store=repository).start(wf)
    engine.processor.process_all(timeout=20)
    ended = repository.retrieve(wf.id)
    assert ended.status == S.CANCELED and len(lost) == 2, show(ended, engine)
    assert _all_canceled(ended), show(ended, engine)
    assert engine.mark.ran == []


def test_a_workflow_canceled_while_it_waits_for_a_slot_leaves_no_stage_open(repository: Any, queue: Any) -> None:
    engine = Engine(repository, queue, {"waits": Acts(a=lambda _stage: TaskResult.suspend())})
    flows = []
    for name in ("first", "second"):
        wf = Workflow.create(application="repro", name=name, stages=[stage("a", "waits"), stage("b", "mark", {"a"})])
        wf.pipeline_config_id, wf.is_limit_concurrent, wf.max_concurrent_executions = "one-slot", True, 1
        wf.keep_waiting_pipelines = True
        repository.store(wf)
        Orchestrator(queue, store=repository).start(wf)
        engine.processor.process_all(timeout=20)
        flows.append(wf)
    assert [repository.retrieve(wf.id).status for wf in flows] == [S.RUNNING, S.BUFFERED]
    repository.cancel(flows[1].id, "operator", "not needed")
    Orchestrator(queue, store=repository).cancel(flows[0], "operator", "free the slot")
    engine.processor.process_all(timeout=20)
    second = repository.retrieve(flows[1].id)
    assert second.status == S.CANCELED, show(second, engine)
    assert _all_canceled(second), show(second, engine)
