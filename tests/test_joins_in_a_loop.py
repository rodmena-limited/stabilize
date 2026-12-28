"""Joins that need only some of their branches, when one branch is inside a loop and another one is before it."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CompleteWorkflow, StartStage
from stabilize.recovery import WorkflowRecovery
from stabilize.stages.builder import register_builder
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from tests.dynamic_instance_support import WorkStageBuilder
from tests.flow_engine import Engine, by_ref, show, stage

SOME = [JoinType.DISCRIMINATOR, JoinType.N_OF_M, JoinType.MULTI_MERGE]


class Loop(Task):
    """The join jumps back once. The branch in the loop can stop in the second pass."""

    def __init__(self, stops: bool) -> None:
        self.stops = stops
        self.order: list[str] = []

    def execute(self, stage: StageExecution) -> TaskResult:
        self.order.append(stage.ref_id)
        if stage.ref_id == "join" and self.order.count("join") == 1:
            return TaskResult.jump_to("again")
        if self.stops and self.order.count("branch") == 2 and stage.ref_id == "branch":
            return TaskResult.terminal("stops")
        return TaskResult.success()


class Stops(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.terminal("stops")


def _loop(kind: JoinType, behind: str) -> list[StageExecution]:
    threshold = {"join_threshold": 1} if kind == JoinType.N_OF_M else {}
    return [
        stage("before", "loop"),
        stage("again", "loop"),
        stage("branch", "loop", {"again"}, context={"failPipeline": False}),
        stage("next", "loop", {"branch"}),
        stage("join", "loop", {"before", behind}, join_type=kind, **threshold),
        stage("last", "loop", {"join"}),
    ]


def _drive(engine: Engine, before_each: Any) -> None:
    for _ in range(400):
        before_each()
        if not engine.processor.process_one():
            return


@pytest.mark.parametrize("swept", [False, True], ids=["alone", "swept"])
@pytest.mark.parametrize("behind", ["branch", "next"])
@pytest.mark.parametrize("kind", SOME)
def test_a_join_goes_on_with_its_earlier_branch_when_the_one_in_the_loop_stops(
    repository: Any, queue: Any, kind: JoinType, behind: str, swept: bool
) -> None:
    acts = Loop(stops=True)
    engine = Engine(repository, queue, {"loop": acts})
    flow = engine.start(_loop(kind, behind))
    recovery = WorkflowRecovery(repository, queue)
    _drive(engine, recovery.recover_pending_workflows if swept else lambda: None)
    ended = repository.retrieve(flow)
    assert ended.status == S.SUCCEEDED, show(ended, engine)
    assert acts.order.count("join") == 2 and acts.order.count("last") == 1, acts.order
    assert acts.order[-3:] == ["branch", "join", "last"], acts.order


@pytest.mark.parametrize("behind", ["branch", "next"])
@pytest.mark.parametrize("kind", SOME)
def test_a_sweep_leaves_a_join_waiting_for_its_branch_in_the_loop(
    repository: Any, queue: Any, kind: JoinType, behind: str
) -> None:
    acts = Loop(stops=False)
    engine = Engine(repository, queue, {"loop": acts})
    flow = engine.start(_loop(kind, behind))
    recovery = WorkflowRecovery(repository, queue)
    pushed: list[str] = []

    def sweep() -> None:
        pushed.extend(r.message for r in recovery.recover_pending_workflows() if r.status == "recovered")

    _drive(engine, sweep)
    ended = repository.retrieve(flow)
    assert ended.status == S.SUCCEEDED, show(ended, engine)
    second_pass = acts.order[len(acts.order) - acts.order[::-1].index("again") :]
    assert second_pass.index("branch") < second_pass.index("join"), acts.order
    assert pushed == []


@pytest.mark.parametrize("kind", SOME)
def test_a_join_waits_for_the_target_of_a_jump_that_starts_behind_a_stopped_stage(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch, kind: JoinType
) -> None:
    acts = Loop(stops=False)
    engine = Engine(repository, queue, {"loop": acts, "stops": Stops()})
    threshold = {"join_threshold": 1} if kind == JoinType.N_OF_M else {}
    flow = engine.start(
        [
            stage("stopped", "stops", context={"failPipeline": False}),
            stage("before", "loop", {"early"}),
            stage("early", "loop"),
            stage("again", "loop", {"stopped"}),
            stage("join", "loop", {"before", "again"}, join_type=kind, **threshold),
            stage("last", "loop", {"join"}),
        ]
    )
    target = by_ref(repository.retrieve(flow), "again").id
    handler = engine.processor._handlers[StartStage]
    handle = handler.handle
    late: list[StartStage] = []

    def deliver(message: StartStage) -> None:
        if message.stage_id != target or "join" not in acts.order or late:
            handle(message)
            return
        late.append(message)
        queue.push(CompleteWorkflow(execution_type="PIPELINE", execution_id=flow))
        queue.push(StartStage(execution_type="PIPELINE", execution_id=flow, stage_id=target), timedelta(seconds=0.3))

    monkeypatch.setattr(handler, "handle", deliver)
    ended = engine.drive(flow, timeout=10)
    assert late and ended.status == S.SUCCEEDED, show(ended, engine)
    assert acts.order == ["early", "before", "join", "again", "join", "last"], show(ended, engine)


def test_a_join_fails_when_a_parent_that_could_add_branches_never_starts(repository: Any, queue: Any) -> None:
    register_builder(WorkStageBuilder())
    parent = stage("parent", "mark", {"halts"})
    instances = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    stages = [
        stage("halts", "stops", context={"failPipeline": False}),
        stage("arrives", "mark"),
        parent,
        *instances,
        stage("join", "mark", {"arrives", "parent"}, join_type=JoinType.N_OF_M, join_threshold=2),
    ]
    engine = Engine(repository, queue, {"stops": Stops()})
    ended = engine.run(stages)
    assert ended.status == S.TERMINAL, show(ended, engine)
    assert by_ref(ended, "join").status == S.TERMINAL


def test_a_merge_behind_a_merge_that_still_has_to_close_runs_for_it(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = Engine(repository, queue, {})
    flow = engine.start(
        [
            stage("a", "mark"),
            stage("b", ["mark", "mark", "mark"]),
            stage("first", "mark", {"a", "b"}, {"stageEnabled": False}, join_type=JoinType.MULTI_MERGE),
            stage("second", "mark", {"a", "first"}, join_type=JoinType.MULTI_MERGE),
        ]
    )
    first = by_ref(repository.retrieve(flow), "first").id
    original, held, closing = queue.poll_one, [], []

    def poll_one() -> Any:
        message = original()
        if isinstance(message, StartStage) and message.stage_id == first and not closing:
            if len(repository.retrieve_stage(first).context.get("_mm_consumed") or ()) == 2:
                closing.append(message)
                held.append(message)
                queue.push(CompleteWorkflow(execution_type="PIPELINE", execution_id=flow))
                message = original()
        return message or (held.pop(0) if held else None)

    monkeypatch.setattr(queue, "poll_one", poll_one)
    _drive(engine, lambda: None)
    ended = repository.retrieve(flow)
    assert len(closing) == 1
    assert ended.status == S.SUCCEEDED, show(ended, engine)
    assert engine.mark.ran.count("second") == 2, show(ended, engine)
