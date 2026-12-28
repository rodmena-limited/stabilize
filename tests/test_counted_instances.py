"""Multi-instance stages whose number of instances is an output of an earlier stage, or of the stage itself."""

from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskExecution, TaskResult
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import RestartStage
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from tests.flow_engine import Engine, by_ref, show, stage


class Gives(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success(outputs=dict(s.context.get("gives") or {}))


class Item(Task):
    def __init__(self) -> None:
        self.got: list[Any] = []

    def execute(self, s: StageExecution) -> TaskResult:
        self.got.append(s.context.get("page"))
        if s.context.get("page") == "bad":
            return TaskResult.terminal("a bad page")
        return TaskResult.success(outputs={"seen": s.context.get("page")})


class ItemStageBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "counted-item"

    def build_tasks(self, s: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("item", "item", stage_start=True, stage_end=True)]


register_builder(ItemStageBuilder())


def _engine(repository: Any, queue: Any, **more: Any) -> tuple[Engine, Item]:
    item = Item()
    return Engine(repository, queue, {"gives": Gives(), "item": item, **more}), item


def _instances(wf: Any) -> list[str]:
    return sorted(s.ref_id for s in wf.stages if s.ref_id.startswith("mi_instance_"))


@pytest.mark.parametrize("where", ["earlier stage", "the stage itself"])
def test_the_instances_of_a_collection_found_at_run_time_run_before_what_follows(
    repository: Any, queue: Any, where: str
) -> None:
    engine, item = _engine(repository, queue)
    gives = {"gives": {"pages": ["a", "b", "c"]}}
    first = stage("first", "gives", context=gives if where == "earlier stage" else {})
    parent = stage("mi", "gives", {"first"}, context={} if where == "earlier stage" else gives)
    built = MultiInstanceBuilder.create_from_collection(
        parent, "pages", instance_type="counted-item", item_context_key="page", max_concurrency=2
    )
    after = stage("after", "mark", {"mi_mi_join"}, output_reducers={"seen": "collect"})
    assert [s.ref_id for s in built] == ["mi_mi_join"]
    wf = engine.run([first, parent, *built, after])
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert _instances(wf) == ["mi_instance_0", "mi_instance_1", "mi_instance_2"]
    assert sorted(item.got) == ["a", "b", "c"]
    assert by_ref(wf, "after").context["seen"] == ["a", "b", "c"]
    assert {by_ref(wf, ref).context["_concurrency_limit"] for ref in _instances(wf)} == {2}


@pytest.mark.parametrize(
    ("count", "quorum", "ends"), [(3, 0, S.SUCCEEDED), (0, 0, S.SUCCEEDED), (3, 2, S.SUCCEEDED), (1, 2, S.TERMINAL)]
)
def test_a_count_found_at_run_time_makes_that_many_instances(
    repository: Any, queue: Any, count: int, quorum: int, ends: S
) -> None:
    engine, item = _engine(repository, queue)
    parent = stage("mi", "gives", context={"gives": {"reviewers": count}})
    built = MultiInstanceBuilder.create_from_context(
        parent, "reviewers", instance_type="counted-item", instance_name_prefix="Reviewer", join_threshold=quorum
    )
    wf = engine.run([parent, *built, stage("after", "mark", {"mi_mi_join"})])
    assert wf.status == ends, show(wf, engine)
    assert len(item.got) == count
    assert [by_ref(wf, ref).name for ref in _instances(wf)] == [f"Reviewer [{i}]" for i in range(count)]
    assert engine.mark.ran == (["after"] if ends == S.SUCCEEDED else [])


@pytest.mark.parametrize(
    "given", [{}, {"reviewers": -1}, {"reviewers": "3"}, {"reviewers": True}, {"reviewers": 10**9}]
)
def test_a_stage_without_a_usable_count_fails_and_says_why(repository: Any, queue: Any, given: dict[str, Any]) -> None:
    engine, item = _engine(repository, queue)
    parent = stage("mi", "gives", context={"gives": given})
    built = MultiInstanceBuilder.create_from_context(parent, "reviewers", instance_type="counted-item")
    wf = engine.run([parent, *built])
    assert wf.status == S.TERMINAL, show(wf, engine)
    assert by_ref(wf, "mi").status == S.TERMINAL
    assert "'reviewers'" in by_ref(wf, "mi").context["exception"]["details"]["error"]
    assert not item.got


def test_an_instance_type_without_a_builder_fails_the_stage(repository: Any, queue: Any) -> None:
    engine, _ = _engine(repository, queue)
    parent = stage("mi", "gives", context={"gives": {"n": 1}})
    built = MultiInstanceBuilder.create_from_context(parent, "n", instance_type="nobody-builds-this")
    wf = engine.run([parent, *built])
    assert wf.status == S.TERMINAL, show(wf, engine)
    assert "nobody-builds-this" in by_ref(wf, "mi").context["exception"]["details"]["error"]


def test_a_restarted_stage_keeps_its_instances_and_a_loop_makes_new_ones(repository: Any, queue: Any) -> None:
    class Again(Task):
        left = 1

        def execute(self, s: StageExecution) -> TaskResult:
            self.left -= 1
            return TaskResult.jump_to("mi") if self.left >= 0 else TaskResult.success()

    engine, item = _engine(repository, queue, again=Again())
    parent = stage("mi", "gives", context={"gives": {"n": 2}})
    built = MultiInstanceBuilder.create_from_context(parent, "n", instance_type="counted-item")
    wf = engine.run([parent, *built, stage("judge", "again", {"mi_mi_join"})])
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert _instances(wf) == [f"mi_instance_{i}" for i in range(4)]
    assert len(item.got) == 4
    queue.push(RestartStage(execution_type="PIPELINE", execution_id=wf.id, stage_id=by_ref(wf, "mi").id))
    wf = engine.drive(wf.id)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert _instances(wf) == [f"mi_instance_{i}" for i in range(4)]


def test_a_count_known_when_the_workflow_is_built_still_makes_the_instances_there() -> None:
    parent = stage("mi", "gives", context={"n": 2, "pages": ["a"]})
    assert [s.ref_id for s in MultiInstanceBuilder.create_from_context(parent, "n")] == [
        "mi_instance_0",
        "mi_instance_1",
        "mi_mi_join",
    ]
    assert len(MultiInstanceBuilder.create_from_collection(parent, "pages")) == 2
