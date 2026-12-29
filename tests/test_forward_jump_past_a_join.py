"""Forward jumps over a join that a branch beside the jump leads into."""

from __future__ import annotations

import random
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskExecution, TaskResult
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.orchestrator import Orchestrator
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from tests.flow_engine import Engine, by_ref, show, stage
from tests.waiting_tasks import Until, ended


class Jump(Task):
    def __init__(self, target: str) -> None:
        self.target = target

    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.jump_to(self.target)


def _engine(store: Any, queue: Any, **more: Any) -> Engine:
    slow = Until(store, ended("target"), TaskResult.success())
    return Engine(store, queue, {"jump": Jump("target"), "slow": slow, **more})


@pytest.mark.parametrize("join", ["AND", "OR", "N_OF_M", "DISCRIMINATOR", "MULTI_MERGE"])
def test_a_join_that_only_the_target_waits_for_is_skipped(file_repository: Any, file_queue: Any, join: str) -> None:
    engine = _engine(file_repository, file_queue)
    joined = stage("join", "mark", {"source", "beside"}, join_type=JoinType[join], join_threshold=2)
    wf = engine.run(
        [
            stage("split", "mark"),
            stage("source", "jump", {"split"}),
            stage("beside", "slow", {"split"}),
            joined,
            stage("target", "mark", {"join"}),
        ]
    )
    assert engine.mark.ran == ["split", "target"], show(wf, engine)
    assert by_ref(wf, "join").status == S.SKIPPED, show(wf, engine)
    assert by_ref(wf, "beside").status == S.SUCCEEDED, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_each_join_on_the_way_to_the_target_is_skipped(file_repository: Any, file_queue: Any) -> None:
    engine = _engine(file_repository, file_queue)
    wf = engine.run(
        [
            stage("source", "jump"),
            stage("b", "slow"),
            stage("c", "slow"),
            stage("a", "mark", {"source"}),
            stage("first", "mark", {"a", "b"}),
            stage("middle", "mark", {"first"}),
            stage("second", "mark", {"middle", "c"}),
            stage("target", "mark", {"second"}),
            stage("last", "mark", {"target"}),
        ]
    )
    assert engine.mark.ran == ["target", "last"], show(wf, engine)
    passed = [by_ref(wf, ref).status for ref in ("a", "first", "middle", "second")]
    assert passed == [S.SKIPPED] * 4, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_join_that_another_stage_waits_for_runs(file_repository: Any, file_queue: Any) -> None:
    engine = _engine(file_repository, file_queue)
    wf = engine.run(
        [
            stage("source", "jump"),
            stage("beside", "slow"),
            stage("join", "mark", {"source", "beside"}),
            stage("target", "mark", {"join"}),
            stage("report", "mark", {"join"}),
        ]
    )
    assert engine.mark.ran == ["target", "join", "report"], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def _merged(source: str, merge: str = "mark") -> list[StageExecution]:
    return [
        stage("source", source),
        stage("quick", "mark"),
        stage("beside", "slow"),
        stage("merge", merge, {"source", "quick", "beside"}, join_type=JoinType.MULTI_MERGE),
        stage("target", "mark", {"merge"}),
        stage("last", "mark", {"target"}),
    ]


def test_a_merge_that_has_run_does_not_run_again_behind_the_target(file_repository: Any, file_queue: Any) -> None:
    after_a_run = Until(file_repository, lambda seen: seen["merge"] == S.SUCCEEDED, TaskResult.jump_to("target"))
    engine = _engine(file_repository, file_queue, after_a_run=after_a_run)
    wf = engine.run(_merged("after_a_run"))
    assert engine.mark.ran == ["quick", "merge", "target", "last"], show(wf, engine)
    assert [by_ref(wf, ref).status for ref in ("merge", "beside")] == [S.SUCCEEDED] * 2, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_merge_that_runs_during_the_jump_ends_its_run(file_repository: Any, file_queue: Any) -> None:
    during = Until(file_repository, lambda seen: seen["merge"] == S.RUNNING, TaskResult.jump_to("target"))
    runs = Until(file_repository, ended("last"), TaskResult.success(outputs={"merged": "once"}))
    engine = _engine(file_repository, file_queue, during=during, runs=runs)
    wf = engine.run(_merged("during", "runs"))
    merge = by_ref(wf, "merge")
    assert merge.status == S.SUCCEEDED and merge.outputs["merged"] == "once", show(wf, engine)
    assert "_mm_firings" not in merge.context, merge.context
    assert engine.mark.ran == ["quick", "target", "last"], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


class _JumpsAhead(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "jumps_ahead"

    def build_tasks(self, s: StageExecution) -> list[TaskExecution]:
        kind = "jump" if s.context.get("jumps") else "mark"
        return [TaskExecution.create(kind, kind, stage_start=True, stage_end=True)]


def test_a_parent_adds_an_instance_after_another_one_jumped_past_the_join(
    file_repository: Any, file_queue: Any
) -> None:
    register_builder(_JumpsAhead())
    orchestrator = Orchestrator(file_queue, store=file_repository)
    added: list[str] = []

    class Plans(Until):
        def execute(self, s: StageExecution) -> TaskResult:
            if not added:
                added.append(orchestrator.add_multi_instance(s.execution.id, s.id, {"jumps": True}).ref_id)
            result = super().execute(s)
            if result.status == S.SUCCEEDED:
                added.append(orchestrator.add_multi_instance(s.execution.id, s.id, {}).ref_id)
            return result

    engine = _engine(file_repository, file_queue, plans=Plans(file_repository, ended("target"), TaskResult.success()))
    plan = stage("plan", "plans")
    built = MultiInstanceBuilder.create_dynamic(plan, "jumps_ahead")
    wf = engine.run([plan, *built, stage("target", "mark", {"plan_mi_join"})])
    assert len(added) == 2, show(wf, engine)
    assert engine.mark.ran == ["target", added[1]], show(wf, engine)
    assert by_ref(wf, "plan_mi_join").status == S.SUCCEEDED, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def _behind(needs: dict[str, set[str]], ref: str) -> set[str]:
    found = {ref}
    for one, before in needs.items():
        if before & found:
            found.add(one)
    return found - {ref}


def _drawn(rng: random.Random) -> tuple[dict[str, set[str]], str, str]:
    """The upstreams of each stage of a random graph, a stage of it that jumps, and a stage two steps behind it."""
    while True:
        refs = [f"s{i}" for i in range(rng.randint(5, 9))]
        needs = {ref: set(rng.sample(refs[:i], min(i, rng.randint(0, 3)))) for i, ref in enumerate(refs)}
        pairs = [(a, b) for a in refs for b in _behind(needs, a) if a not in needs[b]]
        if pairs:
            return needs, *rng.choice(pairs)


@pytest.mark.parametrize("seed", range(4))
def test_no_stage_that_only_the_target_waits_for_runs_after_it(repository: Any, queue: Any, seed: int) -> None:
    rng = random.Random(183_000 + seed)
    for _ in range(12):
        needs, source, target = _drawn(rng)
        engine = Engine(repository, queue, {"jump": Jump(target)})
        wf = engine.run([stage(ref, "jump" if ref == source else "mark", before) for ref, before in needs.items()])
        ran, statuses = engine.mark.ran, {one.ref_id: one.status for one in wf.stages}
        told = f"needs={needs} source={source} target={target} {show(wf, engine)}"
        assert wf.status == S.SUCCEEDED, told
        assert set(statuses.values()) <= {S.SUCCEEDED, S.SKIPPED}, told
        assert len(ran) == len(set(ran)) and target in ran, told
        skipped = {ref for ref, status in statuses.items() if status == S.SKIPPED}
        assert skipped <= _behind(needs, source), told
        for late in ran[ran.index(target) + 1 :]:
            if late in _behind(needs, source) and target in _behind(needs, late):
                others = {ref for ref, before in needs.items() if late in before} - {target}
                assert others & set(ran), f"{late} ran after the target for nothing: {told}"
