"""A before-stage, after-stage or on-failure stage whose jump leaves its parent (#185)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.models.status import WorkflowStatus as S
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from tests.flow_engine import Engine, by_ref, show, stage, tasks
from tests.waiting_tasks import Until, never

Child = tuple[str, str]


class Family(StageDefinitionBuilder):
    """Adds the children that the stage's context names for each place as pairs of a ref_id and a task."""

    type = "jumping_family"

    def _add(self, parent: StageExecution, graph: Any, place: str) -> None:
        for ref, kind in parent.context.get(place) or ():
            before = parent.context.get("under", {}).get(ref)
            child = StageExecution(
                ref_id=ref, name=ref, type=self.type, tasks=tasks([kind]), context={"before": before}
            )
            (graph.add if parent.context.get("side_by_side") else graph.append)(child)

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "before")

    def after_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "after")

    def on_failure_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "on_failure")


class Acts(Task):
    def __init__(self, ran: list[str], act: Callable[[int], TaskResult]) -> None:
        self.ran, self.act = ran, act

    def execute(self, s: StageExecution) -> TaskResult:
        self.ran.append(s.ref_id)
        return self.act(self.ran.count(s.ref_id))


def _once(target: str) -> Callable[[int], TaskResult]:
    return lambda run: TaskResult.jump_to(target) if run == 1 else TaskResult.success()


class Runs:
    def __init__(self, store: Any, queue: Any, **more: Any) -> None:
        register_builder(Family())
        self.ran: list[str] = []
        acts: dict[str, Callable[[int], TaskResult]] = {
            "ok": lambda run: TaskResult.success(),
            "fails_once": lambda run: TaskResult.terminal("no") if run == 1 else TaskResult.success(),
            "fails": lambda run: TaskResult.terminal("no"),
            "always_first": lambda run: TaskResult.jump_to("first"),
            "always_parent": lambda run: TaskResult.jump_to("parent"),
            **{f"to_{target}": _once(target) for target in ("first", "parent", "last", "other", "third")},
        }
        waits = {"waits": Until(store, never, TaskResult.success())}
        self.engine = Engine(store, queue, waits | more | {name: Acts(self.ran, act) for name, act in acts.items()})

    def flow(self, work: str = "ok", *more: StageExecution, **family: Any) -> Workflow:
        parent = stage("parent", work, {"first"}, dict(family), type=Family.type)
        return self.engine.run([stage("first", "ok"), parent, stage("last", "ok", {"parent"}), *more])

    def told(self, wf: Workflow) -> str:
        return f"{show(wf, self.engine)} ran={self.ran}"


@pytest.fixture
def runs(file_repository: Any, file_queue: Any) -> Runs:
    return Runs(file_repository, file_queue)


BACK: dict[str, tuple[str, dict[str, list[Child]], list[str]]] = {
    "after_to_first": ("ok", {"after": [("check", "to_first")]}, ["first", "parent", "check"]),
    "after_to_parent": ("ok", {"after": [("check", "to_parent")]}, ["parent", "check"]),
    "before_to_first": ("ok", {"before": [("setup", "to_first")]}, ["first", "setup"]),
    "before_to_parent": ("ok", {"before": [("setup", "to_parent")]}, ["setup"]),
}


@pytest.mark.parametrize("case", BACK)
def test_a_jump_back_runs_the_parent_and_its_children_again(runs: Runs, case: str) -> None:
    work, family, again = BACK[case]
    whole = ["first", *(ref for ref, _ in family.get("before", ())), "parent"]
    whole += [*(ref for ref, _ in family.get("after", ())), "last"]
    wf = runs.flow(work, **family)
    until_the_jump = whole[: whole.index(again[-1]) + 1]
    assert runs.ran == [*until_the_jump, *whole[whole.index(again[0]) :]], runs.told(wf)
    assert wf.status == S.SUCCEEDED, runs.told(wf)
    assert {one.status for one in wf.stages} == {S.SUCCEEDED}, runs.told(wf)


def test_a_jump_back_from_an_on_failure_stage_runs_the_parent_again(runs: Runs) -> None:
    wf = runs.flow("fails_once", on_failure=[("rollback", "to_first")])
    assert runs.ran == ["first", "parent", "rollback", "first", "parent", "last"], runs.told(wf)
    assert wf.status == S.SUCCEEDED, runs.told(wf)
    assert sorted(one.ref_id for one in wf.stages) == ["first", "last", "parent"], runs.told(wf)


@pytest.mark.parametrize("target", ["first", "parent"])
@pytest.mark.parametrize(("place", "work"), [("before", "ok"), ("after", "ok"), ("on_failure", "fails")])
def test_the_limit_of_jumps_holds_for_a_child_stage(runs: Runs, place: str, work: str, target: str) -> None:
    parent = stage("parent", work, {"first"}, {place: [("child", f"always_{target}")]}, type=Family.type)
    wf = runs.engine.start([stage("first", "ok"), parent], context={"_max_jumps": 3})
    ended = runs.engine.drive(wf)
    assert runs.ran.count("child") == 4, runs.told(ended)
    assert ended.status == S.TERMINAL, runs.told(ended)


@pytest.mark.parametrize(
    ("place", "work", "ran", "ends"),
    [
        ("before", "ok", ["first", "child", "last"], S.SUCCEEDED),
        ("after", "ok", ["first", "parent", "child", "last"], S.SUCCEEDED),
        ("on_failure", "fails", ["first", "parent", "child", "last"], S.FAILED_CONTINUE),
    ],
)
def test_a_jump_ahead_ends_the_parent(runs: Runs, place: str, work: str, ran: list[str], ends: S) -> None:
    wf = runs.flow(work, **{place: [("child", "to_last"), ("next", "ok")]})
    assert runs.ran == ran, runs.told(wf)
    assert wf.status == S.SUCCEEDED, runs.told(wf)
    seen = {one.ref_id: one.status for one in wf.stages}
    assert seen == {"first": S.SUCCEEDED, "parent": ends, "child": S.SUCCEEDED, "next": S.SKIPPED, "last": S.SUCCEEDED}


@pytest.mark.parametrize(("place", "work"), [("before", "ok"), ("after", "ok"), ("on_failure", "fails")])
def test_a_jump_aside_ends_the_parent_and_skips_what_is_behind_it(runs: Runs, place: str, work: str) -> None:
    wf = runs.flow(work, stage("other", "ok"), **{place: [("child", "to_other")]})
    assert (runs.ran.count("other"), runs.ran.count("last")) == (2, 0), runs.told(wf)
    assert by_ref(wf, "last").status == S.SKIPPED, runs.told(wf)
    assert wf.status == S.SUCCEEDED, runs.told(wf)


def test_a_child_stage_beside_the_one_that_jumps_is_skipped(runs: Runs) -> None:
    wf = runs.flow(before=[("child", "to_last"), ("slow", "waits")], side_by_side=True)
    assert runs.ran == ["first", "child", "last"], runs.told(wf)
    assert by_ref(wf, "slow").status == S.SKIPPED, runs.told(wf)
    assert wf.status == S.SUCCEEDED, runs.told(wf)


@pytest.mark.parametrize("target", ["first", "last"])
def test_a_child_of_a_child_leaves_both_parents(runs: Runs, target: str) -> None:
    wf = runs.flow(before=[("setup", "ok")], under={"setup": [("download", f"to_{target}")]})
    rest = {"first": ["first", "download", "setup", "parent", "last"], "last": ["last"]}
    assert runs.ran == ["first", "download", *rest[target]], runs.told(wf)
    assert wf.status == S.SUCCEEDED, runs.told(wf)
    assert {one.status for one in wf.stages} == {S.SUCCEEDED}, runs.told(wf)


def test_a_jump_to_a_stage_of_the_same_parent_stays_in_it(runs: Runs) -> None:
    wf = runs.flow(after=[("one", "to_third"), ("two", "ok"), ("third", "ok")])
    assert runs.ran == ["first", "parent", "one", "third", "last"], runs.told(wf)
    assert by_ref(wf, "two").status == S.SKIPPED, runs.told(wf)
    assert wf.status == S.SUCCEEDED, runs.told(wf)
