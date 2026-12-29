"""A jump forward to a stage that another branch has reached first (#185)."""

from __future__ import annotations

import threading
from typing import Any

import pytest

from stabilize import StageExecution, TaskResult, Workflow
from stabilize.handlers.jump_to_stage import handler as jump_handler
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import RestartStage
from tests.flow_engine import Engine, by_ref, show, stage
from tests.waiting_tasks import Until, ended, never

TO_TARGET = TaskResult.jump_to("target", context={"note": "from the jump"})


def _late(store: Any, queue: Any, after: str, **more: Any) -> Engine:
    return Engine(store, queue, {"jumps": Until(store, ended(after), TO_TARGET), **more})


def _raced(join: str, target: str = "mark") -> list[StageExecution]:
    return [
        stage("late", "jumps"),
        stage("b", "mark"),
        stage("c", "mark", {"b"}),
        stage("join", "mark", {"late", "b", "c"}, join_type=JoinType[join], join_threshold=2),
        stage("target", target, {"join"}),
        stage("after", "mark", {"target"}),
    ]


@pytest.mark.parametrize("join", ["DISCRIMINATOR", "N_OF_M"])
def test_a_finished_target_and_the_stages_behind_it_do_not_run_again(
    file_repository: Any, file_queue: Any, join: str
) -> None:
    engine = _late(file_repository, file_queue, "after")
    wf = engine.run(_raced(join))
    assert sorted(engine.mark.ran) == ["after", "b", "c", "join", "target"], show(wf, engine)
    assert {one.status for one in wf.stages} == {S.SUCCEEDED}, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    last = by_ref(wf, "late").context["_jump_history"][-1]
    assert (last["to_stage"], last["context_keys"], last["target_had_started"]) == ("target", ["note"], True)
    assert "note" not in by_ref(wf, "target").context


def test_a_running_target_is_not_interrupted(file_repository: Any, file_queue: Any) -> None:
    during = Until(file_repository, lambda seen: seen["target"] == S.RUNNING, TO_TARGET)
    slow = Until(file_repository, ended("late"), TaskResult.success())
    engine = Engine(file_repository, file_queue, {"jumps": during, "slow": slow})
    wf = engine.run(_raced("DISCRIMINATOR", "slow"))
    assert by_ref(wf, "target").tasks[0].generation == 0, show(wf, engine)
    assert engine.mark.ran.count("after") == 1, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_two_branches_that_jump_to_one_stage_run_it_once(file_repository: Any, file_queue: Any) -> None:
    engine = _late(file_repository, file_queue, "after", first=Until(file_repository, lambda _: True, TO_TARGET))
    wf = engine.run(
        [
            stage("one", "first"),
            stage("two", "jumps"),
            stage("middle", "mark", {"one", "two"}),
            stage("target", "mark", {"middle"}),
            stage("after", "mark", {"target"}),
        ]
    )
    assert engine.mark.ran == ["target", "after"], show(wf, engine)
    assert by_ref(wf, "middle").status == S.SKIPPED, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_stage_behind_the_target_that_has_run_does_not_run_again(file_repository: Any, file_queue: Any) -> None:
    ahead = Until(file_repository, lambda _: True, TaskResult.jump_to("after"))
    engine = _late(file_repository, file_queue, "after", ahead=ahead)
    wf = engine.run(
        [
            stage("one", "ahead"),
            stage("two", "jumps"),
            stage("middle", "mark", {"one", "two"}),
            stage("target", "mark", {"middle"}),
            stage("after", "mark", {"target"}),
            stage("report", "mark", {"target"}),
        ]
    )
    assert engine.mark.ran == ["after", "target", "report"], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_target_that_another_jump_has_passed_over_stays_skipped(file_repository: Any, file_queue: Any) -> None:
    ahead = Until(file_repository, lambda _: True, TaskResult.jump_to("after"))
    engine = _late(file_repository, file_queue, "after", ahead=ahead)
    wf = engine.run(
        [
            stage("one", "ahead"),
            stage("two", "jumps"),
            stage("middle", "mark", {"one", "two"}),
            stage("target", "mark", {"middle"}),
            stage("after", "mark", {"target"}),
        ]
    )
    assert engine.mark.ran == ["after"], show(wf, engine)
    assert by_ref(wf, "target").status == S.SKIPPED, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_stage_that_waited_for_the_target_and_for_the_jumping_stage_starts(
    file_repository: Any, file_queue: Any
) -> None:
    engine = _late(file_repository, file_queue, "target")
    wf = engine.run([*_raced("DISCRIMINATOR"), stage("both", "mark", {"target", "late"})])
    assert (engine.mark.ran.count("target"), engine.mark.ran.count("both")) == (1, 1), show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


@pytest.mark.parametrize("reaches", [S.RUNNING, S.SUCCEEDED])
def test_a_target_that_starts_after_the_jump_was_read_runs_once(
    file_repository: Any, file_queue: Any, monkeypatch: Any, reaches: S
) -> None:
    read = threading.Event()
    tasks = {
        "jumps": Until(file_repository, lambda _: True, TO_TARGET),
        "waits": Until(file_repository, lambda _: read.is_set(), TaskResult.success()),
    }
    engine = Engine(file_repository, file_queue, tasks)
    original = jump_handler.get_skipped_stages

    def interrupted(execution: Workflow, *rest: Any) -> list[StageExecution]:
        found = original(execution, *rest)
        if not read.is_set():
            read.set()
            for _ in range(400):
                if by_ref(file_repository.retrieve(execution.id), "target").status == reaches:
                    break
                engine.processor.process_one()
            assert by_ref(file_repository.retrieve(execution.id), "target").status == reaches
        return found

    monkeypatch.setattr(jump_handler, "get_skipped_stages", interrupted)
    wf = engine.run(
        [
            stage("late", "jumps"),
            stage("beside", "waits"),
            stage("join", "mark", {"late", "beside"}, join_type=JoinType.DISCRIMINATOR),
            stage("target", "mark", {"join"}),
            stage("after", "mark", {"target"}),
        ]
    )
    assert read.is_set(), show(wf, engine)
    assert by_ref(wf, "target").tasks[0].generation == 0, show(wf, engine)
    assert engine.mark.ran == ["join", "target", "after"], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


class _Merges(Until):
    """Ends its first run some calls after the stage *late* has asked for its jump."""

    def __init__(self, store: Any) -> None:
        super().__init__(store, never, TaskResult.success())
        self.begun, self.done, self.left = set[int](), list[Any](), 5

    def execute(self, s: StageExecution) -> TaskResult:
        self.begun.add(s.tasks[0].generation)
        late = by_ref(self.store.retrieve(s.execution.id), "late")
        if not self.done:
            self.left -= late.tasks[0].status == S.REDIRECT
            if self.left > 0:
                return TaskResult.running()
        self.done.append(s.context.get("_mm_trigger"))
        return self.result


def test_a_jump_to_a_merge_waits_for_the_end_of_its_present_run(file_repository: Any, file_queue: Any) -> None:
    merges = _Merges(file_repository)
    during = Until(file_repository, lambda seen: seen["target"] == S.RUNNING, TO_TARGET)
    engine = Engine(file_repository, file_queue, {"jumps": during, "merges": merges})
    wf = engine.run(
        [
            stage("late", "jumps"),
            stage("quick", "mark"),
            stage("target", "merges", {"late", "quick"}, join_type=JoinType.MULTI_MERGE),
            stage("after", "mark", {"target"}),
        ]
    )
    assert merges.done == ["quick", None], show(wf, engine)
    assert len(merges.begun) == 2, f"{len(merges.begun)} runs were begun"
    assert engine.mark.ran == ["quick", "after"], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


class _Second(Until):
    """Succeeds in the first run of its stage and gives *result* in the later ones."""

    def __init__(self, result: TaskResult) -> None:
        super().__init__(None, lambda _: True, result)
        self.runs = 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        return TaskResult.success() if self.runs == 1 else self.result


def _restart(engine: Engine, wf: Workflow, ref: str) -> Workflow:
    ids = {"execution_type": wf.type.value, "execution_id": wf.id}
    engine.queue.push(RestartStage(**ids, stage_id=by_ref(wf, ref).id))
    return engine.drive(wf.id)


def test_a_jump_after_a_restart_runs_the_finished_stages_again(repository: Any, queue: Any) -> None:
    engine = Engine(repository, queue, {"again": _Second(TaskResult.jump_to("b"))})
    wf = engine.run([stage("a", "again"), stage("b", "mark", {"a"}), stage("c", "mark", {"b"})])
    assert engine.mark.ran == ["b", "c"], show(wf, engine)
    wf = _restart(engine, wf, "a")
    assert engine.mark.ran == ["b", "c", "b", "c"], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_restart_counts_for_the_jumps_of_the_stages_behind_it(repository: Any, queue: Any) -> None:
    registered = {"first": _Second(TaskResult.jump_to("b")), "second": _Second(TaskResult.jump_to("d"))}
    engine = Engine(repository, queue, registered)
    stages = [
        stage("a", "first"),
        stage("beside", "mark"),
        stage("b", "second", {"a"}),
        stage("c", "mark", {"b"}),
        stage("d", "mark", {"c", "beside"}),
        stage("e", "mark", {"d"}),
    ]
    wf = engine.run(stages)
    assert sorted(engine.mark.ran) == ["beside", "c", "d", "e"], show(wf, engine)
    del engine.mark.ran[:]
    wf = _restart(engine, wf, "a")
    assert engine.mark.ran == ["d", "e"], show(wf, engine)
    assert by_ref(wf, "c").status == S.SKIPPED, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_restart_beside_a_running_stage_does_not_count_for_its_jump(file_repository: Any, file_queue: Any) -> None:
    released = threading.Event()
    registered = {"jumps": Until(file_repository, lambda _: released.is_set(), TO_TARGET)}
    engine = Engine(file_repository, file_queue, registered)
    first, *rest = _raced("DISCRIMINATOR")
    first.requisite_stage_ref_ids = {"root"}
    workflow_id = engine.start([stage("root", "mark"), first, *rest])

    def until_root_and_after_have_run(times: int) -> Workflow:
        for _ in range(2000):
            wf = file_repository.retrieve(workflow_id)
            if engine.mark.ran.count("root") == times and by_ref(wf, "after").status == S.SUCCEEDED:
                if by_ref(wf, "root").status == S.SUCCEEDED:
                    return wf
            engine.processor.process_one()
        raise AssertionError(show(file_repository.retrieve(workflow_id), engine))

    wf = until_root_and_after_have_run(1)
    ids = {"execution_type": wf.type.value, "execution_id": wf.id}
    file_queue.push(RestartStage(**ids, stage_id=by_ref(wf, "root").id))
    until_root_and_after_have_run(2)
    released.set()
    wf = engine.drive(workflow_id)
    assert engine.mark.ran.count("target") == 1, show(wf, engine)
    assert engine.mark.ran.count("after") == 1, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_jump_to_a_stage_on_another_path_runs_it_again(file_repository: Any, file_queue: Any) -> None:
    engine = _late(file_repository, file_queue, "after")
    wf = engine.run([stage("late", "jumps"), stage("target", "mark"), stage("after", "mark", {"target"})])
    assert engine.mark.ran == ["target", "after"] * 2, show(wf, engine)
    assert by_ref(wf, "target").context["note"] == "from the jump"
    assert wf.status == S.SUCCEEDED, show(wf, engine)
