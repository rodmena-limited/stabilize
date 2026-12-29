"""A jump that is handled between the request of a cancel and the end of the stages it names (#186)."""

from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, TaskResult
from stabilize.handlers.jump_to_stage import JumpToStageHandler
from stabilize.models.status import WorkflowStatus as S
from stabilize.models.workflow import Workflow
from stabilize.queue.messages import CancelRegion, JumpToStage
from tests.flow_engine import Engine, by_ref, show, stage
from tests.test_jump_out_of_a_child_stage import Acts, Family, Runs
from tests.waiting_tasks import Statuses, Until


def _family_has_ended(statuses: Statuses) -> bool:
    return all(status.is_complete for ref, status in statuses.items() if ref not in {"first", "last", "other"})


@pytest.fixture
def runs(file_repository: Any, file_queue: Any) -> Runs:
    return Runs(file_repository, file_queue, last=Until(file_repository, _family_has_ended, TaskResult.success()))


def _cancel(workflow_id: str) -> CancelRegion:
    return CancelRegion(execution_type="PIPELINE", execution_id=workflow_id, region="hot")


def _hold_the_jump(queue: Any, monkeypatch: pytest.MonkeyPatch, store: Any = None, ends: str = "") -> list[JumpToStage]:
    """Hand a jump out once the stage *ends* has halted, or else once a cancel of the region has been handled.

    The cancel is asked for when the jump is due, unless *ends* names a stage that fails by itself.
    """
    original, held, handed, asked = queue.poll_one, [], [], []

    def is_due(workflow_id: str) -> bool:
        return by_ref(store.retrieve(workflow_id), ends).status.is_halt if ends else bool(asked)

    def poll_one() -> Any:
        if held and is_due(held[0].execution_id):
            handed.append(held.pop())
            return handed[-1]
        message = original()
        if isinstance(message, JumpToStage) and not held and not handed:
            held.append(message)
            if ends != "bad":
                queue.push(_cancel(message.execution_id))
            message = original()
        if isinstance(message, CancelRegion):
            asked.append(message)
        return message

    monkeypatch.setattr(queue, "poll_one", poll_one)
    return handed


def _family(work: str = "ok", other: str = "last", **family: Any) -> list[StageExecution]:
    parent = stage("parent", work, {"first"}, dict(family), type=Family.type, cancel_region="hot")
    return [stage("first", "ok"), parent, stage("last", "ok", {"parent"}), stage("other", other)]


PLACES = [
    ("before", "ok", ["first"]),
    ("after", "ok", ["first", "parent"]),
    ("on_failure", "fails", ["first", "parent"]),
]


@pytest.mark.parametrize("target", ["first", "last"])
@pytest.mark.parametrize(("place", "work", "until"), PLACES)
def test_a_child_of_a_canceled_parent_does_not_jump(
    runs: Runs, file_queue: Any, monkeypatch: Any, place: str, work: str, until: list[str], target: str
) -> None:
    handed = _hold_the_jump(file_queue, monkeypatch, runs.engine.store, "parent")
    wf = runs.engine.run(_family(work, **{place: [("child", f"to_{target}")]}))
    assert len(handed) == 1, runs.told(wf)
    assert runs.ran == [*until, "child"], runs.told(wf)
    assert by_ref(wf, "parent").status == by_ref(wf, "child").status == S.CANCELED, runs.told(wf)
    assert by_ref(wf, "last").status == S.NOT_STARTED and wf.status == S.CANCELED, runs.told(wf)


def test_a_child_of_a_child_does_not_jump_out_of_a_canceled_stage(
    runs: Runs, file_queue: Any, monkeypatch: Any
) -> None:
    handed = _hold_the_jump(file_queue, monkeypatch, runs.engine.store, "parent")
    wf = runs.engine.run(_family(before=[("setup", "ok")], under={"setup": [("download", "to_last")]}))
    assert len(handed) == 1, runs.told(wf)
    assert "last" not in runs.ran, runs.told(wf)
    assert {by_ref(wf, ref).status for ref in ("parent", "setup", "download")} == {S.CANCELED}, runs.told(wf)


def test_a_jump_inside_a_canceled_parent_is_ignored(runs: Runs, file_queue: Any, monkeypatch: Any) -> None:
    handed = _hold_the_jump(file_queue, monkeypatch, runs.engine.store, "parent")
    wf = runs.engine.run(_family(after=[("one", "to_third"), ("two", "ok"), ("third", "ok")]))
    assert len(handed) == 1, runs.told(wf)
    assert by_ref(wf, "one").status == S.CANCELED, runs.told(wf)
    assert "third" not in runs.ran, runs.told(wf)


@pytest.mark.parametrize("target", ["first", "last"])
def test_a_parent_canceled_while_the_jump_is_handled_stays_canceled(
    runs: Runs, file_queue: Any, monkeypatch: Any, target: str
) -> None:
    check, store, canceled = JumpToStageHandler._check_jump_count, runs.engine.store, []

    def cancel_then_check(self: Any, message: JumpToStage, execution: Workflow, *rest: Any) -> bool:
        if not canceled:
            canceled.append(message.stage_id)
            file_queue.push(_cancel(execution.id))
            while by_ref(store.retrieve(execution.id), "parent").status != S.CANCELED:
                assert runs.engine.processor.process_one()
        return check(self, message, execution, *rest)

    monkeypatch.setattr(JumpToStageHandler, "_check_jump_count", cancel_then_check)
    wf = runs.engine.run(_family(before=[("child", f"to_{target}")]))
    assert len(canceled) == 1, runs.told(wf)
    assert runs.ran == ["first", "child"], runs.told(wf)
    assert by_ref(wf, "parent").status == by_ref(wf, "child").status == S.CANCELED, runs.told(wf)


def test_of_two_children_that_jump_only_the_first_leaves_the_parent(runs: Runs, monkeypatch: Any) -> None:
    check, store, waited = JumpToStageHandler._check_jump_count, runs.engine.store, []

    def let_the_other_jump(self: Any, message: JumpToStage, execution: Workflow, *rest: Any) -> bool:
        if message.target_stage_ref_id == "other" and not waited:
            waited.append(message.stage_id)
            while not by_ref(store.retrieve(execution.id), "parent").status.is_complete:
                if not runs.engine.processor.process_one():
                    break
        return check(self, message, execution, *rest)

    monkeypatch.setattr(JumpToStageHandler, "_check_jump_count", let_the_other_jump)
    wf = runs.engine.run(_family(other="ok", before=[("next", "to_other"), ("child", "to_last")], side_by_side=True))
    assert len(waited) == 1, runs.told(wf)
    assert (runs.ran.count("other"), runs.ran.count("last")) == (1, 1), runs.told(wf)
    assert by_ref(wf, "next").status == S.SKIPPED and wf.status == S.SUCCEEDED, runs.told(wf)


@pytest.mark.parametrize("target", ["first", "last"])
@pytest.mark.parametrize(("place", "work", "until"), PLACES)
def test_the_failure_of_a_child_decides_over_the_jump_of_another(
    runs: Runs, file_queue: Any, monkeypatch: Any, place: str, work: str, until: list[str], target: str
) -> None:
    handed = _hold_the_jump(file_queue, monkeypatch, runs.engine.store, "bad")
    children = [("bad", "fails"), ("child", f"to_{target}")]
    wf = runs.engine.run(_family(work, side_by_side=True, **{place: children}))
    assert len(handed) == 1, runs.told(wf)
    assert [ref for ref in runs.ran if ref != "bad"] == [*until, "child"], runs.told(wf)
    assert by_ref(wf, "parent").status == wf.status == S.TERMINAL, runs.told(wf)
    assert by_ref(wf, "child").status == S.CANCELED, runs.told(wf)


@pytest.mark.parametrize("target", ["first", "last"])
def test_a_child_that_fails_while_the_jump_of_another_is_handled_decides(
    runs: Runs, monkeypatch: Any, target: str
) -> None:
    check, store, waited = JumpToStageHandler._check_jump_count, runs.engine.store, []

    def fail_then_check(self: Any, message: JumpToStage, execution: Workflow, *rest: Any) -> bool:
        if not waited:
            waited.append(by_ref(store.retrieve(execution.id), "bad").status)
            while not by_ref(store.retrieve(execution.id), "bad").status.is_halt:
                assert runs.engine.processor.process_one()
        return check(self, message, execution, *rest)

    monkeypatch.setattr(JumpToStageHandler, "_check_jump_count", fail_then_check)
    wf = runs.engine.run(_family(before=[("child", f"to_{target}"), ("bad", "fails")], side_by_side=True))
    assert waited == [S.RUNNING], runs.told(wf)
    assert [ref for ref in runs.ran if ref != "bad"] == ["first", "child"], runs.told(wf)
    assert by_ref(wf, "parent").status == wf.status == S.TERMINAL, runs.told(wf)


def test_a_child_does_not_jump_while_the_cancel_of_its_parent_waits(
    runs: Runs, file_queue: Any, monkeypatch: Any
) -> None:
    handed = _hold_the_jump(file_queue, monkeypatch)
    wf = runs.engine.run(_family(before=[("child", "to_last")]))
    assert len(handed) == 1, runs.told(wf)
    assert "last" not in runs.ran, runs.told(wf)
    assert by_ref(wf, "parent").status == by_ref(wf, "child").status == S.CANCELED, runs.told(wf)


def _loop(store: Any, queue: Any, monkeypatch: Any) -> tuple[Workflow, list[str], str, int]:
    ran: list[str] = []
    engine = Engine(store, queue, {"back": Acts(ran, lambda run: TaskResult.jump_to("a") if run == 1 else _ok())})
    handed = _hold_the_jump(queue, monkeypatch)
    stages = [stage("a", "mark"), stage("b", "back", {"a"}, cancel_region="hot"), stage("other", "mark")]
    wf = engine.run(stages)
    return wf, [*sorted(engine.mark.ran), *ran], show(wf, engine), len(handed)


def _ok() -> TaskResult:
    return TaskResult.success()


def test_a_loop_does_not_lose_the_cancel_that_waits_for_it(
    file_repository: Any, file_queue: Any, monkeypatch: Any
) -> None:
    wf, ran, told, handed = _loop(file_repository, file_queue, monkeypatch)
    assert handed == 1, told
    assert ran == ["a", "other", "b"], f"{told} {ran}"
    assert by_ref(wf, "b").status == S.CANCELED and wf.status == S.SUCCEEDED, told


def test_a_cancel_that_is_asked_for_after_the_first_check_of_the_jump_is_kept(
    file_repository: Any, file_queue: Any, monkeypatch: Any
) -> None:
    monkeypatch.setattr("stabilize.handlers.jump_to_stage.canceled.is_requested", lambda *_: False)
    wf, ran, told, handed = _loop(file_repository, file_queue, monkeypatch)
    assert handed == 1, told
    assert ran == ["a", "other", "b"], f"{told} {ran}"
    assert by_ref(wf, "b").status == S.CANCELED, told


def test_the_target_of_a_jump_keeps_the_cancel_that_waits_for_it(
    file_repository: Any, file_queue: Any, monkeypatch: Any
) -> None:
    ran: list[str] = []
    engine = Engine(file_repository, file_queue, {"ahead": Acts(ran, lambda _run: TaskResult.jump_to("c"))})
    handed = _hold_the_jump(file_queue, monkeypatch)
    stages = [stage("a", "ahead"), stage("b", "mark", {"a"}), stage("c", "mark", {"b"}, cancel_region="hot")]
    wf = engine.run([*stages, stage("other", "mark")])
    assert len(handed) == 1, show(wf, engine)
    assert engine.mark.ran == ["other"], show(wf, engine)
    assert {one.ref_id: one.status for one in wf.stages} == {
        "a": S.SUCCEEDED,
        "b": S.SKIPPED,
        "c": S.CANCELED,
        "other": S.SUCCEEDED,
    }, show(wf, engine)
