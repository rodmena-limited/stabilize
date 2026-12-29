"""A forward jump and the join on its way, when two workers handle them at the same time (#183)."""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import Any

import pytest

from stabilize import StageExecution, TaskResult
from stabilize.handlers.jump_to_stage import handler as jump_handler
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.models.workflow import Workflow
from tests.flow_engine import Engine, by_ref, on_read, show, stage
from tests.waiting_tasks import Until, ended

JOINS = ["DISCRIMINATOR", "N_OF_M"]


def _stages(join: str) -> list[StageExecution]:
    return [
        stage("source", "jumps"),
        stage("beside", "waits"),
        stage("join", "mark", {"source", "beside"}, join_type=JoinType[join], join_threshold=1),
        stage("target", "mark", {"join"}),
        stage("last", "mark", {"target"}),
    ]


def _other_worker(engine: Engine, workflow_id: str, reached: Callable[[Workflow], bool]) -> None:
    def work() -> None:
        for _ in range(400):
            if reached(engine.store.retrieve(workflow_id)):
                return
            engine.processor.process_one()

    worker = threading.Thread(target=work)
    worker.start()
    worker.join(20)
    assert not worker.is_alive()


def _ran_or_skipped(wf: Workflow, engine: Engine) -> None:
    ran = engine.mark.ran
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert ran.count("target") == 1 and ran.count("last") == 1, show(wf, engine)
    assert ran.count("join") == (by_ref(wf, "join").status == S.SUCCEEDED), show(wf, engine)
    assert by_ref(wf, "join").status in {S.SUCCEEDED, S.SKIPPED}, show(wf, engine)


@pytest.mark.parametrize("join", JOINS)
@pytest.mark.parametrize("reaches", [S.RUNNING, S.SUCCEEDED])
def test_a_join_that_starts_after_the_jump_was_read_is_not_skipped(
    file_repository: Any, file_queue: Any, monkeypatch: Any, join: str, reaches: S
) -> None:
    read = threading.Event()
    tasks = {
        "jumps": Until(file_repository, lambda _: True, TaskResult.jump_to("target")),
        "waits": Until(file_repository, lambda _: read.is_set(), TaskResult.success()),
    }
    engine = Engine(file_repository, file_queue, tasks)
    original = jump_handler.get_bypassed_stages

    def interrupted(execution: Workflow, *rest: Any) -> list[StageExecution]:
        found = original(execution, *rest)
        if not read.is_set():
            assert [one.ref_id for one in found] == ["join"]
            read.set()
            _other_worker(engine, execution.id, lambda wf: by_ref(wf, "join").status == reaches)
            assert by_ref(file_repository.retrieve(execution.id), "join").status == reaches
        return found

    monkeypatch.setattr(jump_handler, "get_bypassed_stages", interrupted)
    wf = engine.run(_stages(join))
    assert read.is_set(), show(wf, engine)
    _ran_or_skipped(wf, engine)
    assert by_ref(wf, "join").status == S.SUCCEEDED, show(wf, engine)


@pytest.mark.parametrize("join", JOINS)
@pytest.mark.parametrize("window", ["before_claim", "after_claim"])
def test_a_join_whose_start_was_read_before_the_jump_runs_or_is_skipped(
    file_repository: Any, file_queue: Any, monkeypatch: Any, join: str, window: str
) -> None:
    read = threading.Event()
    tasks = {
        "jumps": Until(file_repository, lambda _: read.is_set(), TaskResult.jump_to("target")),
        "waits": Until(file_repository, lambda _: True, TaskResult.success()),
    }
    engine = Engine(file_repository, file_queue, tasks)
    during: list[S] = []

    def interrupt(execution_id: str, ref_id: str) -> None:
        if ref_id == "join" and not read.is_set():
            read.set()
            _other_worker(engine, execution_id, lambda wf: by_ref(wf, "source").status == S.SUCCEEDED)
            seen = file_repository.retrieve(execution_id)
            assert by_ref(seen, "source").status == S.SUCCEEDED
            during.append(by_ref(seen, "join").status)

    on_read(monkeypatch, file_repository, window, interrupt)
    wf = engine.run(_stages(join))
    assert len(during) == 1, show(wf, engine)
    _ran_or_skipped(wf, engine)
    if window == "before_claim":
        assert during == [S.SKIPPED]
        assert by_ref(wf, "join").status == S.SKIPPED, show(wf, engine)


def test_a_join_that_ends_while_the_target_runs_does_not_start_it_again(file_repository: Any, file_queue: Any) -> None:
    tasks = {
        "jumps": Until(file_repository, lambda _: True, TaskResult.jump_to("target")),
        "waits": Until(file_repository, lambda seen: seen["target"] == S.RUNNING, TaskResult.success()),
        "works": Until(file_repository, ended("report"), TaskResult.success()),
    }
    engine = Engine(file_repository, file_queue, tasks)
    wf = engine.run(
        [
            stage("source", "jumps"),
            stage("beside", "waits"),
            stage("join", "mark", {"source", "beside"}),
            stage("target", "works", {"join"}),
            stage("report", "mark", {"join"}),
            stage("last", "mark", {"target"}),
        ]
    )
    assert engine.mark.ran == ["join", "report", "last"], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
