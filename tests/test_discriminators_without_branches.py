"""Discriminators that no branch reaches."""

from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.recovery import recover_on_startup
from tests.flow_engine import Engine, by_ref, show, stage
from tests.waiting_tasks import Until, ended

STOPS = {"failPipeline": False}
NAMES = ("b0", "b1", "b2")
FAILED = (S.TERMINAL, S.TERMINAL, S.NOT_STARTED)


class Fails(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.terminal("meant to fail")


class Stops(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.stopped()


def gate(needs: set[str]) -> list[StageExecution]:
    return [stage("gate", "mark", needs, join_type=JoinType.DISCRIMINATOR), stage("last", "mark", {"gate"})]


def outcome(wf: Workflow) -> tuple[S, S, S]:
    return wf.status, by_ref(wf, "gate").status, by_ref(wf, "last").status


@pytest.mark.parametrize("how", ["fails", "stops"])
@pytest.mark.parametrize("lost", [0, 1, 2, 3])
def test_a_discriminator_fails_when_each_branch_stopped_and_not_before(
    repository: Any, queue: Any, lost: int, how: str
) -> None:
    engine = Engine(repository, queue, {"fails": Fails(), "stops": Stops()})
    branches = [stage(n, how if i < lost else "mark", context=STOPS) for i, n in enumerate(NAMES)]
    wf = engine.run([*branches, *gate(set(NAMES))])
    assert outcome(wf) == (FAILED if lost == 3 else (S.SUCCEEDED,) * 3), show(wf, engine)
    assert engine.mark.ran.count("gate") == (lost < 3), show(wf, engine)
    if lost == 3:
        assert "Discriminator" in str(by_ref(wf, "gate").context["exception"])


def test_a_discriminator_behind_different_stopped_stages_fails(repository: Any, queue: Any) -> None:
    engine = Engine(repository, queue, {"fails": Fails()})
    heads = [stage(n, "fails", {"root"}, STOPS) for n in NAMES]
    tails = [stage(f"{n}_next", "mark", {n}) for n in NAMES]
    wf = engine.run([stage("root", "mark"), *heads, *tails, *gate({one.ref_id for one in tails})])
    assert outcome(wf) == FAILED, show(wf, engine)
    assert engine.mark.ran == ["root"], show(wf, engine)


def test_one_stopped_stage_before_the_split_leaves_the_discriminator_out(repository: Any, queue: Any) -> None:
    engine = Engine(repository, queue, {"fails": Fails()})
    branches = [stage(n, "mark", {"root"}) for n in NAMES]
    wf = engine.run([stage("root", "fails", context=STOPS), *branches, stage("beside", "mark"), *gate(set(NAMES))])
    assert outcome(wf) == (S.SUCCEEDED, S.NOT_STARTED, S.NOT_STARTED), show(wf, engine)
    assert engine.mark.ran == ["beside"], show(wf, engine)


def test_the_discriminator_waits_for_the_last_branch(file_repository: Any, file_queue: Any) -> None:
    slow = Until(file_repository, lambda seen: seen["b0"].is_complete and seen["b1"].is_complete, TaskResult.success())
    engine = Engine(file_repository, file_queue, {"fails": Fails(), "slow": slow})
    branches = [stage("b0", "fails", context=STOPS), stage("b1", "fails", context=STOPS), stage("b2", "slow")]
    wf = engine.run([*branches, *gate(set(NAMES))])
    assert outcome(wf) == (S.SUCCEEDED,) * 3, show(wf, engine)


def test_a_branch_that_still_runs_ends_before_the_workflow_fails(file_repository: Any, file_queue: Any) -> None:
    beside = Until(file_repository, ended("b2"), TaskResult.success())
    engine = Engine(file_repository, file_queue, {"fails": Fails(), "beside": beside})
    branches = [stage(n, "fails", context=STOPS) for n in NAMES]
    wf = engine.run([*branches, *gate(set(NAMES)), stage("beside", "beside")])
    assert outcome(wf) == FAILED, show(wf, engine)


def test_a_sweep_ends_the_discriminator_when_the_last_message_was_lost(file_repository: Any, file_queue: Any) -> None:
    engine = Engine(file_repository, file_queue, {})
    branches = [stage(n, "mark") for n in NAMES]
    wf = Workflow.create(application="repro", name="repro", stages=[*branches, *gate(set(NAMES))])
    wf.status = S.RUNNING
    for one in branches:
        one.status = one.tasks[0].status = S.STOPPED
    file_repository.store(wf)
    assert file_queue.size() == 0
    recover_on_startup(file_repository, file_queue, application="repro")
    after = engine.drive(wf.id)
    assert outcome(after) == FAILED, show(after, engine)
