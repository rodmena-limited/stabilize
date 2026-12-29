"""N-of-M joins that no branch reaches."""

from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelRegion
from stabilize.recovery import recover_on_startup
from tests.flow_engine import Engine, by_ref, show, stage

STOPS = {"failPipeline": False}
NAMES = ("b0", "b1", "b2")


class Fails(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.terminal("meant to fail")


class Stops(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.stopped()


class Polls(Task):
    """Answers RUNNING until each other branch has ended."""

    def __init__(self, store: Any) -> None:
        self.store = store
        self.seen: list[S] = []

    def execute(self, s: StageExecution) -> TaskResult:
        wf = self.store.retrieve(s.execution.id)
        self.seen.append(by_ref(wf, "gate").status)
        others = [by_ref(wf, name).status for name in NAMES if name != s.ref_id]
        return TaskResult.success() if all(one.is_complete for one in others) else TaskResult.running()


def gate(threshold: int, needs: set[str]) -> list[StageExecution]:
    join = stage("gate", "mark", needs, join_type=JoinType.N_OF_M, join_threshold=threshold)
    return [join, stage("last", "mark", {"gate"})]


def ended(wf: Workflow) -> tuple[S, S, S]:
    return wf.status, by_ref(wf, "gate").status, by_ref(wf, "last").status


@pytest.mark.parametrize("how", ["fails", "stops"])
@pytest.mark.parametrize("threshold", [1, 2, 3])
@pytest.mark.parametrize("lost", [0, 1, 2, 3])
def test_a_missed_threshold_ends_terminal_however_many_branches_stopped(
    repository: Any, queue: Any, lost: int, threshold: int, how: str
) -> None:
    engine = Engine(repository, queue, {"fails": Fails(), "stops": Stops()})
    branches = [stage(n, how if i < lost else "mark", context=STOPS) for i, n in enumerate(NAMES)]
    wf = engine.run([*branches, *gate(threshold, set(NAMES))])
    met = 3 - lost >= threshold
    assert ended(wf) == ((S.SUCCEEDED,) * 3 if met else (S.TERMINAL, S.TERMINAL, S.NOT_STARTED)), show(wf, engine)
    if not met and lost == 3:
        assert f"threshold of {threshold}" in str(by_ref(wf, "gate").context["exception"])


@pytest.mark.parametrize("depth", [1, 3])
def test_branches_behind_different_stopped_stages_miss_the_threshold(repository: Any, queue: Any, depth: int) -> None:
    engine = Engine(repository, queue, {"fails": Fails()})
    chains = [[stage(f"{n}_{i}", "mark", {f"{n}_{i - 1}" if i else n}) for i in range(depth)] for n in NAMES]
    heads = [stage(n, "fails", {"root"}, STOPS) for n in NAMES]
    needs = {chain[-1].ref_id for chain in chains}
    wf = engine.run([stage("root", "mark"), *heads, *[s for chain in chains for s in chain], *gate(2, needs)])
    assert ended(wf) == (S.TERMINAL, S.TERMINAL, S.NOT_STARTED), show(wf, engine)
    assert engine.mark.ran == ["root"], show(wf, engine)


def test_one_stopped_stage_before_the_split_leaves_the_join_out(repository: Any, queue: Any) -> None:
    engine = Engine(repository, queue, {"fails": Fails()})
    branches = [stage(n, "mark", {"root"}) for n in NAMES]
    wf = engine.run([stage("root", "fails", context=STOPS), *branches, stage("beside", "mark"), *gate(2, set(NAMES))])
    assert ended(wf) == (S.SUCCEEDED, S.NOT_STARTED, S.NOT_STARTED), show(wf, engine)
    assert engine.mark.ran == ["beside"], show(wf, engine)


def test_the_join_waits_while_a_branch_can_still_arrive(file_repository: Any, file_queue: Any) -> None:
    polls = Polls(file_repository)
    engine = Engine(file_repository, file_queue, {"fails": Fails(), "polls": polls})
    branches = [stage("b0", "fails", context=STOPS), stage("b1", "fails", context=STOPS), stage("b2", "polls")]
    wf = engine.run([*branches, *gate(2, set(NAMES))])
    assert by_ref(wf, "b2").status == S.SUCCEEDED and set(polls.seen) == {S.NOT_STARTED}, show(wf, engine)
    assert ended(wf) == (S.TERMINAL, S.TERMINAL, S.NOT_STARTED), show(wf, engine)


def test_canceled_branches_do_not_fail_the_workflow(file_repository: Any, file_queue: Any) -> None:
    class Waits(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.running()

    engine = Engine(file_repository, file_queue, {"waits": Waits()})
    branches = [stage(n, "waits") for n in NAMES]
    for one in branches:
        one.cancel_region = "r"
    wid = engine.start([*branches, *gate(2, set(NAMES))])
    for _ in range(200):
        engine.processor.process_one()
        if all(by_ref(file_repository.retrieve(wid), n).status == S.RUNNING for n in NAMES):
            break
    file_queue.push(CancelRegion(execution_type="PIPELINE", execution_id=wid, region="r"))
    wf = engine.drive(wid)
    assert ended(wf) == (S.CANCELED, S.NOT_STARTED, S.NOT_STARTED), show(wf, engine)


def test_a_sweep_ends_the_join_when_the_last_message_was_lost(file_repository: Any, file_queue: Any) -> None:
    engine = Engine(file_repository, file_queue, {})
    branches = [stage(n, "mark") for n in NAMES]
    wf = Workflow.create(application="repro", name="repro", stages=[*branches, *gate(2, set(NAMES))])
    wf.status = S.RUNNING
    for one in branches:
        one.status = one.tasks[0].status = S.STOPPED
    file_repository.store(wf)
    assert file_queue.size() == 0
    recover_on_startup(file_repository, file_queue, application="repro")
    after = engine.drive(wf.id)
    assert ended(after) == (S.TERMINAL, S.TERMINAL, S.NOT_STARTED), show(after, engine)
