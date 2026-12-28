"""A branch that stopped, was canceled or failed, beside branches that go on."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, Task, TaskResult, Workflow
from stabilize.dag.concurrency import WAITING
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelRegion, CompleteWorkflow, RestartStage, SignalStage, StartStage
from stabilize.tasks.interface import RetryableTask
from tests.flow_engine import Engine, by_ref, show, stage

STOPS = {"failPipeline": False}


class Fails(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.terminal("meant to fail")


class Until(RetryableTask):
    """Polls until *met* accepts the stages of the workflow by ref_id, and *more* times after that."""

    def __init__(self, store: Any, met: Callable[[dict[str, S]], bool], result: TaskResult, more: int = 0) -> None:
        self.store, self.met, self.result, self.more = store, met, result, more

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=20)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)

    def execute(self, s: StageExecution) -> TaskResult:
        if not self.met({one.ref_id: one.status for one in self.store.retrieve(s.execution.id).stages}):
            return TaskResult.running()
        self.more -= 1
        return TaskResult.running() if self.more >= 0 else self.result


class Suspends(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        if s.context.get("_signal_name"):
            return TaskResult.success()
        return TaskResult.suspend()


def _never(_statuses: dict[str, S]) -> bool:
    return False


def _run_until(engine: Engine, wid: str, ref: str, status: S) -> None:
    for _ in range(400):
        if by_ref(engine.store.retrieve(wid), ref).status == status:
            return
        engine.processor.process_one()
    raise AssertionError(show(engine.store.retrieve(wid), engine))


def _ids(wid: str) -> dict[str, str]:
    return {"execution_type": "PIPELINE", "execution_id": wid}


ENDS = {"stopped": S.SUCCEEDED, "canceled": S.CANCELED, "restarted": S.TERMINAL}


@pytest.mark.parametrize("behind", [1, 3])
@pytest.mark.parametrize("join", ["AND", "OR", "N_OF_M"])
@pytest.mark.parametrize("end", list(ENDS))
def test_a_join_that_waits_behind_a_halted_branch_does_not_keep_the_workflow_open(
    file_repository: Any, file_queue: Any, end: str, join: str, behind: int
) -> None:
    after_a = Until(file_repository, lambda statuses: statuses["a"].is_complete, TaskResult.success())
    polls = Until(file_repository, _never, TaskResult.success())
    engine = Engine(file_repository, file_queue, {"fails": Fails(), "after_a": after_a, "polls": polls})
    chain = [stage(f"b{i}", "mark", {f"b{i - 1}" if i else "a"}) for i in range(behind)]
    stages = [
        stage("a", "polls" if end == "canceled" else "fails", context=STOPS if end == "stopped" else {}),
        *chain,
        stage("c", "mark" if end == "restarted" else "after_a"),
        stage("join", "mark", {chain[-1].ref_id, "c"}, join_type=JoinType[join], join_threshold=2),
        stage("last", "mark", {"join"}),
    ]
    stages[0].cancel_region = "r"
    wid = engine.start(stages)
    if end == "canceled":
        _run_until(engine, wid, "c", S.RUNNING)
        file_queue.push(CancelRegion(**_ids(wid), region="r"))
    wf = engine.drive(wid, timeout=8)
    if end == "restarted":
        assert wf.status == S.TERMINAL, show(wf, engine)
        file_queue.push(RestartStage(**_ids(wid), stage_id=by_ref(wf, "c").id))
        wf = engine.drive(wid, timeout=8)
    assert by_ref(wf, "c").status == S.SUCCEEDED, show(wf, engine)
    missed = join == "N_OF_M" and end != "restarted"
    assert by_ref(wf, "join").status == (S.TERMINAL if missed else S.NOT_STARTED), show(wf, engine)
    assert by_ref(wf, "last").status == S.NOT_STARTED, show(wf, engine)
    assert wf.status == (S.TERMINAL if missed else ENDS[end]), show(wf, engine)


@pytest.mark.parametrize("join", ["AND", "N_OF_M", "DISCRIMINATOR", "MULTI_MERGE"])
def test_a_join_of_a_blocked_branch_and_the_loser_of_a_choice_does_not_keep_the_workflow_open(
    repository: Any, queue: Any, join: str
) -> None:
    engine = Engine(repository, queue, {})
    loser = stage("loser", "mark", context={"_pruned": True})
    joined = stage("join", "mark", {"b", "loser"}, join_type=JoinType[join], join_threshold=1)
    stages = [stage("a", "mark"), stage("b", "mark", {"a"}), loser, joined, stage("last", "mark", {"join"})]
    wf = Workflow.create(application="repro", name="repro", stages=stages)
    wf.status, by_ref(wf, "a").status, loser.status = S.RUNNING, S.STOPPED, S.SKIPPED
    repository.store(wf)
    queue.push(StartStage(**_ids(wf.id), stage_id=joined.id))
    engine.processor.process_all(timeout=5.0)
    after = repository.retrieve(wf.id)
    assert [by_ref(after, ref).status for ref in ("b", "join", "last")] == [S.NOT_STARTED] * 3, show(after, engine)
    assert after.status == S.SUCCEEDED, show(after, engine)


def test_a_join_behind_a_failed_branch_does_not_end_the_workflow_while_another_branch_runs(
    file_repository: Any, file_queue: Any
) -> None:
    restarted: list[str] = []

    def c_has_run_again(statuses: dict[str, S]) -> bool:
        return bool(restarted) and engine.mark.ran.count("c") == 2 and statuses["c"] == S.SUCCEEDED

    late = Until(file_repository, c_has_run_again, TaskResult.success())
    after_c = Until(file_repository, lambda statuses: statuses["c"].is_complete, TaskResult.terminal("meant to fail"))
    engine = Engine(file_repository, file_queue, {"after-c": after_c, "late": late})
    stages = [
        stage("a", "after-c"),
        stage("b", "mark", {"a"}),
        stage("c", "mark"),
        stage("join", "mark", {"b", "c"}),
        stage("d", "late"),
        stage("e", "mark", {"d"}),
    ]
    wid = engine.start(stages)
    wf = engine.drive(wid, timeout=8)
    assert (wf.status, by_ref(wf, "e").status) == (S.TERMINAL, S.NOT_STARTED), show(wf, engine)
    late.more = 30
    for ref in ("d", "c"):
        restarted.append(ref)
        file_queue.push(RestartStage(**_ids(wid), stage_id=by_ref(wf, ref).id))
    wf = engine.drive(wid, timeout=8)
    assert [by_ref(wf, ref).status for ref in "cde"] == [S.SUCCEEDED] * 3, show(wf, engine)
    assert (wf.status, by_ref(wf, "join").status) == (S.TERMINAL, S.NOT_STARTED), show(wf, engine)


@pytest.mark.parametrize(
    ("status", "ends"),
    [
        (S.NOT_STARTED, False),
        (S.RUNNING, False),
        (S.SUSPENDED, False),
        (S.PAUSED, False),
        (S.BUFFERED, False),
        (S.SUCCEEDED, True),
        (S.SKIPPED, True),
        (S.FAILED_CONTINUE, True),
    ],
)
def test_a_workflow_with_a_stopped_stage_ends_once_no_other_stage_is_open(
    repository: Any, queue: Any, status: S, ends: bool
) -> None:
    engine = Engine(repository, queue, {})
    wf = Workflow.create(application="repro", name="repro", stages=[stage("a", "mark"), stage("b", "mark")])
    wf.status = S.RUNNING
    by_ref(wf, "a").status, by_ref(wf, "b").status = S.STOPPED, status
    repository.store(wf)
    queue.push(CompleteWorkflow(**_ids(wf.id)))
    assert engine.processor.process_one()
    after = repository.retrieve(wf.id)
    assert after.status == (S.SUCCEEDED if ends else S.RUNNING), show(after, engine)


def test_a_stopped_branch_does_not_end_a_workflow_that_waits_for_a_signal(
    file_repository: Any, file_queue: Any
) -> None:
    after_s = Until(file_repository, lambda statuses: statuses["s"] == S.SUSPENDED, TaskResult.terminal("stops"))
    engine = Engine(file_repository, file_queue, {"after_s": after_s, "suspends": Suspends()})
    wid = engine.start([stage("a", "after_s", context=STOPS), stage("s", "suspends"), stage("last", "mark", {"s"})])
    wf = engine.drive(wid, timeout=8)
    assert by_ref(wf, "a").status == S.STOPPED, show(wf, engine)
    assert (wf.status, by_ref(wf, "s").status) == (S.RUNNING, S.SUSPENDED), show(wf, engine)
    file_queue.push(SignalStage(**_ids(wid), stage_id=by_ref(wf, "s").id, signal_name="go", persistent=True))
    wf = engine.drive(wid, timeout=8)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert engine.mark.ran == ["last"], show(wf, engine)


@pytest.mark.parametrize("then_fail", [False, True])
@pytest.mark.parametrize("canceled", ["workflow", "region", "nothing"])
def test_the_other_branches_decide_how_a_workflow_with_a_stopped_stage_ends(
    file_repository: Any, file_queue: Any, canceled: str, then_fail: bool
) -> None:
    after_a = Until(
        file_repository,
        lambda statuses: canceled == "nothing" and statuses["a"].is_complete,
        TaskResult.success(),
    )
    engine = Engine(file_repository, file_queue, {"fails": Fails(), "after_a": after_a})
    context = {**STOPS, "completeOtherBranchesThenFail": True} if then_fail else STOPS
    wid = engine.start(
        [stage("a", "fails", context=context), stage("c", "after_a", cancel_region="r"), stage("d", "mark", {"c"})]
    )
    _run_until(engine, wid, "a", S.STOPPED)
    if canceled == "workflow":
        Orchestrator(file_queue, store=file_repository).cancel(file_repository.retrieve(wid), "tester", "enough")
    elif canceled == "region":
        file_queue.push(CancelRegion(**_ids(wid), region="r"))
    wf = engine.drive(wid, timeout=8)
    expected = S.TERMINAL if then_fail else S.SUCCEEDED if canceled == "nothing" else S.CANCELED
    assert wf.status == expected, show(wf, engine)
    assert by_ref(wf, "c").status == (S.SUCCEEDED if canceled == "nothing" else S.CANCELED), show(wf, engine)


def test_a_canceled_workflow_with_a_stopped_stage_and_an_outstanding_firing_ends_canceled(
    repository: Any, queue: Any
) -> None:
    engine = Engine(repository, queue, {})
    merge = stage("merge", "mark", {"quick", "late"}, {"_mm_consumed": ["quick"]}, join_type=JoinType.MULTI_MERGE)
    stages = [stage("a", "mark"), stage("quick", "mark"), stage("late", "mark"), merge]
    wf = Workflow.create(application="repro", name="repro", stages=stages)
    wf.status = S.RUNNING
    for one in wf.stages:
        one.status = S.STOPPED if one.ref_id == "a" else S.SUCCEEDED
    repository.store(wf)
    repository.cancel(wf.id, "a user", "no longer needed")
    queue.push(CompleteWorkflow(**_ids(wf.id)))
    assert engine.processor.process_one()
    after = repository.retrieve(wf.id)
    assert after.status == S.CANCELED, show(after, engine)


@pytest.mark.parametrize("then_fail", [False, True])
@pytest.mark.parametrize("other", ["runs", "waits-for-a-slot"])
def test_the_order_of_the_cancellations_does_not_decide_how_a_workflow_ends(
    repository: Any, queue: Any, other: str, then_fail: bool
) -> None:
    engine = Engine(repository, queue, {})
    context = {**STOPS, "completeOtherBranchesThenFail": then_fail}
    c = stage("c", "mark", context={} if other == "runs" else {WAITING: 1})
    wf = Workflow.create(
        application="repro", name="repro", stages=[stage("a", "mark", context=context), c, stage("d", "mark", {"c"})]
    )
    wf.status = S.RUNNING
    by_ref(wf, "a").status, by_ref(wf, "d").status = S.STOPPED, S.CANCELED
    if other == "runs":
        c.status = c.tasks[0].status = S.RUNNING
    repository.store(wf)
    repository.cancel(wf.id, "a user", "no longer needed")
    queue.push(CompleteWorkflow(**_ids(wf.id)))
    assert engine.processor.process_one()
    after = repository.retrieve(wf.id)
    assert after.status == (S.TERMINAL if then_fail else S.CANCELED), show(after, engine)
