"""How a workflow ends when one of its regions was canceled."""

from __future__ import annotations

from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, Task, TaskResult, Workflow
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelRegion, CancelStage
from tests.flow_engine import Engine, by_ref, show, stage
from tests.waiting_tasks import Until, ended, never

STOPS = {"failPipeline": False}


class Fails(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.terminal("meant to fail")


def hot(ref: str = "hot", needs: set[str] | None = None) -> StageExecution:
    return stage(ref, "runs", needs, cancel_region="r")


def _run(store: Any, queue: Any, stages: list[StageExecution], how: str = "region") -> tuple[Workflow, Engine]:
    """Run *stages*, cancel the region, the workflow or the stage itself while the stage hot runs, and go on."""
    tasks = {
        "runs": Until(store, never, TaskResult.success()),
        "after_hot": Until(store, ended("hot"), TaskResult.success()),
        "fails": Fails(),
    }
    engine = Engine(store, queue, tasks)
    wid = engine.start(stages)
    for _ in range(400):
        if by_ref(store.retrieve(wid), "hot").status == S.RUNNING:
            break
        engine.processor.process_one()
    wf = store.retrieve(wid)
    assert by_ref(wf, "hot").status == S.RUNNING, show(wf, engine)
    if how == "region":
        queue.push(CancelRegion(execution_type="PIPELINE", execution_id=wid, region="r"))
    elif how == "stage":
        queue.push(CancelStage(execution_type="PIPELINE", execution_id=wid, stage_id=by_ref(wf, "hot").id))
    else:
        Orchestrator(queue, store=store).cancel(wf, "operator", "enough")
    return engine.drive(wid, timeout=10), engine


def test_a_region_that_nothing_waited_for_leaves_the_workflow_succeeded(file_repository: Any, file_queue: Any) -> None:
    stages = [stage("split", "mark"), hot(needs={"split"}), stage("safe", "after_hot", {"split"})]
    wf, engine = _run(file_repository, file_queue, [*stages, stage("after_safe", "mark", {"safe"})])
    assert by_ref(wf, "hot").status == S.CANCELED, show(wf, engine)
    assert engine.mark.ran == ["split", "after_safe"], show(wf, engine)
    assert (wf.status, wf.is_canceled) == (S.SUCCEEDED, False), show(wf, engine)


@pytest.mark.parametrize(("join", "threshold"), [("N_OF_M", 2), ("DISCRIMINATOR", 0), ("MULTI_MERGE", 0)])
def test_a_join_that_enough_other_branches_reach_leaves_the_workflow_succeeded(
    file_repository: Any, file_queue: Any, join: str, threshold: int
) -> None:
    joined = stage("gate", "mark", {"hot", "one", "two"}, join_type=JoinType[join], join_threshold=threshold)
    stages = [hot(), stage("one", "after_hot"), stage("two", "after_hot"), joined, stage("last", "mark", {"gate"})]
    wf, engine = _run(file_repository, file_queue, stages)
    assert by_ref(wf, "last").status == S.SUCCEEDED, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_region_of_two_stages_in_a_row_leaves_the_workflow_succeeded(file_repository: Any, file_queue: Any) -> None:
    wf, engine = _run(file_repository, file_queue, [hot(), hot("behind", {"hot"}), stage("safe", "after_hot")])
    assert [by_ref(wf, ref).status for ref in ("hot", "behind")] == [S.CANCELED] * 2, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def _hold_back(store: Any, queue: Any, monkeypatch: Any, ref: str) -> list[CancelStage]:
    """Take the cancel of *ref* out of the queue, as if another worker had it and was slow."""
    late: list[CancelStage] = []
    poll = queue.poll_one

    def poll_one() -> Any:
        message = poll()
        if late or not isinstance(message, CancelStage) or store.retrieve_stage(message.stage_id).ref_id != ref:
            return message
        late.append(message)
        queue.ack(message)
        return poll()

    monkeypatch.setattr(queue, "poll_one", poll_one)
    return late


def test_a_workflow_that_ends_before_the_last_cancel_of_its_region_is_succeeded(
    file_repository: Any, file_queue: Any, monkeypatch: Any
) -> None:
    late = _hold_back(file_repository, file_queue, monkeypatch, "behind")
    wf, engine = _run(file_repository, file_queue, [hot(), hot("behind", {"hot"}), stage("safe", "after_hot")])
    assert len(late) == 1, show(wf, engine)
    assert by_ref(wf, "behind").status == S.NOT_STARTED, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    file_queue.push(CancelStage(execution_type="PIPELINE", execution_id=wf.id, stage_id=late[0].stage_id))
    engine.processor.process_all(timeout=10)
    assert file_repository.retrieve(wf.id).status == S.SUCCEEDED


@pytest.mark.parametrize("slow", [False, True], ids=["both_canceled_in_time", "one_cancel_is_slow"])
@pytest.mark.parametrize(
    ("region", "ends"),
    [({"behind"}, S.TERMINAL), ({"behind", "join"}, S.SUCCEEDED), ({"join"}, S.SUCCEEDED)],
    ids=["a_branch", "a_branch_and_the_join", "the_join"],
)
def test_the_order_of_the_cancels_of_a_region_does_not_decide_how_a_workflow_ends(
    file_repository: Any, file_queue: Any, monkeypatch: Any, region: set[str], ends: S, slow: bool
) -> None:
    held = sorted(region)[0]
    late = _hold_back(file_repository, file_queue, monkeypatch, held) if slow else []
    needs = {"other", "behind"} if region == {"behind"} else {"other", "behind", "hot"}
    stages = [
        hot(),
        stage("stops", "fails", context=STOPS),
        stage("other", "mark", {"stops"}),
        stage("behind", "mark", {"stops"}),
        stage("join", "mark", needs, join_type=JoinType.N_OF_M, join_threshold=2),
        stage("safe", "after_hot"),
    ]
    for one in stages:
        if one.ref_id in region:
            one.cancel_region = "r"
    wf, engine = _run(file_repository, file_queue, stages)
    assert len(late) == slow, show(wf, engine)
    assert by_ref(wf, held).status == (S.NOT_STARTED if slow else S.CANCELED), show(wf, engine)
    assert wf.status == ends, show(wf, engine)


def test_a_stopped_branch_beside_the_region_leaves_the_workflow_succeeded(
    file_repository: Any, file_queue: Any
) -> None:
    stopped = [stage("stops", "fails", context=STOPS), stage("behind", "mark", {"stops"})]
    wf, engine = _run(file_repository, file_queue, [hot(), *stopped, stage("safe", "after_hot")])
    assert [by_ref(wf, ref).status for ref in ("stops", "behind")] == [S.STOPPED, S.NOT_STARTED], show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_stage_that_waited_for_the_region_ends_the_workflow_canceled(file_repository: Any, file_queue: Any) -> None:
    stages = [hot(), stage("safe", "after_hot"), stage("behind", "mark", {"hot"})]
    wf, engine = _run(file_repository, file_queue, stages)
    assert by_ref(wf, "behind").status == S.NOT_STARTED, show(wf, engine)
    assert wf.status == S.CANCELED, show(wf, engine)


def test_a_workflow_without_any_other_last_stage_ends_canceled(file_repository: Any, file_queue: Any) -> None:
    wf, engine = _run(file_repository, file_queue, [stage("first", "mark"), hot(needs={"first"})])
    assert by_ref(wf, "first").status == S.SUCCEEDED, show(wf, engine)
    assert wf.status == S.CANCELED, show(wf, engine)


@pytest.mark.parametrize("how", ["workflow", "stage"])
def test_another_way_to_cancel_the_stage_ends_the_workflow_canceled(
    file_repository: Any, file_queue: Any, how: str
) -> None:
    one = hot() if how == "workflow" else stage("hot", "runs")
    wf, engine = _run(file_repository, file_queue, [one, stage("safe", "after_hot")], how)
    assert by_ref(wf, "hot").status == S.CANCELED, show(wf, engine)
    assert wf.status == S.CANCELED, show(wf, engine)


def test_a_failed_branch_beside_the_region_ends_the_workflow_terminal(file_repository: Any, file_queue: Any) -> None:
    then_fail = {"completeOtherBranchesThenFail": True, **STOPS}
    stages = [hot(), stage("safe", "after_hot"), stage("stops", "fails", context=then_fail)]
    wf, engine = _run(file_repository, file_queue, stages)
    assert wf.status == S.TERMINAL, show(wf, engine)
