"""Milestone gates that wait for a join that will fail, and gates that wait for each other."""

from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from tests.flow_engine import Engine, by_ref, show, stage


class Polls(Task):
    """Runs *polls* times before it succeeds, or stops the branch of the stage."""

    def __init__(self) -> None:
        self.runs: dict[str, int] = {}

    def execute(self, stage: StageExecution) -> TaskResult:
        self.runs[stage.ref_id] = self.runs.get(stage.ref_id, 0) + 1
        if self.runs[stage.ref_id] <= int(stage.context.get("polls") or 0):
            return TaskResult.running()
        return TaskResult.terminal("stops") if stage.context.get("stops") else TaskResult.success()


def _stops(polls: int = 0) -> dict[str, Any]:
    return {"polls": polls, "stops": True, "failPipeline": False}


def _run(repository: Any, queue: Any, stages: list[StageExecution]) -> tuple[Workflow, Engine]:
    engine = Engine(repository, queue, {"polls": Polls()})
    workflow = engine.start(stages)
    engine.processor.process_all(timeout=20)
    return repository.retrieve(workflow), engine


@pytest.mark.parametrize("status", ["RUNNING", "SUCCEEDED"])
@pytest.mark.parametrize("milestone", ["join", "behind"])
@pytest.mark.parametrize("first", ["the gated stage", "the join"])
def test_a_stage_that_waits_for_a_join_that_will_fail_is_not_skipped(
    repository: Any, queue: Any, status: str, milestone: str, first: str
) -> None:
    branch, before_the_gate = ({"polls": 4}, {}) if first == "the gated stage" else ({}, {"polls": 4})
    stages = [
        stage("arrives", "polls", {"stopped"}, context=branch),
        stage("stopped", "polls"),
        stage("halts", "polls", {"stopped"}, context=_stops()),
        stage("cut_off", "mark", {"halts"}),
        stage("join", "mark", {"arrives", "halts", "cut_off"}, join_type=JoinType.N_OF_M, join_threshold=3),
        stage("behind", "mark", {"join"}),
        stage("before", "polls", {"halts_too"}, context=before_the_gate),
        stage("halts_too", "polls"),
        stage("gated", "mark", {"before"}, milestone_ref_id=milestone, milestone_status=status),
        stage("after", "mark", {"gated"}),
    ]
    workflow, engine = _run(repository, queue, stages)
    assert workflow.status == S.TERMINAL, show(workflow, engine)
    assert by_ref(workflow, "join").status == S.TERMINAL, show(workflow, engine)
    assert by_ref(workflow, "gated").status == S.NOT_STARTED, show(workflow, engine)
    assert engine.mark.ran == []


def test_a_stage_does_not_run_when_each_branch_of_the_join_it_waits_for_stops(repository: Any, queue: Any) -> None:
    stages = [
        stage("first", "polls", context=_stops()),
        stage("later", "polls", context=_stops(4)),
        stage("join", "mark", {"first", "later"}, join_type=JoinType.N_OF_M, join_threshold=2),
        stage("gated", "mark", milestone_ref_id="join", milestone_status="RUNNING"),
        stage("after", "mark", {"gated"}),
    ]
    workflow, engine = _run(repository, queue, stages)
    assert workflow.status == S.TERMINAL, show(workflow, engine)
    assert by_ref(workflow, "join").status == S.TERMINAL, show(workflow, engine)
    assert by_ref(workflow, "gated").status == S.NOT_STARTED, show(workflow, engine)
    assert engine.mark.ran == []


def test_a_stage_is_skipped_when_no_branch_reaches_the_join_it_waits_for(repository: Any, queue: Any) -> None:
    stages = [
        stage("stops", "polls", context=_stops(4)),
        stage("first", "mark", {"stops"}),
        stage("later", "mark", {"stops"}),
        stage("join", "mark", {"first", "later"}, join_type=JoinType.N_OF_M, join_threshold=2),
        stage("gated", "mark", milestone_ref_id="join", milestone_status="RUNNING"),
        stage("after", "mark", {"gated"}),
    ]
    workflow, engine = _run(repository, queue, stages)
    assert workflow.status == S.SUCCEEDED, show(workflow, engine)
    assert by_ref(workflow, "join").status == S.NOT_STARTED
    assert by_ref(workflow, "gated").status == S.SKIPPED, show(workflow, engine)
    assert engine.mark.ran == ["after"]


@pytest.mark.parametrize("stopped", [0, 2])
@pytest.mark.parametrize("join", ["DISCRIMINATOR", "MULTI_MERGE", "N_OF_M"])
def test_two_stages_that_wait_for_a_stage_behind_the_other_do_not_wait_for_good(
    repository: Any, queue: Any, join: str, stopped: int
) -> None:
    halted = [stage(f"stopped{i}", "polls", context=_stops()) for i in range(stopped)]
    needs = {"x1", "x2", *(one.ref_id for one in halted)}
    stages = [
        *halted,
        stage("g1", "mark", milestone_ref_id="join", milestone_status="RUNNING"),
        stage("g2", "mark", milestone_ref_id="join", milestone_status="RUNNING"),
        stage("x1", "mark", {"g1"}),
        stage("x2", "mark", {"g2"}),
        stage("join", "mark", needs, join_type=JoinType[join], join_threshold=1 if join == "N_OF_M" else 0),
    ]
    workflow, engine = _run(repository, queue, stages)
    assert workflow.status == S.SUCCEEDED, show(workflow, engine)
    assert by_ref(workflow, "join").status == S.SUCCEEDED, show(workflow, engine)
    assert engine.mark.ran[0] in ("g1", "g2")


def test_two_gated_stages_wait_while_their_milestone_can_still_be_reached(repository: Any, queue: Any) -> None:
    stages = [
        stage("slow", "polls", context={"polls": 6}),
        stage("ticket", "mark", {"slow"}),
        stage("g1", "mark", milestone_ref_id="ticket", milestone_status="SUCCEEDED"),
        stage("g2", "mark", milestone_ref_id="ticket", milestone_status="SUCCEEDED"),
    ]
    workflow, engine = _run(repository, queue, stages)
    assert workflow.status == S.SUCCEEDED, show(workflow, engine)
    assert engine.mark.ran[0] == "ticket" and sorted(engine.mark.ran[1:]) == ["g1", "g2"]
