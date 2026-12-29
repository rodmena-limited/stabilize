"""What the end of a stage costs in a workflow with many stages (#184)."""

from __future__ import annotations

from collections.abc import Collection
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.dag import quorum
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from tests.flow_engine import Engine, by_ref, show, stage
from tests.waiting_tasks import Until

LEAVES = 12


class Stops(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.stopped()


@pytest.fixture()
def walks(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The number of stages of each walk through the workflow that looks for stages that can never start."""
    walked: list[int] = []
    walk = quorum.cut_off

    def counted(stages: Any) -> Collection[str]:
        walked.append(len(stages))
        return walk(stages)

    monkeypatch.setattr(quorum, "cut_off", counted)
    return walked


def test_a_workflow_without_a_counting_join_is_not_searched_for_missed_joins(
    repository: Any, queue: Any, walks: list[int]
) -> None:
    engine = Engine(repository, queue, {"stops": Stops()})
    stages = [stage("stops", "stops"), *(stage(f"leaf{i}", "mark") for i in range(LEAVES))]

    wf = engine.run(stages)

    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert walks == [], f"{len(walks)} walks through all stages"


def test_a_completion_walks_through_the_stages_once_for_all_its_joins(
    file_repository: Any, file_queue: Any, walks: list[int]
) -> None:
    leaves = [f"leaf{i}" for i in range(LEAVES)]
    slow = Until(
        file_repository, lambda statuses: all(statuses[ref].is_complete for ref in leaves), TaskResult.success()
    )
    engine = Engine(file_repository, file_queue, {"stops": Stops(), "slow": slow})
    joins = [
        stage(f"join{i}", "mark", {"stops", "slow"}, join_type=JoinType.N_OF_M, join_threshold=1) for i in range(LEAVES)
    ]
    stages = [stage("stops", "stops"), stage("slow", "slow"), *(stage(ref, "mark") for ref in leaves), *joins]

    wf = engine.run(stages)

    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert {by_ref(wf, join.ref_id).status for join in joins} == {S.SUCCEEDED}, show(wf, engine)
    assert walks, "no walk through the stages was counted"
    assert len(walks) <= 2 * len(stages), f"{len(walks)} walks through all stages"
