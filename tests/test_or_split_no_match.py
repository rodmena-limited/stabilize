from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, TaskResult, Workflow
from stabilize.models.stage import JoinType, SplitType
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.tasks.interface import Task
from tests.audit_support import drive, make_processor, stage, start

RAN: list[tuple[str, str]] = []

ACT = "verdict == 'act'"
NEVER = "verdict == 'never'"
UNEVALUABLE_A = "len(verdict) > 0"
UNEVALUABLE_B = "str(verdict) == 'act'"


class Mark(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RAN.append((stage.execution.id, stage.ref_id))
        return TaskResult.success(outputs={"ran": stage.ref_id})


def _split(conditions: dict[str, str], verdict: str = "answered") -> StageExecution:
    judge = stage("judge", ["mark"], context={"verdict": verdict})
    judge.split_type = SplitType.OR
    judge.split_conditions = dict(conditions)
    return judge


def _branch(ref: str, needs: set[str], **kw: Any) -> StageExecution:
    branch = stage(ref, ["mark"], needs=needs)
    for key, value in kw.items():
        setattr(branch, key, value)
    return branch


def _run(repository: WorkflowStore, queue: Queue, stages: list[StageExecution]) -> tuple[Workflow, set[str]]:
    wf = start(repository, queue, stages)
    processor = make_processor(repository, queue, {"mark": Mark})
    result = drive(processor, repository, wf.id, timeout=20.0, idle=1.5)
    return result, {ref for execution_id, ref in RAN if execution_id == wf.id}


def _statuses(workflow: Workflow) -> dict[str, str]:
    return {s.ref_id: s.status.name for s in workflow.stages}


@pytest.mark.parametrize("first", ["a1", "n"])
def test_no_branch_runs_when_every_condition_is_false(repository: WorkflowStore, queue: Queue, first: str) -> None:
    second = "n" if first == "a1" else "a1"
    result, ran = _run(
        repository,
        queue,
        [_split({"a1": ACT, "n": NEVER}), _branch(first, {"judge"}), _branch(second, {"judge"})],
    )
    assert ran == {"judge"}, f"a branch whose condition was false ran: {sorted(ran - {'judge'})}"
    statuses = _statuses(result)
    assert statuses["a1"] == "SKIPPED"
    assert statuses["n"] == "SKIPPED"
    assert result.status == WorkflowStatus.SUCCEEDED


def test_no_branch_runs_when_no_condition_can_be_evaluated(repository: WorkflowStore, queue: Queue) -> None:
    result, ran = _run(
        repository,
        queue,
        [_split({"a1": UNEVALUABLE_A, "n": UNEVALUABLE_B}), _branch("a1", {"judge"}), _branch("n", {"judge"})],
    )
    assert ran == {"judge"}, f"a branch whose condition could not be evaluated ran: {sorted(ran - {'judge'})}"
    assert _statuses(result) == {"judge": "SUCCEEDED", "a1": "SKIPPED", "n": "SKIPPED"}
    assert result.status == WorkflowStatus.SUCCEEDED


def test_what_follows_the_skipped_branches_is_skipped_and_the_workflow_ends(
    repository: WorkflowStore, queue: Queue
) -> None:
    result, ran = _run(
        repository,
        queue,
        [
            _split({"a1": ACT, "n": NEVER}),
            _branch("a1", {"judge"}),
            _branch("a2", {"a1"}),
            _branch("n", {"judge"}),
            _branch("after", {"a2", "n"}, join_type=JoinType.OR),
        ],
    )
    assert ran == {"judge"}, f"stages ran behind a split that matched nothing: {sorted(ran - {'judge'})}"
    statuses = _statuses(result)
    assert {statuses[ref] for ref in ("a1", "a2", "n", "after")} == {"SKIPPED"}, statuses
    assert result.status == WorkflowStatus.SUCCEEDED


def test_a_branch_with_no_condition_runs_when_every_condition_is_false(repository: WorkflowStore, queue: Queue) -> None:
    result, ran = _run(
        repository,
        queue,
        [
            _split({"a1": ACT, "n": NEVER}),
            _branch("a1", {"judge"}),
            _branch("n", {"judge"}),
            _branch("fallback", {"judge"}),
        ],
    )
    assert ran == {"judge", "fallback"}
    assert _statuses(result) == {"judge": "SUCCEEDED", "a1": "SKIPPED", "n": "SKIPPED", "fallback": "SUCCEEDED"}
    assert result.status == WorkflowStatus.SUCCEEDED


def test_the_branch_whose_condition_is_true_runs_and_the_other_is_skipped(
    repository: WorkflowStore, queue: Queue
) -> None:
    result, ran = _run(
        repository,
        queue,
        [_split({"a1": ACT, "n": NEVER}, verdict="act"), _branch("a1", {"judge"}), _branch("n", {"judge"})],
    )
    assert ran == {"judge", "a1"}
    assert _statuses(result) == {"judge": "SUCCEEDED", "a1": "SUCCEEDED", "n": "SKIPPED"}
    assert result.status == WorkflowStatus.SUCCEEDED
