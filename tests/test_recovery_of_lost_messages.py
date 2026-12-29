"""Whichever one message of a workflow is lost, one recovery sweep brings it to the end it has without the loss."""

from __future__ import annotations

from typing import Any

import pytest

from stabilize import Orchestrator, TaskResult, Workflow
from stabilize.models.stage import JoinType, SplitType
from stabilize.queue.messages import CancelRegion
from tests.flow_engine import stage
from tests.lost_messages import Bench, Flow, Run, differences


def _status(workflow: Workflow, ref: str) -> str:
    return next((s.status.name for s in workflow.stages if s.ref_id == ref), "")


def _pause(run: Run, workflow: Workflow) -> None:
    run.store.pause(workflow.id, "operator")


def _unpause(run: Run, workflow: Workflow) -> None:
    Orchestrator(run.queue, store=run.store).unpause(workflow)


def _cancel(run: Run, workflow: Workflow) -> None:
    Orchestrator(run.queue, store=run.store).cancel(workflow, "operator", "no longer needed")


def _cancel_region(run: Run, workflow: Workflow) -> None:
    run.queue.push(CancelRegion(execution_type=workflow.type.value, execution_id=workflow.id, region="r"))


FLOWS = {
    "a_jump_back": Flow(
        stages=lambda: [stage("a", "work"), stage("b", ["work", "then"], {"a"}), stage("c", "work", {"b"})],
        acts={"b": [lambda: TaskResult.jump_to("a", context={"lap": 1}, outputs={"seen": 1}), TaskResult.success]},
        ends="SUCCEEDED",
    ),
    "a_jump_forward": Flow(
        stages=lambda: [stage("a", "work"), stage("b", "work", {"a"}), stage("c", "work", {"b"})],
        acts={"a": [lambda: TaskResult.jump_to("c")]},
        ends="SUCCEEDED",
    ),
    "a_pause": Flow(
        stages=lambda: [stage("a", "work"), stage("b", "work", {"a"})],
        acts={"a": [TaskResult.running, TaskResult.running, TaskResult.success]},
        steps=[
            (lambda run, _w: run.runs["a"] == 1, _pause),
            (lambda _run, w: _status(w, "a") == "PAUSED", _unpause),
        ],
        ends="SUCCEEDED",
    ),
    "a_failure_during_a_pause": Flow(
        stages=lambda: [stage("bad", "work"), stage("waits", "work")],
        acts={"bad": [lambda: TaskResult.terminal("meant to fail")], "waits": [TaskResult.suspend]},
        steps=[
            (lambda run, _w: run.runs["bad"] == 1, _pause),
            (lambda _run, w: _status(w, "bad") == "TERMINAL" and _status(w, "waits") == "PAUSED", _unpause),
        ],
        may={"waits": {"CANCELED", "NOT_STARTED"}, "runs of waits": {0, 1}},
        ends="TERMINAL",
    ),
    "a_failure_beside_a_suspended_stage": Flow(
        stages=lambda: [stage("bad", "work"), stage("waits", "work")],
        acts={"bad": [lambda: TaskResult.terminal("meant to fail")], "waits": [TaskResult.suspend]},
        may={"waits": {"CANCELED", "NOT_STARTED"}, "runs of waits": {0, 1}},
        ends="TERMINAL",
    ),
    "a_cancel": Flow(
        stages=lambda: [stage("a", "work"), stage("p", "work", type="lost_parent"), stage("z", "work", {"a", "p"})],
        acts={"a": [TaskResult.suspend], "p<before": [TaskResult.suspend]},
        steps=[
            (lambda _run, w: _status(w, "a") == _status(w, "p<before") == "SUSPENDED", _cancel),
        ],
        may={"p<after": {"CANCELED", "NOT_STARTED"}},
        ends="CANCELED",
    ),
    "a_cancel_of_a_region": Flow(
        stages=lambda: [
            stage("a", "work"),
            stage("x", "work", {"a"}, cancel_region="r"),
            stage("y", "work", {"x"}, cancel_region="r"),
            stage("p", "work", {"a"}, type="lost_parent", cancel_region="r"),
            stage("z", "work", {"a"}),
        ],
        acts={"x": [TaskResult.suspend], "p<before": [TaskResult.suspend]},
        steps=[
            (lambda _run, w: _status(w, "x") == _status(w, "p<before") == "SUSPENDED", _cancel_region),
        ],
        may={"p<after": {"CANCELED", "NOT_STARTED"}, "y": {"CANCELED", "NOT_STARTED"}},
        ends="SUCCEEDED",
    ),
    "a_multi_merge": Flow(
        stages=lambda: [
            stage("a", "work"),
            stage("b", "work"),
            stage("m", "work", {"a", "b"}, join_type=JoinType.MULTI_MERGE),
        ],
        ends="SUCCEEDED",
    ),
    "a_choice_on_completion": Flow(
        stages=lambda: [
            stage("fast", "work", context={"deferredChoiceClaim": "on_complete"}, deferred_choice_group="g"),
            stage("slow", "work", context={"deferredChoiceClaim": "on_complete"}, deferred_choice_group="g"),
        ],
        acts={"fast": [*[TaskResult.running] * 3, TaskResult.success], "slow": [TaskResult.suspend]},
        may={"runs of slow": {0, 1}},
        ends="SUCCEEDED",
    ),
    "a_join_that_too_few_branches_reach": Flow(
        stages=lambda: [
            stage("a", "work"),
            stage("b", "work", split_type=SplitType.OR, split_conditions={"j": "1 == 2", "p": "1 == 1"}),
            stage("j", "work", {"a", "b"}, join_type=JoinType.N_OF_M, join_threshold=2),
            stage("p", "work", {"b"}, type="lost_parent"),
        ],
        may={
            **{ref: {"CANCELED", "NOT_STARTED", "SUCCEEDED", 0} for ref in ("p", "p<before", "p<after")},
            **{f"runs of {ref}": {0, 1} for ref in ("p", "p<before", "p<after")},
        },
        ends="TERMINAL",
    ),
    "parents_and_polls": Flow(
        stages=lambda: [
            stage("a", ["work", "then"]),
            stage("p", "work", {"a"}, type="lost_parent"),
            stage("q", "work", {"a"}),
            stage("z", "work", {"p", "q"}),
        ],
        acts={
            "q": [TaskResult.running, TaskResult.running, TaskResult.success],
            "p<after": [TaskResult.running, TaskResult.success],
        },
        ends="SUCCEEDED",
    ),
}


@pytest.mark.parametrize("name", FLOWS)
def test_a_lost_message_does_not_change_the_end(repository: Any, queue: Any, name: str) -> None:
    flow = FLOWS[name]
    bench = Bench(repository, queue)
    whole = Run(bench, flow).drive()
    reference = whole.came_to()
    assert reference["workflow"] == flow.ends, f"without a loss the workflow is {reference} errors={whole.errors[:3]}"
    assert whole.pushes == 0, "recovery pushed a message for a workflow that had lost none"
    wrong, lost = [], []
    for number in range(1, whole.seen + 1):
        for at_once in (True, False):
            run = Run(bench, flow, lose=number).drive(at_once)
            if not run.lost:
                continue
            lost.append(run.lost)
            found = differences(run, reference)
            if found:
                when = "sweep at once" if at_once else "sweep at the end"
                wrong.append(f"{run.lost} lost, message {number}, {when}: {', '.join(found)} {run.errors[:2]}")
    assert len(lost) >= 10, f"only {lost} were lost"
    assert not wrong, f"{len(wrong)} of {len(lost)} losses change the end\n" + "\n".join(wrong)


def test_a_sweep_before_each_message_pushes_nothing_while_none_is_lost(repository: Any, queue: Any) -> None:
    bench = Bench(repository, queue)
    pushed = {}
    for name, flow in FLOWS.items():
        run = Run(bench, flow).drive(always=True)
        if run.pushes:
            pushed[name] = run.pushed_after
        assert run.seen >= 5, f"{name} handled {run.seen} messages"
    assert not pushed, f"sweeps pushed messages that were still queued, after {pushed}"


def test_a_join_that_must_fail_does_not_keep_recovery_from_the_other_stages(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The start of the join is lost, and so is the task of a stage that has to end before the workflow can."""
    never_starts = {"j": "1 == 2", "slow": "1 == 1"}
    flow = Flow(
        stages=lambda: [
            stage("a", "work"),
            stage("b", "work", split_type=SplitType.OR, split_conditions=never_starts),
            stage("j", "work", {"a", "b"}, join_type=JoinType.N_OF_M, join_threshold=2),
            stage("slow", "work", {"b"}),
        ],
        ends="TERMINAL",
    )
    run = Run(Bench(repository, queue), flow)
    refs = {s.id: s.ref_id for s in run.workflow.stages}
    original, lost, losing = queue.poll_one, [], [("StartStage", "j"), ("RunTask", "slow")]

    def poll_one() -> Any:
        message = original()
        while message is not None:
            name = (type(message).__name__, refs.get(getattr(message, "stage_id", "")))
            if name not in losing or _status(run.now(), "b") != "SUCCEEDED":
                return message
            lost.append(name)
            queue.ack(message)
            message = original()
        return None

    monkeypatch.setattr(queue, "poll_one", poll_one)
    while run.handle_one():
        pass
    assert set(lost) == set(losing), run.came_to()
    losing.clear()
    assert run.sweep(), run.came_to()
    while run.handle_one():
        pass
    assert _status(run.now(), "j") == "TERMINAL", run.came_to()
    assert run.now().status.name == "TERMINAL", run.came_to()
    assert not run.sweep(), run.came_to()
