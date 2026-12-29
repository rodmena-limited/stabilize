"""Recovery beside a pause, a jump without a record, a second sweep, and a stage that has moved on."""

from __future__ import annotations

import logging
import threading
import time
from datetime import timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, TaskResult, Workflow
from stabilize.models.stage import JoinType
from stabilize.queue.messages import CancelRegion, JumpToStage, SignalStage, StartWorkflow, get_message_type_name
from stabilize.recovery import WorkflowRecovery, recover_on_startup
from stabilize.recovery_plan import plan_running_workflow
from tests.flow_engine import by_ref, show, stage
from tests.lost_messages import SOON, Bench, Flow, Run

LOOP = Flow(
    stages=lambda: [stage("a", "work"), stage("b", ["work", "then"], {"a"})],
    acts={"b": [lambda: TaskResult.jump_to("a", context={"lap": 1}), TaskResult.success]},
    ends="SUCCEEDED",
)


def _handle_until(run: Run, name: str) -> Any:
    """Handle messages up to the first *name*, and return that one, taken from the queue and not handled."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        message = run.queue.poll_one()
        if message is None:
            time.sleep(0.002)
            continue
        if get_message_type_name(message) == name:
            run.queue.ack(message)
            return message
        run.bench.engine.processor._handle_message(message)
        run.queue.ack(message)
    raise AssertionError(f"no {name} was queued: {show(run.now())}")


def _drain(run: Run) -> Workflow:
    """Handle the messages that are due within a second, without a sweep."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if run.handle_one():
            continue
        due = run.queue.next_ready_in()
        if due is None or due > SOON:
            break
        time.sleep(0.002)
    return run.now()


def test_a_workflow_that_is_paused_again_stays_paused(repository: Any, queue: Any) -> None:
    flow = Flow(
        stages=lambda: [stage("a", "work")], acts={"a": [TaskResult.running, TaskResult.success]}, ends="SUCCEEDED"
    )
    run = Run(Bench(repository, queue), flow)
    orchestrator = Orchestrator(queue, store=repository)
    while not run.runs["a"]:
        run.handle_one()
    repository.pause(run.workflow.id, "operator")
    assert by_ref(_drain(run), "a").status.name == "PAUSED"
    orchestrator.unpause(run.now())
    repository.pause(run.workflow.id, "operator")
    paused = _drain(run)
    assert paused.status.name == "PAUSED", f"the second pause was undone: {show(paused)}"
    assert run.runs["a"] == 1
    orchestrator.unpause(paused)
    ended = _drain(run)
    assert (ended.status.name, run.runs["a"]) == ("SUCCEEDED", 2), show(ended)


def test_recovery_leaves_a_paused_workflow_alone(repository: Any, queue: Any) -> None:
    flow = Flow(
        stages=lambda: [stage("a", "work")], acts={"a": [TaskResult.running, TaskResult.success]}, ends="SUCCEEDED"
    )
    run = Run(Bench(repository, queue), flow)
    while not run.runs["a"]:
        run.handle_one()
    repository.pause(run.workflow.id, "operator")
    _drain(run)
    assert not run.sweep()
    assert queue.size() == 0, "recovery queued a message for a workflow that an operator paused"
    repository.cancel(run.workflow.id, "operator", "no longer needed")
    assert run.sweep(), "recovery left a canceled workflow paused"
    ended = _drain(run)
    assert ended.status.name == "CANCELED", show(ended)
    assert (ended.canceled_by, ended.cancellation_reason) == ("operator", "no longer needed")


def test_a_stored_signal_is_delivered_while_a_wake_is_queued(repository: Any, queue: Any) -> None:
    flow = Flow(
        stages=lambda: [stage("s", "work")],
        acts={"s": [lambda: TaskResult.suspend(wake_after=timedelta(hours=1)), TaskResult.success]},
        ends="SUCCEEDED",
    )
    run = Run(Bench(repository, queue), flow)
    assert by_ref(_drain(run), "s").status.name == "SUSPENDED"
    assert not run.sweep(), "recovery pushed a message for a stage that waits for its wake"
    with repository.transaction(queue) as txn:
        txn.buffer_signal(run.workflow.id, "s", "go", {"n": 1})
    assert run.sweep(), "recovery left a stored signal undelivered while a wake was queued"
    assert not run.sweep(), "recovery pushed the same signal twice"
    ended = _drain(run)
    assert (ended.status.name, run.runs["s"]) == ("SUCCEEDED", 2), show(ended)


def test_a_queued_continuation_of_a_parent_starts_its_task_once(repository: Any, queue: Any) -> None:
    flow = Flow(stages=lambda: [stage("p", "work", type="lost_parent")], ends="SUCCEEDED")
    run = Run(Bench(repository, queue), flow)
    while [s.status.name for s in run.now().stages if s.ref_id == "p<before"] != ["SUCCEEDED"]:
        assert run.handle_one(), show(run.now())
    assert queue.size() == 1
    assert not run.sweep(), "recovery started the task of a parent whose continuation was queued"
    message = queue.poll_one()
    assert get_message_type_name(message) == "ContinueParentStage"
    queue.ack(message)
    assert run.sweep(), "recovery did not start the task of the parent"
    ended = _drain(run)
    assert (ended.status.name, run.runs["p"]) == ("SUCCEEDED", 1), show(ended)


def test_a_lost_jump_without_a_record_is_logged_and_not_guessed(
    repository: Any, queue: Any, caplog: pytest.LogCaptureFixture
) -> None:
    run = Run(Bench(repository, queue), LOOP)
    lost = _handle_until(run, "JumpToStage")
    jumping = repository.retrieve_stage(lost.stage_id)
    jumping.context.pop("_pending_jump", None)
    repository.store_stage(jumping)
    _drain(run)
    assert queue.size() == 0
    with caplog.at_level(logging.ERROR, logger="stabilize.recovery"):
        run.sweep()
    assert queue.size() == 0, "recovery went on behind the jump"
    assert [r for r in caplog.records if "waits for the jump of task" in r.getMessage()]
    queue.push(
        JumpToStage(
            execution_type=lost.execution_type,
            execution_id=lost.execution_id,
            stage_id=lost.stage_id,
            target_stage_ref_id="a",
        )
    )
    ended = _drain(run)
    assert ended.status.name == "SUCCEEDED", show(ended)
    assert run.runs == {"a": 2, "b": 2, "b/then": 1}


def test_a_rebuilt_jump_is_applied_once(repository: Any, queue: Any) -> None:
    flow = Flow(
        stages=lambda: [*LOOP.stages(), stage("waits", "work")],
        acts={**LOOP.acts, "waits": [TaskResult.suspend]},
        ends="SUCCEEDED",
    )
    run = Run(Bench(repository, queue), flow)
    _handle_until(run, "JumpToStage")
    _drain(run)
    rebuilt, late = (plan_running_workflow(run.now(), queue, repository) for _ in range(2))
    assert [get_message_type_name(message) for message in rebuilt] == ["JumpToStage"], "the jump was not rebuilt"
    queue.push(rebuilt[0])
    looped = _drain(run)
    assert (looped.status.name, by_ref(looped, "b").status.name) == ("RUNNING", "SUCCEEDED"), show(looped)
    queue.push(late[0])
    after = _drain(run)
    assert run.runs == {"a": 2, "b": 2, "b/then": 1, "waits": 1}, f"a late copy of the jump ran stages: {run.runs}"
    assert by_ref(after, "b").status.name == "SUCCEEDED", show(after)


def test_a_rebuilt_cancel_does_not_end_a_restarted_stage(repository: Any, queue: Any) -> None:
    flow = Flow(
        stages=lambda: [stage("x", "work", cancel_region="r"), stage("other", "work")],
        acts={"x": [TaskResult.suspend, TaskResult.success, TaskResult.suspend], "other": [TaskResult.suspend]},
        ends="SUCCEEDED",
    )
    run = Run(Bench(repository, queue), flow)
    begun = _drain(run)
    x = by_ref(begun, "x")
    kind = begun.type.value
    queue.push(CancelRegion(execution_type=kind, execution_id=begun.id, region="r"))
    _handle_until(run, "CancelStage")
    rebuilt = plan_running_workflow(run.now(), queue, repository)
    assert [get_message_type_name(message) for message in rebuilt] == ["CancelStage"], "the cancel was not rebuilt"
    queue.push(
        SignalStage(execution_type=kind, execution_id=begun.id, stage_id=x.id, signal_name="go", persistent=True)
    )
    assert by_ref(_drain(run), "x").status.name == "SUCCEEDED"
    Orchestrator(queue, store=repository).restart(run.now(), x.id)
    assert by_ref(_drain(run), "x").status.name == "SUSPENDED"
    queue.push(rebuilt[0])
    after = _drain(run)
    assert by_ref(after, "x").status.name == "SUSPENDED", f"a cancel from before the restart ended it: {show(after)}"
    assert not run.sweep(), "the cancel is still on record after the restart"


def test_two_sweeps_start_a_workflow_once(repository: Any, queue: Any, backend: str) -> None:
    if backend == "sqlite":
        pytest.skip("the in-memory database is one connection, which two threads cannot share")
    run = Run(Bench(repository, queue), LOOP)
    _handle_until(run, "StartWorkflow")
    both = threading.Barrier(2)
    lookup = queue.dead_letter_moved_at_ms

    def look_and_meet(*args: Any) -> Any:
        found = lookup(*args)
        both.wait(timeout=5)
        return found

    queue.dead_letter_moved_at_ms = look_and_meet
    results: list[Any] = []
    sweeps = [
        threading.Thread(
            target=lambda: results.extend(recover_on_startup(repository, queue, application=run.application))
        )
        for _ in range(2)
    ]
    try:
        for sweep in sweeps:
            sweep.start()
        for sweep in sweeps:
            sweep.join(timeout=30)
    finally:
        del queue.dead_letter_moved_at_ms
    assert len(results) == 2
    assert queue.size() == 1, f"{queue.size()} StartWorkflow messages were queued by two sweeps"
    assert isinstance(queue.poll_one(), StartWorkflow)
    assert sorted(result.status for result in results) in (["locked", "recovered"], ["recovered", "skipped"])


def test_an_ended_workflow_is_swept_only_within_the_window(repository: Any, queue: Any) -> None:
    flow = Flow(
        stages=lambda: [stage("bad", "work", {"gate"}), stage("gate", "work"), stage("waits", "work")],
        acts={"bad": [lambda: TaskResult.terminal("meant to fail")], "waits": [TaskResult.suspend]},
        ends="TERMINAL",
    )
    run = Run(Bench(repository, queue), flow)
    _handle_until(run, "CancelStage")
    left = _drain(run)
    assert (left.status.name, by_ref(left, "waits").status.name) == ("TERMINAL", "SUSPENDED")
    time.sleep(0.01)
    old = WorkflowRecovery(repository, queue, max_recovery_age_hours=0.0)
    assert not [r for r in old.recover_pending_workflows(application=run.application) if r.status == "recovered"]
    assert run.sweep(), "recovery left a stage open in a workflow that has ended"
    assert by_ref(_drain(run), "waits").status.name == "CANCELED"
    assert not run.sweep()


def test_a_merge_that_has_fired_for_all_its_branches_is_left_alone(repository: Any, queue: Any) -> None:
    flow = Flow(
        stages=lambda: [
            stage("a", "work"),
            stage("b", "work"),
            stage("m", "work", {"a", "b"}, join_type=JoinType.MULTI_MERGE),
            stage("waits", "work", {"m"}),
        ],
        acts={"waits": [lambda: TaskResult.suspend(wake_after=timedelta(hours=1))]},
        ends="SUCCEEDED",
    )
    run = Run(Bench(repository, queue), flow)
    waiting = _drain(run)
    assert (run.runs["m"], by_ref(waiting, "waits").status.name) == (2, "SUSPENDED"), show(waiting)
    assert not run.sweep(), "recovery pushed a message for a workflow that waits for a wake"
