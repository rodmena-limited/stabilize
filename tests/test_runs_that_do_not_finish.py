"""The outputs of a finished run stay readable when a later run of the stage does not come to its own end."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.handlers.start_stage import StartStageHandler
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelRegion, RestartStage
from stabilize.tasks.interface import RetryableTask
from tests.flow_engine import Engine, by_ref, show, stage

ENDED = {S.CANCELED, S.STOPPED, S.SKIPPED}


class Until(RetryableTask):
    """Runs until *holds* is true of the stored workflow, and passes that workflow to *then*."""

    def __init__(self, store: Any, holds: Callable[[Workflow], bool], then: Any = None) -> None:
        self.store, self.holds, self.then = store, holds, then

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=20)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)

    def execute(self, s: StageExecution) -> TaskResult:
        workflow = self.store.retrieve(s.execution.id)
        if not self.holds(workflow):
            return TaskResult.running()
        if self.then is not None:
            self.then(workflow)
        return TaskResult.success()


class LaterRun(Until):
    """Succeeds in its first run. A later run stops the branch, or goes on until its region is canceled."""

    def __init__(self, store: Any, queue: Any, ends: S) -> None:
        super().__init__(store, lambda _: False)
        self.queue, self.ends, self.runs = queue, ends, 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        if self.runs == 1:
            return TaskResult.success(outputs={"from_x": "first"})
        if self.ends == S.STOPPED:
            return TaskResult.terminal("no")
        if self.runs == 2:
            self.queue.push(CancelRegion(execution_type="PIPELINE", execution_id=s.execution.id, region="r"))
        return TaskResult.running()


class Reads(Task):
    def __init__(self) -> None:
        self.read: dict[str, Any] | None = None

    def execute(self, s: StageExecution) -> TaskResult:
        self.read = {key: value for key, value in s.context.items() if key.startswith("from_")}
        return TaskResult.success()


@pytest.mark.parametrize(
    ("again", "ends"),
    [("restart", S.CANCELED), ("restart", S.STOPPED), ("restart", S.SKIPPED), ("firing", S.SKIPPED)],
    ids=["restart-CANCELED", "restart-STOPPED", "restart-SKIPPED", "firing-SKIPPED"],
)
def test_a_later_run_that_does_not_finish_leaves_the_outputs_of_the_finished_one(
    file_repository: Any, file_queue: Any, again: str, ends: S
) -> None:
    store, queue = file_repository, file_queue
    passed = "ticket" if ends == S.SKIPPED else None

    def ran_once(wf: Workflow) -> bool:
        if again == "restart":
            return by_ref(wf, "mid").status == S.RUNNING
        x = by_ref(wf, "x")
        return x.status != S.RUNNING and x.outputs.get("from_x") == "first"

    def is_due(wf: Workflow) -> bool:
        return ran_once(wf) and (not passed or by_ref(wf, passed).status == S.SUCCEEDED)

    def restart_x(wf: Workflow) -> None:
        queue.push(RestartStage(execution_type="PIPELINE", execution_id=wf.id, stage_id=by_ref(wf, "x").id))

    end, later = Reads(), LaterRun(store, queue, ends)
    registered = {
        "later": later,
        "mid": Until(store, lambda wf: again == "firing" or by_ref(wf, "x").status in ENDED),
        "waits": Until(store, is_due, restart_x if again == "restart" else None),
        "ticket": Until(store, ran_once),
        "end": end,
    }
    engine = Engine(store, queue, registered)
    gate = {"milestone_ref_id": passed, "milestone_status": "RUNNING"} if passed else {}
    needs = {"quick", "late"} if again == "firing" else {"quick"}
    join = {"join_type": JoinType.MULTI_MERGE} if again == "firing" else {}
    x = stage("x", "later", needs, {"failPipeline": False}, cancel_region="r", **gate, **join)
    stages = [stage("quick", "mark"), stage("late", "waits"), x]
    stages += [stage("mid", "mid", {"x"}), stage("end", "end", {"mid"})]
    if passed:
        stages.append(stage("ticket", "ticket"))
    wf = engine.run(stages, timeout=15)
    assert (later.runs > 1) is (ends != S.SKIPPED), show(wf, engine)
    assert by_ref(wf, "x").status == (S.SUCCEEDED if again == "firing" else ends), show(wf, engine)
    assert end.read is not None, show(wf, engine)
    assert end.read.get("from_x") == "first", f"{end.read} {show(wf, engine)}"
    assert not engine.errors, engine.errors


@pytest.mark.parametrize("status", [S.NOT_STARTED, S.CANCELED, S.SUCCEEDED], ids=lambda status: status.name)
@pytest.mark.parametrize("read_as", ["reducer", "expression"])
def test_a_join_that_started_reads_the_last_complete_run_of_each_stage_it_requires(
    repository: Any, queue: Any, read_as: str, status: S
) -> None:
    again = stage("again", "mark", context={"_last_complete_run": {"outputs": {"n": 1}, "readers": ["join"]}})
    again.status = status
    again.outputs = {"n": 2} if status == S.SUCCEEDED else {}
    other = stage("other", "mark")
    other.status, other.outputs = S.SUCCEEDED, {"n": 5}
    enabled = {"stageEnabled": {"type": "expression", "expression": "again.n > 1"}}
    join = stage("join", "mark", {"again", "other"}, enabled, output_reducers={"n": "sum"})
    workflow = Workflow.create(application="decide", name="m", stages=[again, other, join])
    repository.store(workflow)
    handler = StartStageHandler(queue, repository)
    loaded = repository.retrieve(workflow.id)
    stored = by_ref(loaded, "join")
    if read_as == "expression":
        assert handler._should_skip(stored) is (status != S.SUCCEEDED)
        return
    assert handler._hydrated_context(stored)["n"] == (7 if status == S.SUCCEEDED else 6)
