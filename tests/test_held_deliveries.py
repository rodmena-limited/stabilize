"""A second worker holds a message while a jump, a restart or another firing resets stages."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.handlers.cancel_stage import CancelStageHandler
from stabilize.handlers.skip_stage import SkipStageHandler
from stabilize.handlers.start_stage import StartStageHandler
from stabilize.handlers.start_task import StartTaskHandler
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import (
    CancelStage,
    JumpToStage,
    Message,
    RestartStage,
    SkipStage,
    StartStage,
    StartTask,
)
from stabilize.tasks.interface import RetryableTask
from stabilize.tasks.shell import ShellTask
from tests.flow_engine import Engine, by_ref, show, stage


class Held:
    """Keeps back the first message that *handler_class* gets for one stage. release() delivers it again."""

    def __init__(self, monkeypatch: Any, store: Any, queue: Any, handler_class: Any, ref_id: str) -> None:
        self.message: Any = None
        self.queue = queue
        original = handler_class.handle

        def handle(handler: Any, message: Any) -> None:
            if self.message is None and store.retrieve_stage(message.stage_id).ref_id == ref_id:
                self.message = message
                return
            original(handler, message)

        monkeypatch.setattr(handler_class, "handle", handle)

    def release(self) -> None:
        self.queue.push(replace(self.message, message_id=None))


class Again(Task):
    """Releases the held message in its second run."""

    def __init__(self, held: Held) -> None:
        self.held = held
        self.runs = 0

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        if self.runs == 2:
            self.held.release()
        return TaskResult.success(outputs={f"from_{s.ref_id}": self.runs})


class Polls(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(seconds=20)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=5)


class OnceHeld(Polls):
    """Waits until the message is held; then succeeds, or jumps to *target* the first time."""

    def __init__(self, held: Held, target: str | None = None) -> None:
        self.held = held
        self.target = target

    def execute(self, s: StageExecution) -> TaskResult:
        if self.held.message is None:
            return TaskResult.running()
        target, self.target = self.target, None
        return TaskResult.jump_to(target) if target else TaskResult.success()


class Seen(Task):
    def __init__(self) -> None:
        self.read: dict[str, Any] = {}

    def execute(self, s: StageExecution) -> TaskResult:
        self.read = {key: value for key, value in s.context.items() if key.startswith("from_")}
        return TaskResult.success()


def _start_task(stage_id: str, task_id: str, **ids: str) -> StartTask:
    return StartTask(**ids, stage_id=stage_id, task_id=task_id, generation=0)


HELD: dict[str, Callable[..., Any]] = {
    "start": lambda stage_id, _task_id, **ids: StartStage(**ids, stage_id=stage_id),
    "skip": lambda stage_id, _task_id, **ids: SkipStage(**ids, stage_id=stage_id),
    "prune": lambda stage_id, _task_id, **ids: SkipStage(**ids, stage_id=stage_id, pruned=True),
    "cancel": lambda stage_id, _task_id, **ids: CancelStage(**ids, stage_id=stage_id),
    "start_task": _start_task,
}


RESETS = [(held, again) for held in HELD for again in ("jump", "restart") if (held, again) != ("start", "jump")]


HANDLERS: dict[str, Any] = {
    "start": StartStageHandler,
    "skip": SkipStageHandler,
    "prune": SkipStageHandler,
    "cancel": CancelStageHandler,
    "start_task": StartTaskHandler,
}


def _before_a_reset(repository: Any, again: str) -> tuple[Workflow, Message]:
    """A stored workflow whose stage s can be reset, and the message that resets it."""
    wf = Workflow.create(
        application="repro",
        name="repro",
        stages=[stage("x", "mark"), stage("s", "mark", {"x"}), stage("back", "mark", {"x"})],
    )
    wf.status = S.RUNNING
    x, s, back = (by_ref(wf, ref) for ref in ("x", "s", "back"))
    for one, status in ((x, S.SUCCEEDED), (s, S.SUCCEEDED if again == "restart" else S.NOT_STARTED), (back, S.RUNNING)):
        one.status = one.tasks[0].status = status
        one.start_time = 1
    repository.store(wf)
    ids = {"execution_type": wf.type.value, "execution_id": wf.id}
    if again == "jump":
        return wf, JumpToStage(**ids, stage_id=back.id, target_stage_ref_id="x")
    return wf, RestartStage(**ids, stage_id=s.id)


def _old_message(wf: Workflow, held: str) -> Message:
    s = by_ref(wf, "s")
    message: Message = HELD[held](s.id, s.tasks[0].id, execution_type=wf.type.value, execution_id=wf.id)
    return message


def _runs_once_more(engine: Engine, wf: Workflow) -> None:
    after = by_ref(engine.store.retrieve(wf.id), "s")
    assert (after.status, after.tasks[0].status) == (S.NOT_STARTED, S.NOT_STARTED)
    while engine.processor.process_one():
        pass
    assert engine.mark.ran.count("s") == 1, show(engine.store.retrieve(wf.id), engine)


@pytest.mark.parametrize(("held", "again"), RESETS)
def test_a_message_that_a_worker_holds_over_a_reset_has_no_effect(
    repository: Any, queue: Any, monkeypatch: Any, held: str, again: str
) -> None:
    engine = Engine(repository, queue, {})
    wf, reset = _before_a_reset(repository, again)
    queue.push(_old_message(wf, held))
    message = queue.poll_one()
    assert message is not None
    queue.push(reset)
    assert engine.processor.process_one()
    assert by_ref(repository.retrieve(wf.id), "s").tasks[0].generation == 1
    canceled: list[str] = []
    monkeypatch.setattr("stabilize.resilience.cancellation.cancel_task", canceled.append)
    with monkeypatch.context() as second_worker:
        second_worker.setattr(queue, "poll_one", lambda: message)
        assert engine.processor.process_one()
    assert not canceled, "the running task of the new run was canceled"
    _runs_once_more(engine, wf)


@pytest.mark.parametrize(("held", "again"), RESETS)
def test_a_message_whose_stage_is_reset_while_it_is_handled_has_no_effect(
    repository: Any, queue: Any, monkeypatch: Any, held: str, again: str
) -> None:
    engine = Engine(repository, queue, {})
    wf, reset = _before_a_reset(repository, again)
    queue.push(_old_message(wf, held))
    handle = HANDLERS[held].handle

    def reset_first(handler: Any, message: Any) -> None:
        monkeypatch.setattr(HANDLERS[held], "handle", handle)
        queue.push(reset)
        assert engine.processor.process_one()
        assert by_ref(repository.retrieve(wf.id), "s").tasks[0].generation == 1
        handle(handler, message)

    monkeypatch.setattr(HANDLERS[held], "handle", reset_first)
    assert engine.processor.process_one()
    _runs_once_more(engine, wf)


@pytest.mark.parametrize(("generation", "runs"), [(None, 1), (1, 1), (0, 0), (2, 0)])
def test_a_task_start_counts_for_its_own_run(repository: Any, queue: Any, generation: int | None, runs: int) -> None:
    engine = Engine(repository, queue, {})
    one = stage("p", "mark")
    wf = Workflow.create(application="repro", name="repro", stages=[one])
    wf.status = one.status = S.RUNNING
    one.start_time = 1
    one.tasks[0].generation = 1
    repository.store(wf)
    task_id = by_ref(repository.retrieve(wf.id), "p").tasks[0].id
    queue.push(
        StartTask(
            execution_type=wf.type.value, execution_id=wf.id, stage_id=one.id, task_id=task_id, generation=generation
        )
    )
    while engine.processor.process_one():
        pass
    assert len(engine.mark.ran) == runs, show(repository.retrieve(wf.id), engine)


@pytest.mark.parametrize("again", ["jump", "restart"])
def test_a_stage_reads_the_last_outputs_of_an_ancestor_that_runs_again(
    file_repository: Any, file_queue: Any, monkeypatch: Any, again: str
) -> None:
    held, seen = Held(monkeypatch, file_repository, file_queue, StartStageHandler, "end"), Seen()
    registered = {"again": Again(held), "back": OnceHeld(held, "x"), "seen": seen}
    engine = Engine(file_repository, file_queue, registered)
    stages = [
        stage("outside", "mark"),
        stage("a", "mark", {"x"}),
        stage("kept", "mark", {"a", "outside"}),
        stage("end", "seen", {"kept"}),
        stage("x", "again"),
    ]
    if again == "jump":
        stages.append(stage("back", "back", {"a"}))
    wid = engine.start(stages)
    wf = engine.drive(wid, timeout=8)
    if again == "restart":
        file_queue.push(
            RestartStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=by_ref(wf, "x").id),
        )
        wf = engine.drive(wid, timeout=8)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert {"from_outside", "from_a", "from_kept", "from_x"} <= set(seen.read), seen.read
    assert seen.read["from_x"] == 1
    assert "_last_complete_run" not in by_ref(wf, "x").context


@pytest.mark.parametrize("again", ["jump", "restart"])
def test_a_stage_behind_one_that_is_being_skipped_reads_the_last_outputs_of_an_ancestor_that_runs_again(
    file_repository: Any, file_queue: Any, monkeypatch: Any, again: str
) -> None:
    held, seen = Held(monkeypatch, file_repository, file_queue, SkipStageHandler, "off"), Seen()
    registered = {"again": Again(held), "back": OnceHeld(held, "x"), "seen": seen}
    engine = Engine(file_repository, file_queue, registered)
    stages = [
        stage("outside", "mark"),
        stage("x", "again", {"outside"}),
        stage("off", "mark", {"x", "outside"}, {"stageEnabled": False}),
        stage("end", "seen", {"off"}),
    ]
    if again == "jump":
        stages.append(stage("back", "back", {"x"}))
    wid = engine.start(stages)
    wf = engine.drive(wid, timeout=8)
    if again == "restart":
        file_queue.push(
            RestartStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=by_ref(wf, "x").id),
        )
        wf = engine.drive(wid, timeout=8)
    assert (wf.status, by_ref(wf, "off").status) == (S.SUCCEEDED, S.SKIPPED), show(wf, engine)
    assert seen.read.get("from_x") == 1, seen.read
    assert "from_outside" in seen.read


@pytest.mark.parametrize("again", ["jump", "restart"])
def test_a_claimed_stage_is_planned_with_the_last_outputs_of_an_ancestor_that_runs_again(
    file_repository: Any, file_queue: Any, monkeypatch: Any, again: str
) -> None:
    lost, seen = SimpleNamespace(message=None), Seen()
    laps: list[str] = []
    read = file_repository.get_merged_ancestor_outputs

    class X(Polls):
        def execute(self, s: StageExecution) -> TaskResult:
            if lost.message is None:
                return TaskResult.success(outputs={"from_x": 1})
            laps.append("again")
            return TaskResult.success(outputs={"from_x": 2}) if seen.read else TaskResult.running()

    def unreachable(execution_id: str, ref_id: str) -> Any:
        if ref_id != "kept" or laps:
            return read(execution_id, ref_id)
        if lost.message is None and again == "restart":
            x = by_ref(file_repository.retrieve(execution_id), "x")
            file_queue.push(RestartStage(execution_type="PIPELINE", execution_id=execution_id, stage_id=x.id))
        lost.message = "the first start of kept"
        raise ConnectionError("the store went away")

    monkeypatch.setattr(file_repository, "get_merged_ancestor_outputs", unreachable)
    engine = Engine(file_repository, file_queue, {"x": X(), "seen": seen, "back": OnceHeld(lost, "x")})
    stages = [stage("outside", "mark"), stage("x", "x"), stage("kept", "seen", {"x", "outside"})]
    if again == "jump":
        stages.append(stage("back", "back", {"x"}))
    wf = engine.run(stages, timeout=10)
    assert laps, show(wf, engine)
    assert seen.read == {"from_outside": 1, "from_x": 1}, show(wf, engine)
    assert wf.status == S.SUCCEEDED, show(wf, engine)


def test_a_stage_starts_beside_a_shell_command_that_is_being_retried(
    file_repository: Any, file_queue: Any, tmp_path: Any
) -> None:
    ready = tmp_path / "ready"

    def last_attempt(execution: Any) -> Any:
        return by_ref(file_repository.retrieve(execution.id), "command").context.get("_last_outputs")

    class AfterAnAttempt(Polls):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.success() if last_attempt(s.execution) else TaskResult.running()

    class Opens(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            ready.touch()
            return TaskResult.success()

    engine = Engine(file_repository, file_queue, {"shell": ShellTask(), "after": AfterAnAttempt(), "opens": Opens()})
    command = {"command": f"test -e {ready}", "restart_on_failure": True}
    first = stage("first", "opens", {"command", "quick"}, join_type=JoinType.DISCRIMINATOR)
    wf = engine.run([stage("command", "shell", context=command), stage("quick", "after"), first], timeout=20, idle=15)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert not engine.errors
    assert by_ref(wf, "command").context["_last_outputs"]["returncode"] == 1


def test_a_pass_of_a_loop_does_not_read_a_branch_of_the_pass_before_that_has_not_finished(
    file_repository: Any, file_queue: Any
) -> None:
    passes: list[dict[str, Any]] = []

    class Slow(Polls):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.running() if len(passes) == 1 else TaskResult.success(outputs={"from_slow": 1})

    class Back(Polls):
        def execute(self, s: StageExecution) -> TaskResult:
            stages = file_repository.retrieve(s.execution.id).stages
            if not passes and not all(o.status.is_complete for o in stages if o.ref_id == "slow"):
                return TaskResult.running()
            passes.append(dict(s.context))
            return TaskResult.jump_to("x") if len(passes) == 1 else TaskResult.success()

    engine = Engine(file_repository, file_queue, {"slow": Slow(), "back": Back()})
    stages = [
        stage("x", "mark"),
        stage("fast", "mark", {"x"}),
        stage("slow", "slow", {"x"}),
        stage("join", "mark", {"fast", "slow"}, join_type=JoinType.DISCRIMINATOR),
        stage("back", "back", {"join"}),
    ]
    wf = engine.run(stages, timeout=10)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert len(passes) == 2, show(wf, engine)
    assert "from_fast" in passes[1] and "from_slow" not in passes[1], passes[1]


@pytest.mark.parametrize("early", [S.SUCCEEDED, S.RUNNING], ids=lambda status: status.name)
def test_a_stage_whose_task_ran_before_the_stage_started_runs_all_its_tasks(
    repository: Any, queue: Any, early: S
) -> None:
    engine = Engine(repository, queue, {})
    wf = Workflow.create(application="repro", name="repro", stages=[stage("x", "mark"), stage("s", "mark", {"x"})])
    wf.status = S.RUNNING
    x, s = by_ref(wf, "x"), by_ref(wf, "s")
    x.status = x.tasks[0].status = S.SUCCEEDED
    s.tasks[0].status = early
    s.outputs = {"early": True}
    repository.store(wf)
    queue.push(StartStage(execution_type=wf.type.value, execution_id=wf.id, stage_id=s.id))
    ended = engine.drive(wf.id, timeout=5)
    assert (ended.status, engine.mark.ran) == (S.SUCCEEDED, ["s"]), show(ended, engine)
    after = by_ref(ended, "s")
    assert (after.status, after.tasks[0].generation) == (S.SUCCEEDED, 1), show(ended, engine)
    assert after.outputs == {"from_s": 1}
