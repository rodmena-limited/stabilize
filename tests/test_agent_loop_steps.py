"""The stored steps of an agent loop: where another run goes on, and when a run has to stop."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from stabilize import SqliteQueue, SqliteWorkflowStore, StageExecution, Task, TaskResult, Workflow
from stabilize.errors.delivery import DeliveryPostponedError
from stabilize.llm import AgentLoopTask, ChatResponse, ToolRegistry, tool
from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.loop_steps import AGENT_LOOP_KEY, LoopSteps, bind_loop_steps, clear_loop
from tests.flow_engine import stage


class WorkerLost(BaseException):
    pass


class Model:
    """Asks for the tool calls of its script in turn, then answers with what the tools returned."""

    model = "scripted"

    def __init__(self, turns: list[list[str]]) -> None:
        self.turns = turns
        self.asked = 0

    def chat(self, messages: list[Any], tools: Any = None, temperature: Any = None, **options: Any) -> ChatResponse:
        self.asked += 1
        turn = sum(1 for m in messages if m.role == "assistant")
        if turn < len(self.turns):
            calls = [
                {"id": f"c{turn}{n}", "function": {"name": "act", "arguments": {"item": item}}}
                for n, item in enumerate(self.turns[turn])
            ]
            return ChatResponse(content="", tool_calls=calls)
        return ChatResponse(content=" ".join(m.content for m in messages if m.role == "tool"))


class Loop:
    """One stored agent task, its tool calls, and a worker that can be lost before any of its steps."""

    def __init__(self, repository: Any, queue: Any, turns: list[list[str]], task: Task | None = None) -> None:
        self.repository, self.queue = repository, queue
        self.calls: list[str] = []
        self.before: Callable[[str], None] = lambda _item: None
        self.model = Model(turns)

        @tool
        def act(item: str) -> str:
            self.before(item)
            self.calls.append(item)
            return item.upper()

        self.tools = ToolRegistry().add(act)
        self.task = task or AgentLoopTask(self.model, self.tools)  # type: ignore[arg-type]
        self.stage = stage("a", "agent", context={"prompt": "go"})
        self.workflow = Workflow.create(application="t", name="w", stages=[self.stage])
        self.workflow.status = self.stage.status = self.stage.tasks[0].status = S.RUNNING
        repository.store(self.workflow)

    def stored(self) -> StageExecution:
        found: StageExecution = self.repository.retrieve_stage(self.stage.id)
        return found

    def run(self, save: Callable[[Callable[[], None], str], None] = lambda write, _what: write()) -> TaskResult:
        loaded = self.stored()
        steps = LoopSteps(self.repository, self.queue, loaded, loaded.tasks[0], save)
        with bind_loop_steps(steps):
            return self.task.execute(loaded)

    def change(self, change: Callable[[StageExecution], None]) -> None:
        loaded = self.stored()
        change(loaded)
        with self.repository.transaction(self.queue) as txn:
            txn.store_stage(loaded)


def _lose_at(item: str) -> Callable[[str], None]:
    def lost(called: str) -> None:
        if called == item:
            raise WorkerLost

    return lost


@pytest.mark.parametrize("lost_at", ["a", "b", "c", "d"])
def test_the_next_run_repeats_the_interrupted_call_and_no_earlier_one(
    repository: Any, queue: Any, lost_at: str
) -> None:
    loop = Loop(repository, queue, [["a", "b"], ["c"], ["d"]])
    loop.before = _lose_at(lost_at)
    with pytest.raises(WorkerLost):
        loop.run()
    loop.before = lambda _item: None
    result = loop.run()
    assert loop.calls == ["a", "b", "c", "d"]
    assert result.status == S.SUCCEEDED and result.outputs["answer"] == "A B C D"
    assert [i["result"] for i in result.outputs["tool_invocations"]] == ["A", "B", "C", "D"]
    assert result.outputs["iterations"] == 4 and loop.model.asked == 4


def test_the_iterations_of_all_runs_count_together(repository: Any, queue: Any) -> None:
    loop = Loop(repository, queue, [["a"], ["b"], ["c"], ["d"]])
    loop.change(lambda s: s.context.update({"max_iterations": 3}))
    loop.before = _lose_at("c")
    with pytest.raises(WorkerLost):
        loop.run()
    loop.before = lambda _item: None
    result = loop.run()
    assert result.status == S.FAILED_CONTINUE and result.outputs["iterations"] == 3
    assert loop.calls == ["a", "b", "c"]


def _cancel_workflow(loop: Loop) -> None:
    loop.repository.cancel(loop.workflow.id, "test", "no longer wanted")


def _end_task(loop: Loop) -> None:
    def ended(s: StageExecution) -> None:
        s.tasks[0].status = S.CANCELED

    loop.change(ended)


def _new_generation(loop: Loop) -> None:
    def again(s: StageExecution) -> None:
        s.tasks[0].generation += 1

    loop.change(again)


@pytest.mark.parametrize("change", [_cancel_workflow, _end_task, _new_generation])
def test_a_loop_whose_task_has_ended_makes_no_further_call(repository: Any, queue: Any, change: Any) -> None:
    loop = Loop(repository, queue, [["a", "b"], ["c"]])
    loop.before = lambda item: change(loop) if item == "a" else None
    with pytest.raises(DeliveryPostponedError):
        loop.run()
    assert loop.calls == ["a"]


def test_of_two_runs_the_one_that_is_behind_stops(repository: Any, queue: Any) -> None:
    loop = Loop(repository, queue, [["a"], ["b"], ["c"]])
    other: list[TaskResult] = []

    def overtaken(item: str) -> None:
        if item == "b" and not other:
            loop.before = lambda _item: None
            other.append(loop.run())

    loop.before = overtaken
    with pytest.raises(DeliveryPostponedError):
        loop.run()
    assert other[0].status == S.SUCCEEDED
    assert loop.calls == ["a", "b", "c", "b"]


def test_a_loop_of_an_earlier_generation_is_not_continued(repository: Any, queue: Any) -> None:
    loop = Loop(repository, queue, [["a"], ["b"]])
    loop.before = _lose_at("b")
    with pytest.raises(WorkerLost):
        loop.run()
    loop.before = lambda _item: None
    _new_generation(loop)
    assert loop.run().status == S.SUCCEEDED
    assert loop.calls == ["a", "a", "b"]


class TwoLoops(AgentLoopTask):
    """Two agents in one task: the second works on what the first answered."""

    second: Any = None

    def execute(self, s: StageExecution) -> TaskResult:
        first = super().execute(s)
        first.outputs["seen"] = True
        then = self.second.execute(stage("b", "agent", context={"prompt": first.outputs["answer"]}))
        return TaskResult.success(outputs={"first": first.outputs["answer"], "second": then.outputs["answer"]})


def test_the_first_of_two_loops_in_a_task_is_not_run_again(repository: Any, queue: Any) -> None:
    loop = Loop(repository, queue, [["a"]])
    task = TwoLoops(loop.model, loop.tools)  # type: ignore[arg-type]
    second = Model([["x"], ["y"]])
    task.second = AgentLoopTask(second, loop.tools)  # type: ignore[arg-type]
    loop.task = task
    loop.before = _lose_at("y")
    with pytest.raises(WorkerLost):
        loop.run()
    loop.before = lambda _item: None
    result = loop.run()
    assert loop.calls == ["a", "x", "y"]
    assert result.outputs == {"first": "A", "second": "X Y"}
    assert loop.model.asked == 2


def test_a_loop_inside_a_tool_leaves_the_steps_of_the_outer_one(repository: Any, queue: Any) -> None:
    loop = Loop(repository, queue, [["a", "ask"], ["b"]])
    inner: list[str] = []

    @tool
    def think(item: str) -> str:
        inner.append(item)
        return item

    def ask(item: str) -> None:
        if item == "ask":
            script = Model([["i"]])
            script_tools = ToolRegistry().add(think)
            script_tools._tools["act"] = script_tools._tools.pop("think")
            AgentLoopTask(script, script_tools).execute(stage("in", "agent", context={"prompt": "inner"}))  # type: ignore[arg-type]
        if item == "b":
            raise WorkerLost

    loop.before = ask
    with pytest.raises(WorkerLost):
        loop.run()
    loop.before = lambda _item: None
    assert loop.run().outputs["answer"] == "A ASK B"
    assert loop.calls == ["a", "ask", "b"] and inner == ["i"]


def test_loops_that_run_side_by_side_are_not_stored(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'loops.db'}"
    queue = SqliteQueue(url)
    queue._create_table()
    loop = Loop(SqliteWorkflowStore(url, create_tables=True), queue, [["a"], ["b"]])
    both_began = threading.Barrier(2, timeout=30)
    loop.before = lambda item: None if item in "bd" else both_began.wait() and None

    class Both(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            def one(turns: list[list[str]]) -> TaskResult:
                return AgentLoopTask(Model(turns), loop.tools).execute(s)  # type: ignore[arg-type]

            async def both() -> Any:
                return await asyncio.gather(
                    asyncio.to_thread(one, [["a"], ["b"]]), asyncio.to_thread(one, [["c"], ["d"]])
                )

            answers = [r.outputs["answer"] for r in asyncio.run(both())]
            return TaskResult.success(outputs={"answers": answers})

    loop.task = Both()
    assert loop.run().outputs["answers"] == ["A B", "C D"]
    assert "state" not in (loop.stored().context.get(AGENT_LOOP_KEY) or {})


def test_a_step_that_the_store_refuses_ends_the_storing_and_not_the_loop(repository: Any, queue: Any) -> None:
    loop = Loop(repository, queue, [["a"], ["b"]])

    def refused(_write: Callable[[], None], _what: str) -> None:
        raise ValueError("not a value that can be stored")

    assert loop.run(refused).outputs["answer"] == "A B"
    assert AGENT_LOOP_KEY not in loop.stored().context


def test_a_loop_outside_a_processor_stores_nothing(repository: Any, queue: Any) -> None:
    loop = Loop(repository, queue, [["a"]])
    assert loop.task.execute(loop.stored()).outputs["answer"] == "A"
    assert AGENT_LOOP_KEY not in loop.stored().context


def test_the_steps_are_forgotten_with_the_task_they_belong_to(repository: Any, queue: Any) -> None:
    loop = Loop(repository, queue, [["a"]])
    loop.run()
    left = loop.stored()
    assert AGENT_LOOP_KEY in left.context
    clear_loop(left, "another task")
    assert AGENT_LOOP_KEY in left.context
    clear_loop(left, left.tasks[0].id)
    assert AGENT_LOOP_KEY not in left.context
