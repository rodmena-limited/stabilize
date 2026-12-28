"""Runs a workflow message by message, loses one of them, and sweeps with recovery."""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from stabilize import Orchestrator, StageExecution, TaskExecution, TaskResult, Workflow
from stabilize.queue.messages import CancelRegion, CancelWorkflow, CompleteWorkflow, SignalStage
from stabilize.recovery import recover_on_startup
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.tasks.interface import RetryableTask
from tests.flow_engine import Engine

Act = Callable[[], TaskResult]
PUSHED = ("recovered", "partial", "dead_letter_stale")
SOON = 1.0
WAITS = 3


class Does(RetryableTask):
    """Does what *acts* lists for the stage, one entry for each run. The last entry repeats, the default succeeds."""

    def __init__(self, suffix: str = "") -> None:
        self.acts: dict[str, list[Act]] = {}
        self.suffix = suffix
        self.runs: Counter[str] = Counter()

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=60)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=1)

    def execute(self, stage: StageExecution) -> TaskResult:
        name = stage.ref_id + self.suffix
        self.runs[name] += 1
        acts = self.acts.get(name, [TaskResult.success])
        return acts[min(self.runs[name], len(acts)) - 1]()


class Parent(StageDefinitionBuilder):
    """A stage with one before-stage and one after-stage."""

    @property
    def type(self) -> str:
        return "lost_parent"

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        graph.append(self._child(stage, "before"))

    def after_stages(self, stage: StageExecution, graph: Any) -> None:
        graph.append(self._child(stage, "after"))

    def _child(self, stage: StageExecution, place: str) -> StageExecution:
        child = StageExecution(ref_id=f"{stage.ref_id}<{place}", type="repro", name=place)
        child.tasks = [TaskExecution.create("work", "work", stage_start=True, stage_end=True)]
        return child


register_builder(Parent())


@dataclass
class Flow:
    """A workflow, what its tasks do, what an operator does to it, and how it ends.

    ``steps`` are taken in turn: each once its condition holds, or once nothing else is left to do.
    ``may`` names what a loss may change: a status or a number of runs that depends on which stage is first.
    """

    stages: Callable[[], list[StageExecution]]
    ends: str
    acts: dict[str, list[Act]] = field(default_factory=dict)
    steps: list[tuple[Callable[[Run, Workflow], bool], Callable[[Run, Workflow], None]]] = field(default_factory=list)
    may: dict[str, set[str | int]] = field(default_factory=dict)


def is_request(message: Any) -> bool:
    """Whether *message* asks for something that the store does not hold yet."""
    if isinstance(message, SignalStage):
        return message.signal_row_id is None
    return isinstance(message, (CancelRegion, CancelWorkflow))


class Bench:
    """One engine for all runs of a test. Its tasks do what the flow of the current run says."""

    def __init__(self, store: Any, queue: Any) -> None:
        self.store, self.queue = store, queue
        self.work, self.then = Does(), Does("/then")
        self.runs_begun = 0
        self.engine = Engine(store, queue, {"work": self.work, "then": self.then}, handler_retry_delay_seconds=0.01)
        self.engine.processor.config.retry_delay = timedelta(milliseconds=5)

    def begin(self, flow: Flow) -> str:
        """Clear the queue and the counts, and return an application name that no earlier run has."""
        self.runs_begun += 1
        self.queue.clear()
        for task in (self.work, self.then):
            task.acts, task.runs = flow.acts, Counter()
        return f"lost-{self.runs_begun}"


class Run:
    """One run of a flow. ``lose`` is the number of the delivery that is taken from the queue and not handled."""

    def __init__(self, bench: Bench, flow: Flow, lose: int = 0) -> None:
        self.bench, self.store, self.queue = bench, bench.store, bench.queue
        self.flow, self.lose = flow, lose
        self.application = bench.begin(flow)
        self.seen = self.pushes = self.waits = 0
        self.lost = self.handled = ""
        self.pushed_after: list[str] = []
        self.errors: list[str] = []
        self.workflow = Workflow.create(application=self.application, name="lost", stages=flow.stages())
        self.store.store(self.workflow)
        Orchestrator(self.queue, store=self.store).start(self.workflow)

    @property
    def runs(self) -> Counter[str]:
        return self.bench.work.runs + self.bench.then.runs

    def now(self) -> Workflow:
        return self.store.retrieve(self.workflow.id)

    def _poll(self, original: Callable[[], Any]) -> Any:
        message = original()
        if message is None:
            return None
        self.seen += 1
        self.handled = type(message).__name__
        self.waits = self.waits + 1 if isinstance(message, CompleteWorkflow) else 0
        if self.seen != self.lose or is_request(message):
            return message
        self.lost = type(message).__name__
        self.queue.ack(message)
        return self._poll(original)

    def sweep(self) -> bool:
        """One recovery sweep; whether it pushed a message."""
        results = recover_on_startup(self.store, self.queue, application=self.application)
        pushed = any(result.status in PUSHED for result in results)
        self.pushes += pushed
        if pushed:
            self.pushed_after.append(self.handled)
        return pushed

    def handle_one(self) -> bool:
        try:
            return bool(self.bench.engine.processor.process_one())
        except Exception as error:
            self.errors.append(f"{type(error).__name__}: {error}")
            return True

    def drive(self, at_once: bool = False, always: bool = False, seconds: float = 20.0) -> Run:
        """Handle all messages, and sweep whenever nothing but the wait for the end of the workflow is left to handle.

        Sweep also after the loss when *at_once*, and before every message when *always*.
        """
        original = self.queue.poll_one
        self.queue.poll_one = lambda: self._poll(original)
        try:
            self._drive(at_once, always, time.monotonic() + seconds)
        finally:
            del self.queue.poll_one
        return self

    def _drive(self, at_once: bool, always: bool, deadline: float) -> None:
        steps = list(self.flow.steps)
        while time.monotonic() < deadline and self.pushes <= 3:
            if steps and steps[0][0](self, self.now()):
                steps.pop(0)[1](self, self.now())
            if always:
                self.sweep()
            worked = self.handle_one()
            if self.lost and at_once:
                at_once = False
                self.sweep()
                continue
            if self.waits > WAITS:
                self.waits = 0
                self.sweep()
            if worked:
                continue
            due = self.queue.next_ready_in()
            if due is not None and due < SOON:
                time.sleep(0.002)
            elif not self.sweep():
                if not steps:
                    return
                steps.pop(0)[1](self, self.now())

    def came_to(self) -> dict[str, Any]:
        workflow = self.now()
        found: dict[str, Any] = {
            "workflow": workflow.status.name,
            "canceled by": workflow.canceled_by,
            "reason": workflow.cancellation_reason,
        }
        found |= {stage.ref_id: stage.status.name for stage in workflow.stages}
        found |= {f"runs of {name}": runs for name, runs in self.runs.items()}
        found |= {f"{s.ref_id} keeps": "_pending_jump" for s in workflow.stages if "_pending_jump" in s.context}
        return found


def differences(run: Run, reference: dict[str, Any]) -> list[str]:
    """What *run* came to that the run without a loss did not."""
    found = run.came_to()
    wrong = [
        f"{name} {found.get(name)} not {reference.get(name)}"
        for name in sorted(set(reference) | set(found))
        if found.get(name) != reference.get(name) and found.get(name, 0) not in run.flow.may.get(name, set())
    ]
    if run.pushes > 1:
        wrong.append(f"{run.pushes} sweeps pushed messages")
    return wrong
