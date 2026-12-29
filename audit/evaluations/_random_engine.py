"""The random workflows of _random_flows.py as stages, tasks and processors of the engine, for probe_random_flows.py."""

from __future__ import annotations

import collections
import random
import time
from collections.abc import Callable
from contextlib import contextmanager
from datetime import timedelta
from typing import Any

from _random_flows import Node

from stabilize import (
    Orchestrator,
    QueueProcessor,
    SqliteQueue,
    StageExecution,
    Task,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.errors import TransientError
from stabilize.events import EventReplayer, SqliteEventStore, configure_event_recorder, reset_event_recorder
from stabilize.events.txn_scope import discard_held
from stabilize.models.stage import JoinType, SplitType
from stabilize.queue.messages import (
    CancelRegion,
    CancelWorkflow,
    CompleteWorkflow,
    RestartStage,
    RunTask,
    SignalStage,
    StartStage,
)
from stabilize.resilience.config import HandlerConfig
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from stabilize.tasks.handles import current_engine
from stabilize.tasks.interface import RetryableTask

HAPPENED: collections.Counter[str] = collections.Counter()
FLOWS: dict[str, dict[str, Node]] = {}
RUNS: dict[str, list[tuple[str, frozenset[str]]]] = collections.defaultdict(list)
NOTES: dict[str, list[tuple[str, list[str]]]] = collections.defaultdict(list)
CALLS: collections.Counter[tuple[str, str, int]] = collections.Counter()
SENT_AGAIN: collections.Counter[str] = collections.Counter()
MANY = 100


class Died(BaseException):
    pass


def status_at_the_end(workflow: Workflow, stage: StageExecution) -> str:
    """The status of a stage when its workflow ended.

    A cancel that comes later moves a stage that never started. The stage counts as canceled all the same when
    another stage of its region had been canceled by then.
    """
    if not _canceled_late(workflow, stage):
        return stage.status.name
    HAPPENED["cancels after the end"] += 1
    region = [one for one in workflow.stages if one.cancel_region and one.cancel_region == stage.cancel_region]
    begun = any(one.status.name == "CANCELED" and not _canceled_late(workflow, one) for one in region)
    HAPPENED["regions half canceled at the end"] += begun
    return "CANCELED" if begun else "NOT_STARTED"


def _canceled_late(workflow: Workflow, stage: StageExecution) -> bool:
    came_late = bool(workflow.end_time and stage.end_time and stage.end_time > workflow.end_time)
    return came_late and stage.status.name == "CANCELED" and stage.start_time is None


class Body(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(hours=6)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=1)

    def execute(self, stage: StageExecution) -> TaskResult:
        flow = stage.execution.id
        node = FLOWS[flow][stage.ref_id]
        lap = int(stage.context.get("lap") or 0)
        CALLS[flow, node.ref, lap] += 1
        called = CALLS[flow, node.ref, lap]
        if node.grows:
            _grow(stage, node.grows, at_most=1 if node.body == "poll" and called % 3 else None)
        if node.body == "poll" and called % 3:
            return TaskResult.running()
        if node.body == "flaky" and called % 2:
            raise TransientError("again", retry_after=0.001)
        if node.body == "signal" and stage.context.get("_signal_name") != "go":
            return TaskResult.suspend()
        RUNS[flow].append((node.ref, frozenset(k[5:] for k in stage.context if k.startswith("from_"))))
        if node.reduces:
            NOTES[flow].append((node.ref, list(stage.context.get("note") or [])))
        if node.body in ("fail", "stop"):
            return TaskResult.terminal("meant to fail")
        if node.jump and lap < node.jump[1]:
            return TaskResult.jump_to(node.jump[0], context={"lap": lap + 1})
        outputs = {f"from_{node.ref}": 1, **({"lap": lap} if lap else {})}
        if node.writes:
            outputs["note"] = node.ref
        if node.body == "continue":
            return TaskResult.failed_continue("meant to go on", outputs=outputs)
        return TaskResult.success(outputs=outputs)


def _grow(stage: StageExecution, grows: tuple[int, int, int], at_most: int | None) -> None:
    """Add the instances that *stage* still lacks, or *at_most* so many of them."""
    engine = current_engine()
    if engine is None:
        raise RuntimeError("the task has no engine to add an instance with")
    initial, added, _limit = grows
    there = int(engine.store.retrieve_stage(stage.id).context["_mi_instance_count"])
    lacking = initial + added - there
    for _ in range(lacking if at_most is None else min(at_most, lacking)):
        Orchestrator(engine.queue, store=engine.store).add_multi_instance(stage.execution.id, stage.id)
        HAPPENED["added instances"] += 1


class Item(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "item"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("body", "body", stage_start=True, stage_end=True)]


class Quiet(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        if stage.type == "child":
            RUNS[stage.execution.id].append((stage.name, frozenset()))
        return TaskResult.success()


class Family(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "family"

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "before")

    def after_stages(self, stage: StageExecution, graph: Any) -> None:
        self._add(stage, graph, "after")

    def _add(self, stage: StageExecution, graph: Any, place: str) -> None:
        for i in range(int(stage.context.get(place) or 0)):
            child = StageExecution(ref_id=f"{stage.ref_id}<{place}{i}", type="child", name=f"{stage.ref_id}.{place}{i}")
            child.tasks = [TaskExecution.create("quiet", "quiet", stage_start=True, stage_end=True)]
            child.cancel_region = stage.cancel_region
            graph.append(child)


def register() -> None:
    register_builder(Family())
    register_builder(Item())


def build(nodes: dict[str, Node]) -> list[StageExecution]:
    stages = []
    for node in nodes.values():
        if node.role:
            continue
        names = ["quiet", "body"] if node.body == "two" else ["body"]
        context: dict[str, Any] = {"before": node.before, "after": node.after}
        if node.body == "stop":
            context["failPipeline"] = False
        if node.disabled:
            context["stageEnabled"] = {"type": "expression", "expression": "1 == 2"}
        if node.group and node.claim == "on_complete":
            context["deferredChoiceClaim"] = "on_complete"
        stage = StageExecution(
            ref_id=node.ref,
            type="family",
            name=node.ref,
            requisite_stage_ref_ids=set(node.needs),
            context=context,
            cancel_region=node.region,
            join_type=JoinType[node.join],
            join_threshold=node.threshold,
            tasks=[
                TaskExecution.create(name, name, stage_start=i == 0, stage_end=i == len(names) - 1)
                for i, name in enumerate(names)
            ],
        )
        if node.split:
            stage.split_type = SplitType.OR
            stage.split_conditions = {s: "1 == 1" if chosen else "1 == 2" for s, chosen in node.split.items()}
        stage.mutex_key, stage.deferred_choice_group = node.mutex, node.group
        if node.reduces:
            stage.output_reducers = {"note": "collect"}
        if node.slot:
            stage.concurrency_key, stage.concurrency_limit = node.slot
        if node.milestone:
            stage.milestone_ref_id, stage.milestone_status = node.milestone
        stages.append(stage)
        if node.grows:
            initial, _added, limit = node.grows
            stages += MultiInstanceBuilder.create_dynamic(stage, "item", initial_count=initial, max_concurrency=limit)
    return stages


def is_request(message: Any) -> bool:
    """Whether the message asks for something that the store does not hold yet, so that only the sender has it."""
    if isinstance(message, SignalStage):
        return message.signal_row_id is None
    return isinstance(message, (CancelRegion, CancelWorkflow, RestartStage))


class ShuffledQueue(SqliteQueue):
    """Holds up to *width* claimed messages, as other workers would, and hands out one of them at random.

    It loses a share of *loses* of the messages, but none that is a request.
    """

    rng = random.Random(0)
    width = 1
    slow = 0.0
    loses = 0.0
    lost: list[str]

    def poll_one(self) -> Any:
        self.held = getattr(self, "held", [])
        if len(self.held) < self.width:
            self.held += super().poll_many(self.width - len(self.held))
        if not self.held:
            return None
        message = self.held.pop(self.rng.randrange(len(self.held)))
        if self.loses and self.rng.random() < self.loses and not is_request(message):
            self.ack(message)
            self.lost.append(type(message).__name__)
            HAPPENED["lost messages"] += 1
            return self.poll_one()
        if self.rng.random() < self.slow:
            time.sleep(1.5 * self.lock_duration.total_seconds())
        HAPPENED["repeated deliveries"] += (message.attempts or 0) > 1
        return message


def mortal(store: Any, rng: random.Random, chance: float) -> None:
    original = store.transaction

    @contextmanager
    def transaction(*args: Any, **kwargs: Any) -> Any:
        if rng.random() < chance:
            raise Died
        with original(*args, **kwargs) as txn:
            yield txn
        if rng.random() < chance:
            raise Died

    store.transaction = transaction


def recorded(url: str, wanted: bool, create: bool) -> Any:
    """Record the events of the engines built from here on beside the workflow, when *wanted*."""
    discard_held()
    reset_event_recorder()
    if not wanted:
        return None
    events = SqliteEventStore(url, create_tables=create)
    configure_event_recorder(events, publish_to_bus=False)
    HAPPENED["with events"] += create
    return events


def replayed(events: Any, workflow: Workflow) -> list[str]:
    """What a replay of the events shows in another status than the store does."""
    state = EventReplayer(events).rebuild_workflow_state(workflow.id)
    shown = {"the workflow": state["status"]}
    stored = {"the workflow": workflow.status.name}
    for stage in workflow.stages:
        shown[stage.ref_id] = state["stages"].get(stage.id, {}).get("status", "NOT_STARTED")
        stored[stage.ref_id] = stage.status.name
    return [f"a replay shows {name} {shown[name]}, not {is_}" for name, is_ in stored.items() if shown[name] != is_]


def waited(flow: str) -> list[str]:
    """Whether the engine went on asking for the end or for a start that nothing was left to bring about."""
    return [f"a start or completion was sent again more than {MANY} times"] if SENT_AGAIN[flow] > MANY else []


def put_away(engine: QueueProcessor, queue: Any, store: Any) -> None:
    """End the task threads of an engine, whose connections keep a deleted database on the disk, and close the rest."""
    engine._handlers[RunTask].bulkhead_manager.shutdown(wait=True, timeout=5.0)
    queue.close()
    store.close()


def processor(store: Any, queue: Any) -> QueueProcessor:
    registry = TaskRegistry()
    registry.register("body", Body)
    registry.register("quiet", Quiet)
    config = HandlerConfig(handler_retry_delay_seconds=0.01, max_stage_wait_retries=400)
    made = QueueProcessor(queue, store=store, task_registry=registry, handler_config=config)
    made.config.retry_delay = timedelta(milliseconds=5)
    return made


def begin(store: Any, queue: Any, nodes: dict[str, Node], label: str, signals: bool = True) -> str:
    try:
        workflow = Workflow.create(application="random", name=label, stages=build(nodes))
    except ValueError:
        for node in nodes.values():
            node.milestone = None
        workflow = Workflow.create(application="random", name=label, stages=build(nodes))
    FLOWS[workflow.id] = nodes
    store.store(workflow)
    for stage in workflow.stages:
        if signals and nodes[stage.ref_id].body == "signal":
            queue.push(go(workflow, stage))
    Orchestrator(queue, store=store).start(workflow)
    return str(workflow.id)


def go(workflow: Workflow, stage: StageExecution) -> SignalStage:
    """The signal that the stage waits for."""
    return SignalStage(
        execution_type=workflow.type.value,
        execution_id=workflow.id,
        stage_id=stage.id,
        signal_name="go",
        persistent=True,
    )


def traced(engine: QueueProcessor, store: Any, flow: str, say: Callable[[str], None], deep: bool) -> None:
    """Report each message *engine* handles and, when *deep*, the stages whose status it changed."""
    handle = engine._handle_message
    names: dict[str, str] = {}
    last: dict[str, str] = {}

    def changes() -> str:
        workflow = store.retrieve(flow)
        now = {s.ref_id: s.status.name for s in workflow.stages} | {"workflow": workflow.status.name}
        moved = " ".join(f"{name}={status}" for name, status in now.items() if last.get(name) != status)
        last.update(now)
        return moved

    def observed(message: Any) -> None:
        stage_id = getattr(message, "stage_id", None)
        if stage_id and stage_id not in names:
            names.update({s.id: s.ref_id for s in store.retrieve(flow).stages})
        ran = len(RUNS[flow])
        text = f"{type(message).__name__} {names.get(stage_id or '', '')}"
        if isinstance(message, (CompleteWorkflow, StartStage)):
            SENT_AGAIN[flow] = max(SENT_AGAIN[flow], getattr(message, "retry_count", 0) or 0)
        for name in ("retry_count", "attempts", "generation"):
            if getattr(message, name, 0):
                text += f" {name}={getattr(message, name)}"
        try:
            handle(message)
        except BaseException as error:
            text += f" !! {type(error).__name__}: {error}"
            raise
        finally:
            text += "".join(f" ran {ref} {sorted(keys)}" for ref, keys in RUNS[flow][ran:])
            say(f"{text} {changes()}" if deep else text)

    engine._handle_message = observed  # type: ignore[method-assign]
