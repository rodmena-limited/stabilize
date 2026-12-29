"""A loop over a stage that adds instances at run time runs each instance once (#144).

The planner stage adds its instances from Task.execute with Orchestrator.add_multi_instance, and a
later stage jumps back to the stage before the planner. A threaded processor with 8 workers runs
each block on SQLite and on PostgreSQL.

  A        4 passes, 6 instances added per pass: 6 instance executions in each pass, 24 in all
  CONTROL  4 passes over 6 instances built with the workflow: 6 executions in each pass
  B        the stage after the join receives the outputs of the 6 instances of the last pass
  C        the 18 instances of earlier passes are SUCCEEDED rows with no requisites; the join
           requires the planner and the 6 instances of the last pass
  D        2 instances are executing for 3 s when a stage jumps back, which it does once both have
           started: they end SKIPPED, each executed once, the next pass completes and the workflow
           SUCCEEDED with nothing dead-lettered

    python audit/evaluations/probe_loop_dynamic_instances.py
"""

from __future__ import annotations

import logging
import os
import sys
import tempfile
import threading
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from stabilize import (  # noqa: E402
    Orchestrator,
    QueueProcessor,
    StageExecution,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.resilience.bulkheads import TaskBulkheadManager  # noqa: E402
from stabilize.resilience.circuits import WorkflowCircuitFactory  # noqa: E402
from stabilize.resilience.config import BulkheadConfig, HandlerConfig, ResilienceConfig  # noqa: E402
from stabilize.stages.builder import StageDefinitionBuilder, register_builder  # noqa: E402
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder  # noqa: E402
from stabilize.tasks.interface import Task  # noqa: E402

PASSES = 4
PER_PASS = 6
JOIN = "plan_mi_join"
LOCK = threading.Lock()
ENGINE: dict[str, Any] = {}
PASS: dict[str, int] = {}
EXECUTIONS: list[tuple[str, str, int]] = []
ACTIVE: dict[str, int] = {}
ENDED: dict[tuple[str, str], float] = {}
JUMPED_AT: dict[str, float] = {}
RECEIVED: dict[str, list[str]] = {}


class Entry(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success()


class Plan(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        workflow_id = stage.execution.id
        with LOCK:
            number = PASS[workflow_id] = PASS.get(workflow_id, 0) + 1
        seconds = float(stage.context["first_seconds"]) if number == 1 else 0.05
        orchestrator = Orchestrator(ENGINE["queue"], store=ENGINE["store"])
        for _ in range(int(stage.context["per_pass"])):
            orchestrator.add_multi_instance(workflow_id, stage.id, {"added_in": number, "seconds": seconds})
        return TaskResult.success()


class Work(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        workflow_id = stage.execution.id
        with LOCK:
            EXECUTIONS.append((workflow_id, stage.ref_id, PASS.get(workflow_id, 0)))
            ACTIVE[workflow_id] = ACTIVE.get(workflow_id, 0) + 1
        time.sleep(float(stage.context.get("seconds", 0.05)))
        with LOCK:
            ENDED[(workflow_id, stage.ref_id)] = time.monotonic()
            ACTIVE[workflow_id] -= 1
        return TaskResult.success(outputs={f"result_{stage.ref_id}": stage.context.get("added_in", 0)})


class Assess(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        workflow_id = stage.execution.id
        executing_first = int(stage.context.get("executing_first", 0))
        give_up = time.monotonic() + 20
        while time.monotonic() < give_up:
            with LOCK:
                if PASS.get(workflow_id, 0) != 1 or ACTIVE.get(workflow_id, 0) >= executing_first:
                    break
            time.sleep(0.02)
        with LOCK:
            again = PASS.get(workflow_id, 0) < int(stage.context["passes"])
            if again:
                JUMPED_AT[workflow_id] = time.monotonic()
        return TaskResult.jump_to("entry") if again else TaskResult.success()


class Receive(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        with LOCK:
            RECEIVED[stage.execution.id] = sorted(key for key in stage.context if key.startswith("result_"))
        return TaskResult.success()


class WorkBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "probeloop"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("work", "work", stage_start=True, stage_end=True)]


TASKS: dict[str, Any] = {"entry": Entry, "plan": Plan, "work": Work, "assess": Assess, "receive": Receive}


def _open(kind: str, url: str) -> tuple[Any, Any]:
    if kind == "sqlite":
        from stabilize import SqliteQueue, SqliteWorkflowStore

        store = SqliteWorkflowStore(url, create_tables=True)
        queue = SqliteQueue(url, table_name="queue_messages")
        queue._create_table()
    else:
        from stabilize import PostgresQueue, PostgresWorkflowStore

        store, queue = PostgresWorkflowStore(url), PostgresQueue(url, table_name="queue_messages")
    queue.clear()
    return store, queue


def _processor(store: Any, queue: Any) -> tuple[QueueProcessor, TaskBulkheadManager]:
    registry = TaskRegistry()
    for name, impl in TASKS.items():
        registry.register(name, impl)
    rc = ResilienceConfig(
        bulkheads=(("work", BulkheadConfig(max_concurrent=32, max_queue_size=200)),), database_url=None
    )
    manager = TaskBulkheadManager(rc)
    processor = QueueProcessor(
        queue,
        store=store,
        task_registry=registry,
        bulkhead_manager=manager,
        circuit_factory=WorkflowCircuitFactory(rc),
        handler_config=HandlerConfig(task_backoff_min_delay_ms=100, task_backoff_max_delay_ms=100),
    )
    processor.config.max_workers = 8
    processor.config.poll_frequency_ms = 5
    processor.config.retry_delay = timedelta(milliseconds=50)
    return processor, manager


def _stage(ref: str, impl: str, context: dict[str, Any] | None = None, needs: set[str] | None = None) -> Any:
    return StageExecution(
        ref_id=ref,
        type="probe",
        name=ref,
        context=dict(context or {}),
        requisite_stage_ref_ids=set(needs or set()),
        tasks=[TaskExecution.create(ref, impl, stage_start=True, stage_end=True)],
    )


def _stages(per_pass: int, initial: int, passes: int, source: str, first_seconds: float) -> list[StageExecution]:
    plan = _stage("plan", "plan", {"per_pass": per_pass, "first_seconds": first_seconds}, {"entry"})
    built = MultiInstanceBuilder.create_dynamic(parent_stage=plan, instance_type="probeloop", initial_count=initial)
    if source == "assess":
        tail = [_stage("assess", "assess", {"passes": passes}, {JOIN}), _stage("after", "receive", needs={"assess"})]
    else:
        tail = [_stage("side", "assess", {"passes": passes, "executing_first": per_pass}, {"plan"})]
    return [_stage("entry", "entry"), plan, *built, *tail]


def run(store: Any, queue: Any, stages: list[StageExecution], seconds: float = 90.0) -> Workflow:
    ENGINE.update(store=store, queue=queue)
    processor, manager = _processor(store, queue)
    workflow = Workflow.create(application="probe", name="loop", stages=stages)
    store.store(workflow)
    Orchestrator(queue, store=store).start(workflow)
    processor.start()
    try:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline and not store.retrieve(workflow.id).status.is_complete:
            time.sleep(0.05)
        settle = time.monotonic() + 15
        while time.monotonic() < settle and ACTIVE.get(workflow.id, 0) > 0:
            time.sleep(0.05)
        time.sleep(0.5)
    finally:
        processor.stop(wait=True, timeout=10)
        manager.shutdown(wait=False)
    return store.retrieve(workflow.id)


def _per_pass(workflow_id: str, passes: int) -> list[int]:
    with LOCK:
        seen = [number for execution_id, _, number in EXECUTIONS if execution_id == workflow_id]
    return [seen.count(number) for number in range(1, passes + 1)]


def _runs(workflow_id: str) -> dict[str, int]:
    runs: dict[str, int] = {}
    with LOCK:
        for execution_id, ref, _ in EXECUTIONS:
            if execution_id == workflow_id:
                runs[ref] = runs.get(ref, 0) + 1
    return runs


def looped(store: Any, queue: Any, report: Any, kind: str) -> None:
    workflow = run(store, queue, _stages(PER_PASS, 0, PASSES, "assess", 0.05))
    per_pass = _per_pass(workflow.id, PASSES)
    runs = _runs(workflow.id)
    report(
        per_pass == [PER_PASS] * PASSES and workflow.status.name == "SUCCEEDED" and set(runs.values()) == {1},
        f"{kind} A instances of earlier passes do not run again",
        f"instance executions per pass={per_pass}, {sum(per_pass)} in all, at most {max(runs.values(), default=0)} "
        f"of one instance, workflow {workflow.status.name} (want {[PER_PASS] * PASSES}, {PER_PASS * PASSES}, 1)",
    )
    last = [f"plan_instance_{n}" for n in range(PER_PASS * (PASSES - 1) + 1, PER_PASS * PASSES + 1)]
    received = RECEIVED.get(workflow.id, [])
    report(
        received == sorted(f"result_{ref}" for ref in last),
        f"{kind} B the stage after the join receives the last pass only",
        f"it received {len(received)} instance outputs (want the {PER_PASS} of the last pass)",
    )
    stages = {s.ref_id: s for s in workflow.stages}
    earlier = [s for ref, s in stages.items() if ref.startswith("plan_instance_") and ref not in last]
    kept = [s for s in earlier if s.status.name == "SUCCEEDED" and not s.requisite_stage_ref_ids and s.outputs]
    join = stages[JOIN].requisite_stage_ref_ids
    report(
        len(earlier) == len(kept) == PER_PASS * (PASSES - 1) and join == {"plan", *last},
        f"{kind} C the instances of earlier passes are kept and detached",
        f"{len(kept)} of {len(earlier)} earlier instances are SUCCEEDED with outputs and no requisites; "
        f"the join requires {len(join)} stages (want {PER_PASS * (PASSES - 1)}, {PER_PASS + 1})",
    )


def built_with_the_workflow(store: Any, queue: Any, report: Any, kind: str) -> None:
    workflow = run(store, queue, _stages(0, PER_PASS, PASSES, "assess", 0.05))
    per_pass = _per_pass(workflow.id, PASSES)
    report(
        per_pass == [PER_PASS] * PASSES and workflow.status.name == "SUCCEEDED",
        f"{kind} CONTROL instances built with the workflow run once in each pass",
        f"instance executions per pass={per_pass}, workflow {workflow.status.name} (want {[PER_PASS] * PASSES})",
    )


def executing_at_the_jump(store: Any, queue: Any, report: Any, kind: str) -> None:
    workflow = run(store, queue, _stages(2, 0, 2, "side", 3.0), seconds=60.0)
    label = f"{kind} D an instance executing when the loop jumps back is skipped"
    first = ["plan_instance_1", "plan_instance_2"]
    with LOCK:
        jumped = JUMPED_AT.get(workflow.id)
        ended = [ENDED.get((workflow.id, ref)) for ref in first]
    if jumped is None or any(at is None or at <= jumped for at in ended):
        report(False, label, "PROBE INVALID: the first instances were not executing when the jump was issued")
        return
    stages = {s.ref_id: s for s in workflow.stages}
    statuses = [stages[ref].status.name for ref in first]
    runs = _runs(workflow.id)
    dead = sum(workflow.id in str(entry["payload"]) for entry in queue.list_dlq())
    later = sorted(ref for ref in runs if ref not in first)
    report(
        statuses == ["SKIPPED", "SKIPPED"]
        and [runs.get(ref) for ref in first] == [1, 1]
        and [runs[ref] for ref in later] == [1, 1]
        and workflow.status.name == "SUCCEEDED"
        and dead == 0,
        label,
        f"they ended {statuses} after {[runs.get(ref) for ref in first]} executions, the next pass ran "
        f"{len(later)} instances, workflow {workflow.status.name}, {dead} dead-lettered "
        "(want SKIPPED, 1 each, 2, SUCCEEDED, 0)",
    )


BLOCKS = [
    ("A instances of earlier passes do not run again", looped),
    ("CONTROL instances built with the workflow run once in each pass", built_with_the_workflow),
    ("D an instance executing when the loop jumps back is skipped", executing_at_the_jump),
]


def _backend_urls() -> Any:
    with tempfile.TemporaryDirectory() as directory:
        yield "sqlite", lambda: f"sqlite:///{directory}/probe-{time.time_ns()}.db"
    from _backends import postgres_dsn

    with postgres_dsn() as dsn:
        yield "postgres", lambda: dsn


def main() -> int:
    os.environ.setdefault("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    register_builder(WorkBuilder())
    failures: list[str] = []

    def report(ok: bool, label: str, detail: str) -> None:
        print(f"[{'PASS' if ok else 'FAIL'}] {label}: {detail}", flush=True)
        if not ok:
            failures.append(label)

    for kind, url in _backend_urls():
        for label, block in BLOCKS:
            store, queue = _open(kind, url())
            try:
                block(store, queue, report, kind)
            except Exception as error:
                report(False, f"{kind} {label}", f"{type(error).__name__}: {error}")
            finally:
                queue.clear()
                queue.close()
                store.close()
    if failures:
        print(f"VERDICT: FAIL — {', '.join(failures)}")
        return 1
    print("VERDICT: PASS — a loop runs each instance added at run time once and keeps the earlier ones detached")
    return 0


if __name__ == "__main__":
    sys.exit(main())
