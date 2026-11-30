"""Dynamic multi-instance (WCP-15), driven through the engine on a SQLite file.

  A  create_dynamic(initial_count=0) returns a join that requires the parent
  B  an instance added while the parent is RUNNING completes before the parent does
  C  the stage after the join stays NOT_STARTED while an added instance runs, and runs once it completes
  D  an add that arrives after the parent completed is recorded on the parent
  E  Orchestrator.add_multi_instance stores the instance before it returns, and raises for a late add
  F  CONTROL: an instance built with the workflow starts only after the parent completes
  G  a workflow that holds no join completes when the parent finishes after its added instance

    python audit/evaluations/probe_dynamic_instances_join.py
"""

from __future__ import annotations

import logging
import sys
import tempfile
import time
from datetime import timedelta
from typing import Any

logging.basicConfig(level=logging.CRITICAL)

from stabilize import (  # noqa: E402
    Orchestrator,
    QueueProcessor,
    SqliteQueue,
    SqliteWorkflowStore,
    StageExecution,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.models.status import WorkflowStatus  # noqa: E402
from stabilize.queue.messages import AddMultiInstance  # noqa: E402
from stabilize.resilience.config import HandlerConfig  # noqa: E402
from stabilize.stages.builder import StageDefinitionBuilder, register_builder  # noqa: E402
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder  # noqa: E402
from stabilize.tasks.interface import RetryableTask, Task  # noqa: E402

RELEASED: set[tuple[str, str]] = set()
RUNS: dict[tuple[str, str], int] = {}
JOIN = "mi_mi_join"


class Hold(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=100)

    def execute(self, stage: StageExecution) -> TaskResult:
        if (stage.execution.id, stage.ref_id) in RELEASED:
            return TaskResult.success()
        return TaskResult.running()


class Mark(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        key = (stage.execution.id, stage.ref_id)
        RUNS[key] = RUNS.get(key, 0) + 1
        return TaskResult.success()


class _WorkBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "probework"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("mark", "mark", stage_start=True, stage_end=True)]


class _GatedBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "probegated"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("hold", "hold", stage_start=True, stage_end=True)]


register_builder(_WorkBuilder())
register_builder(_GatedBuilder())


def _held(ref: str) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="probeparent",
        name=ref,
        tasks=[TaskExecution.create("hold", "hold", stage_start=True, stage_end=True)],
    )


def _marked(ref: str, needs: set[str]) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="probeafter",
        name=ref,
        requisite_stage_ref_ids=set(needs),
        tasks=[TaskExecution.create("mark", "mark", stage_start=True, stage_end=True)],
    )


class Engine:
    def __init__(self, directory: str) -> None:
        url = f"sqlite:///{directory}/mi.db"
        self.store = SqliteWorkflowStore(url, create_tables=True)
        self.queue = SqliteQueue(url, table_name="queue_messages")
        self.queue._create_table()
        registry = TaskRegistry()
        registry.register("hold", Hold)
        registry.register("mark", Mark)
        config = HandlerConfig(task_backoff_min_delay_ms=100, task_backoff_max_delay_ms=100)
        self.processor = QueueProcessor(self.queue, store=self.store, task_registry=registry, handler_config=config)
        self.processor.config.retry_delay = timedelta(milliseconds=50)
        self.orchestrator = Orchestrator(self.queue, store=self.store)

    def start(self, stages: list[StageExecution]) -> Workflow:
        wf = Workflow.create(application="probe", name="mi", stages=stages)
        self.store.store(wf)
        self.orchestrator.start(wf)
        return wf

    def pump(self, idle: float = 0.6, limit: float = 8.0) -> None:
        deadline = time.monotonic() + limit
        last = time.monotonic()
        while time.monotonic() < deadline and time.monotonic() - last < idle:
            if self.processor.process_one():
                last = time.monotonic()
            else:
                time.sleep(0.02)

    def add(self, wf: Workflow, parent: StageExecution) -> None:
        self.queue.push(AddMultiInstance(execution_type=wf.type.value, execution_id=wf.id, stage_id=parent.id))

    def stages(self, wf: Workflow) -> dict[str, StageExecution]:
        return {s.ref_id: s for s in self.store.retrieve(wf.id).stages}

    def close(self) -> None:
        self.queue.close()
        self.store.close()


def _dynamic(instance_type: str, initial_count: int) -> tuple[StageExecution, list[StageExecution]]:
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(
        parent_stage=parent, instance_type=instance_type, initial_count=initial_count
    )
    return parent, built


def check_a(engine: Engine) -> tuple[bool, str]:
    _, built = _dynamic("probework", 0)
    joins = [s for s in built if s.ref_id == JOIN]
    if not joins:
        return False, f"create_dynamic returned {[s.ref_id for s in built]}"
    return joins[0].requisite_stage_ref_ids == {"mi"}, f"join requires {sorted(joins[0].requisite_stage_ref_ids)}"


def check_b(engine: Engine) -> tuple[bool, str]:
    parent, built = _dynamic("probework", 0)
    wf = engine.start([parent, *built])
    engine.pump()
    engine.add(wf, parent)
    engine.pump()
    stages = engine.stages(wf)
    added = stages.get("mi_instance_1")
    if added is None:
        return False, "the add created no instance"
    detail = f"parent {stages['mi'].status.name}, added instance {added.status.name}"
    ran_early = stages["mi"].status == WorkflowStatus.RUNNING and added.status == WorkflowStatus.SUCCEEDED
    RELEASED.add((wf.id, "mi"))
    engine.pump()
    runs = RUNS.get((wf.id, "mi_instance_1"))
    final = engine.store.retrieve(wf.id).status.name
    return ran_early and runs == 1 and final == "SUCCEEDED", f"{detail}; ran {runs} time(s); workflow {final}"


def check_c(engine: Engine) -> tuple[bool, str]:
    parent, built = _dynamic("probegated", 1)
    wf = engine.start([parent, *built, _marked("after", {JOIN})])
    engine.pump()
    engine.add(wf, parent)
    engine.pump()
    RELEASED.add((wf.id, "mi"))
    RELEASED.add((wf.id, "mi_instance_0"))
    engine.pump(idle=1.2)
    stages = engine.stages(wf)
    added = stages.get("mi_instance_2")
    if added is None:
        return False, "the add created no instance"
    blocked = f"added instance {added.status.name}, stage after the join {stages['after'].status.name}"
    held_back = added.status == WorkflowStatus.RUNNING and stages["after"].status == WorkflowStatus.NOT_STARTED
    RELEASED.add((wf.id, "mi_instance_2"))
    engine.pump(idle=1.2)
    runs = RUNS.get((wf.id, "after"))
    final = engine.store.retrieve(wf.id).status.name
    return held_back and runs == 1 and final == "SUCCEEDED", f"{blocked}; after ran {runs} time(s); workflow {final}"


def check_d(engine: Engine) -> tuple[bool, str]:
    parent, built = _dynamic("probework", 0)
    wf = engine.start([parent, *built, _held("side")])
    engine.pump()
    RELEASED.add((wf.id, "mi"))
    engine.pump()
    engine.add(wf, parent)
    engine.pump()
    stages = engine.stages(wf)
    record = stages["mi"].context.get("_mi_dynamic_refused")
    instances = [ref for ref in stages if ref.startswith("mi_instance_")]
    ok = (
        stages["mi"].status == WorkflowStatus.SUCCEEDED
        and isinstance(record, dict)
        and record.get("refusal") == "parent_complete"
        and instances == []
    )
    return ok, f"parent {stages['mi'].status.name}, record {record!r}, instances {instances}"


def check_e(engine: Engine) -> tuple[bool, str]:
    add = getattr(engine.orchestrator, "add_multi_instance", None)
    if add is None:
        return False, "Orchestrator has no add_multi_instance"
    from stabilize.errors import MultiInstanceRefusedError

    parent, built = _dynamic("probework", 0)
    wf = engine.start([parent, *built, _held("side")])
    engine.pump()
    added = add(wf.id, parent.id, {"item": 1})
    stored = engine.stages(wf).get(added.ref_id)
    stored_on_return = stored is not None and stored.id == added.id
    RELEASED.add((wf.id, "mi"))
    engine.pump()
    refusal = "no error"
    try:
        add(wf.id, parent.id, {"item": 2})
    except MultiInstanceRefusedError as refused:
        refusal = refused.refusal
    instances = sorted(ref for ref in engine.stages(wf) if ref.startswith("mi_instance_"))
    ok = stored_on_return and refusal == "parent_complete" and instances == ["mi_instance_1"]
    return ok, f"stored on return {stored_on_return}; late add raised {refusal}; instances {instances}"


def check_f(engine: Engine) -> tuple[bool, str]:
    parent, built = _dynamic("probework", 1)
    wf = engine.start([parent, *built])
    engine.pump()
    stages = engine.stages(wf)
    waiting = f"parent {stages['mi'].status.name}, built instance {stages['mi_instance_0'].status.name}"
    built_status = stages["mi_instance_0"].status
    waited = stages["mi"].status == WorkflowStatus.RUNNING and built_status == WorkflowStatus.NOT_STARTED
    RELEASED.add((wf.id, "mi"))
    engine.pump()
    runs = RUNS.get((wf.id, "mi_instance_0"))
    return waited and runs == 1, f"{waiting}; ran {runs} time(s) after the parent completed"


def check_g(engine: Engine) -> tuple[bool, str]:
    parent, _ = _dynamic("probework", 0)
    wf = engine.start([parent])
    engine.pump()
    engine.add(wf, parent)
    engine.pump()
    RELEASED.add((wf.id, "mi"))
    engine.pump(idle=1.2)
    statuses = {ref: stage.status.name for ref, stage in engine.stages(wf).items()}
    final = engine.store.retrieve(wf.id).status.name
    return final == "SUCCEEDED", f"stages {statuses}; workflow {final}"


CHECKS: list[tuple[str, Any]] = [
    ("A create_dynamic with no initial instance returns a join that requires the parent", check_a),
    ("B an added instance completes while its parent is RUNNING", check_b),
    ("C the stage after the join waits for an added instance", check_c),
    ("D a late add is recorded on the parent as parent_complete", check_d),
    ("E the synchronous add stores before it returns and raises for a late add", check_e),
    ("F CONTROL an instance built with the workflow waits for the parent", check_f),
    ("G with no join in the workflow, it completes when the parent finishes after its instance", check_g),
]


def main() -> int:
    failures = 0
    for name, check in CHECKS:
        with tempfile.TemporaryDirectory() as directory:
            engine = Engine(directory)
            try:
                ok, detail = check(engine)
            except Exception as exc:
                ok, detail = False, f"{type(exc).__name__}: {exc}"
            finally:
                engine.close()
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
        if not ok:
            failures += 1
    print()
    if failures:
        print(f"VERDICT: FAIL - {failures} of {len(CHECKS)} checks failed")
        return 1
    print(f"VERDICT: PASS - {len(CHECKS)} checks")
    return 0


if __name__ == "__main__":
    sys.exit(main())
