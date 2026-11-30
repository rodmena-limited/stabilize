"""A recovery pass over waiting workflows loads none of them one by one, on each backend (#132).

Setup per backend: PROBE_RECOVERY_WORKFLOWS (default 300) workflows driven through the engine until each
holds a timer task due in six hours and one delayed queue message.

  A  a pass reports each workflow skipped and calls store.retrieve for none of them
  B  with the queued message of 3 workflows removed, a pass recovers those 3 and loads those 3
  C  CONTROL: after B each of the 3 has a queued message again

The seconds one pass took are printed and are not judged.

    python audit/evaluations/probe_recovery_pass_cost.py
"""

from __future__ import annotations

import logging
import os
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from _backends import backends  # noqa: E402

from stabilize import (  # noqa: E402
    Orchestrator,
    QueueProcessor,
    StageExecution,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.recovery import WorkflowRecovery  # noqa: E402
from stabilize.tasks.interface import Task  # noqa: E402

COUNT = int(os.environ.get("PROBE_RECOVERY_WORKFLOWS", "300"))


class Done(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success()


def _stage(ref: str, impl: str, context: dict[str, Any], needs: set[str]) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="probe",
        name=ref,
        context=context,
        requisite_stage_ref_ids=needs,
        tasks=[TaskExecution.create(ref, impl, stage_start=True, stage_end=True)],
    )


def _waiting(store: Any, queue: Any) -> list[str]:
    registry = TaskRegistry()
    registry.register("done", Done)
    processor = QueueProcessor(queue, store=store, task_registry=registry)
    processor.config.retry_delay = timedelta(milliseconds=50)
    orchestrator = Orchestrator(queue, store=store)
    ids = []
    for _ in range(COUNT):
        wf = Workflow.create(
            application="probe-recovery-cost",
            name="wait",
            stages=[
                _stage("wait", "timer", {"duration_seconds": 21600}, set()),
                _stage("then", "done", {}, {"wait"}),
            ],
        )
        store.store(wf)
        orchestrator.start(wf)
        ids.append(wf.id)
    last = time.monotonic()
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline and time.monotonic() - last < 1.0:
        if processor.process_one():
            last = time.monotonic()
        else:
            time.sleep(0.02)
    return ids


def _sweep(store: Any, queue: Any, ids: set[str]) -> tuple[dict[str, str], list[str], float]:
    loads: list[str] = []
    real = store.retrieve

    def retrieve(execution_id: str) -> Any:
        loads.append(execution_id)
        return real(execution_id)

    store.retrieve = retrieve
    began = time.monotonic()
    try:
        results = WorkflowRecovery(store, queue).recover_pending_workflows()
    finally:
        del store.retrieve
    took = time.monotonic() - began
    return {r.workflow_id: r.status for r in results if r.workflow_id in ids}, loads, took


def _check(name: str, store: Any, queue: Any) -> list[tuple[bool, str]]:
    ids = _waiting(store, queue)
    queued = sum(1 for i in ids if queue.has_pending_message_for_execution(i))
    if queued != len(ids):
        return [(False, f"A {name}: setup left {queued} of {len(ids)} workflows with a queued message")]
    statuses, loads, took = _sweep(store, queue, set(ids))
    out = [
        (
            set(statuses.values()) == {"skipped"} and len(statuses) == len(ids) and not loads,
            f"A {name}: a pass over {len(ids)} waiting workflows loaded {len(loads)} one by one "
            f"and took {took:.2f} s; statuses {sorted(set(statuses.values()))}",
        )
    ]
    lost = set(ids[:: max(1, len(ids) // 3)][:3])
    for workflow_id in lost:
        queue.purge_workflow(workflow_id)
    statuses, loads, took = _sweep(store, queue, set(ids))
    recovered = {i for i, status in statuses.items() if status == "recovered"}
    out.append(
        (
            recovered == lost and sorted(loads) == sorted(lost),
            f"B {name}: recovered {len(recovered & lost)} of {len(lost)} and loaded {len(loads)} one by one "
            f"in {took:.2f} s",
        )
    )
    requeued = sum(1 for i in lost if queue.has_pending_message_for_execution(i))
    out.append((requeued == len(lost), f"C CONTROL {name}: {requeued} of {len(lost)} have a queued message again"))
    for workflow_id in ids:
        queue.purge_workflow(workflow_id)
    return out


def main() -> int:
    failures = 0
    for name, factory in backends():
        if factory is None:
            print(f"[SKIP] {name}: no PostgreSQL available")
            continue
        with factory() as (store, queue):
            if name == "sqlite":
                queue._create_table()
            for ok, detail in _check(name, store, queue):
                print(f"[{'PASS' if ok else 'FAIL'}] {detail}")
                failures += 0 if ok else 1
    if failures:
        print(f"VERDICT: FAIL - {failures} checks failed")
        return 1
    print("VERDICT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
