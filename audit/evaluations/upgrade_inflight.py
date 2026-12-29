"""Work in flight under the previous release finishes under this one after an upgrade.

Two phases against one PostgreSQL database (STABILIZE_PROBE_DSN), each run by a
different interpreter:

  --phase old   (published previous release): migrate, start 6 workflows of
                3 shapes, and process until every polling task has polled
                twice; then exit with messages still queued
  --phase new   (this checkout): migrate (mg-up applies only newer
                migrations), process to completion and check

  A  every workflow started under the old release reaches SUCCEEDED
  B  each polling task resumes from its persisted poll count: total polls per
     task == POLLS_TOTAL (at least 2 before), none restarted from zero
  C  CONTROL a workflow started under the new release in the same database SUCCEEDS
  D  a stage that appends two before-stages. A release before 0.41.0 cannot plan it: it stays RUNNING until a
     recovery pass of this checkout, and then ends as TERMINAL with none of its tasks run. 0.41.0 and later plan
     it, so it has SUCCEEDED before the upgrade and stays so

The task module is this file, so both interpreters register the same tasks.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.CRITICAL)

CALLS: dict[str, int] = {}
POLLS_TOTAL = 30
STATE_FILE = Path(os.environ.get("UPGRADE_STATE_FILE", "/tmp/stabilize-upgrade-state.json"))


def _registry() -> Any:
    from stabilize import StageExecution, TaskExecution, TaskRegistry, TaskResult
    from stabilize.stages.builder import StageDefinitionBuilder, register_builder
    from stabilize.tasks.interface import RetryableTask, Task

    class Poll(RetryableTask):
        def get_timeout(self) -> timedelta:
            return timedelta(minutes=10)

        def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
            return timedelta(milliseconds=200)

        def execute(self, stage: StageExecution) -> TaskResult:
            CALLS[stage.execution.id] = CALLS.get(stage.execution.id, 0) + 1
            polls = int(stage.context.get("polls", 0)) + 1
            if polls < POLLS_TOTAL:
                return TaskResult.running(context={"polls": polls})
            return TaskResult.success(outputs={"polls": polls})

    class Ok(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            return TaskResult.success(outputs={"ok": True})

    class TwoAppended(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return "two_appended"

        def before_stages(self, stage: StageExecution, graph: Any) -> None:
            for name in ("first", "second"):
                child = StageExecution(ref_id=f"{stage.ref_id}-{name}", type="upgrade", name=name)
                child.tasks = [TaskExecution.create("ok", "ok", stage_start=True, stage_end=True)]
                graph.append(child)

    register_builder(TwoAppended())
    r = TaskRegistry()
    r.register("poll", Poll)
    r.register("ok", Ok)
    return r


def _workflows() -> list[Any]:
    from stabilize import StageExecution, TaskExecution, Workflow

    def st(ref: str, impls: list[str], needs: set[str] | None = None) -> StageExecution:
        n = len(impls)
        return StageExecution(
            ref_id=ref,
            type="upgrade",
            name=ref,
            requisite_stage_ref_ids=set(needs or set()),
            tasks=[TaskExecution.create(f"{i}-{x}", x, stage_start=i == 0, stage_end=i == n - 1) for i, x in enumerate(impls)],
        )

    shapes = [
        lambda: [st("a", ["poll"])],
        lambda: [st("a", ["ok"]), st("b", ["poll"], {"a"})],
        lambda: [st("a", ["poll"]), st("b", ["ok"]), st("c", ["ok"], {"a", "b"})],
    ]
    out = []
    for i in range(6):
        out.append(Workflow.create(application="upgrade", name=f"u{i}", stages=shapes[i % 3]()))
    return out


def _without_plan(store: Any, queue: Any, proc: Any) -> str:
    """Start a workflow whose only stage this release may be unable to plan, and handle all its messages."""
    from stabilize import Orchestrator, StageExecution, TaskExecution, Workflow

    tasks = [TaskExecution.create("poll", "poll", stage_start=True, stage_end=True)]
    stage = StageExecution(ref_id="p", type="two_appended", name="p", tasks=tasks)
    workflow = Workflow.create(application="upgrade", name="without-plan", stages=[stage])
    store.store(workflow)
    Orchestrator(queue, store=store).start(workflow)
    _drive(proc, lambda: queue.size() == 0, 20)
    return str(workflow.id)


def _drive(proc: Any, done: Any, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and not done():
        try:
            if not proc.process_one():
                time.sleep(0.02)
        except Exception:
            pass


def _open(dsn: str) -> tuple[Any, Any, Any]:
    from stabilize import PostgresQueue, PostgresWorkflowStore, QueueProcessor

    store = PostgresWorkflowStore(dsn)
    queue = PostgresQueue(dsn, table_name="queue_messages")
    proc = QueueProcessor(queue, store=store, task_registry=_registry())
    proc.config.retry_delay = timedelta(milliseconds=50)
    proc.config.recovery_application = "upgrade"
    return store, queue, proc


def _polls(store: Any, wid: str) -> int:
    wf = store.retrieve(wid)
    return max(max(int(s.context.get("polls", 0) or 0), int(s.outputs.get("polls", 0) or 0)) for s in wf.stages)


def phase_old(dsn: str) -> int:
    import stabilize
    from stabilize import Orchestrator
    from stabilize.cli.commands import mg_up

    mg_up(dsn)
    store, queue, proc = _open(dsn)
    queue.clear()
    without_plan = _without_plan(store, queue, proc)
    ids = []
    for wf in _workflows():
        store.store(wf)
        Orchestrator(queue, store=store).start(wf)
        ids.append(wf.id)
    _drive(proc, lambda: all(_polls(store, i) >= 2 for i in ids), 60)
    before = {i: _polls(store, i) for i in ids}
    plans = tuple(int(part) for part in stabilize.__version__.split(".")[:2]) >= (0, 41)
    state = {"ids": ids, "before": before, "without_plan": without_plan, "old_release_plans_it": plans}
    STATE_FILE.write_text(json.dumps(state))
    print(f"[INFO] old phase: {len(ids)} workflows, polls before upgrade={sorted(before.values())}, queued={queue.size()}")
    return 0 if all(2 <= v < POLLS_TOTAL for v in before.values()) else 1


def phase_new(dsn: str) -> int:
    import stabilize
    from stabilize import Orchestrator
    from stabilize.cli.commands import mg_up
    from stabilize.recovery import recover_on_startup

    print(f"[INFO] new phase: stabilize {stabilize.__version__} from {stabilize.__file__}")
    mg_up(dsn)
    state = json.loads(STATE_FILE.read_text())
    store, queue, proc = _open(dsn)
    control = _workflows()[0]
    store.store(control)
    Orchestrator(queue, store=store).start(control)
    ids = state["ids"]
    _drive(proc, lambda: all(store.retrieve(i).status.is_complete for i in [*ids, control.id]), 90)
    statuses = {i: store.retrieve(i).status.name for i in ids}
    ok_a = all(s == "SUCCEEDED" for s in statuses.values())
    print(f"[{'PASS' if ok_a else 'FAIL'}] A old-release workflows finish: {sorted(statuses.values())}")
    before = state["before"]
    resumed = {i: CALLS.get(i, 0) for i in ids}
    ok_b = all(resumed[i] == POLLS_TOTAL - int(before[i]) for i in ids)
    detail = [f"{before[i]}+{resumed[i]}" for i in ids]
    verdict = "PASS" if ok_b else "FAIL"
    print(f"[{verdict}] B polls resume from persisted count (before+after, want sum {POLLS_TOTAL}): {detail}")
    c = store.retrieve(control.id).status.name
    ok_c = c == "SUCCEEDED"
    print(f"[{'PASS' if ok_c else 'FAIL'}] C CONTROL new-release workflow: {c}")
    without_plan = state["without_plan"]
    left = store.retrieve(without_plan).status.name
    recover_on_startup(store, queue, application="upgrade")
    _drive(proc, lambda: store.retrieve(without_plan).status.is_complete, 30)
    ended = store.retrieve(without_plan).status.name
    polls = CALLS.get(without_plan, 0)
    want = ("SUCCEEDED", "SUCCEEDED", 0) if state["old_release_plans_it"] else ("RUNNING", "TERMINAL", 0)
    ok_d = (left, ended, polls) == want
    verdict = "PASS" if ok_d else "FAIL"
    print(
        f"[{verdict}] D a stage that appends two before-stages: {left} after the upgrade, {ended} after recovery, "
        f"polls {polls}, want {want}"
    )
    failures = sum(not x for x in (ok_a, ok_b, ok_c, ok_d))
    print("VERDICT: PASS — in-flight work survives the upgrade" if failures == 0 else "VERDICT: FAIL")
    return 1 if failures else 0


def main() -> int:
    os.environ.setdefault("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    dsn = os.environ["STABILIZE_PROBE_DSN"]
    phase = sys.argv[sys.argv.index("--phase") + 1]
    return phase_old(dsn) if phase == "old" else phase_new(dsn)


if __name__ == "__main__":
    sys.exit(main())
