"""TaskResult.suspend(wake_after=...) wakes the task once, and an old wake resumes nothing later (#134).

A  a task that suspends with wake_after 0.6 s runs again once, under the signal name it chose, with empty data
B  an outside signal first: the wake queued for the first suspension does not resume the second
C  CONTROL: suspend with no wake_after queues nothing and stays SUSPENDED

  python audit/evaluations/probe_suspend_wake_after.py
"""

from __future__ import annotations

import inspect
import logging
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from _file_engine import Engine, main, stage  # noqa: E402

from stabilize import StageExecution, TaskResult  # noqa: E402
from stabilize.hitl import send_signal  # noqa: E402
from stabilize.tasks.interface import Task  # noqa: E402

RUNS: dict[str, list[Any]] = {}


class Waiter(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        runs = RUNS.setdefault(stage.execution.id, [])
        runs.append((stage.context.get("_signal_name"), stage.context.get("_signal_data")))
        plan = list(stage.context["plan"])
        if len(runs) > len(plan):
            return TaskResult.success()
        step = plan[len(runs) - 1]
        if step is None:
            return TaskResult.suspend()
        return TaskResult.suspend(wake_after=timedelta(seconds=step), wake_signal="probe.backstop")


def _supported() -> bool:
    return "wake_after" in inspect.signature(TaskResult.suspend).parameters


def check_a(engine: Engine) -> tuple[bool, str]:
    if not _supported():
        return False, "TaskResult.suspend has no wake_after"
    wf = engine.start([stage("wait", "waiter", context={"plan": [0.6]})])
    engine.pump(idle=2.5, limit=10.0)
    runs = RUNS.get(wf.id, [])
    final = engine.final(wf)
    ok = runs == [(None, None), ("probe.backstop", {})] and final == "SUCCEEDED"
    return ok, f"runs {runs}, workflow {final}"


def check_b(engine: Engine) -> tuple[bool, str]:
    if not _supported():
        return False, "TaskResult.suspend has no wake_after"
    wf = engine.start([stage("wait", "waiter", context={"plan": [0.8, 60.0]})])
    engine.pump(idle=0.3, limit=2.0)
    send_signal(engine.queue, wf.id, wf.stages[0].id, "outside", store=engine.store)
    engine.pump(idle=2.0, limit=6.0)
    names = [name for name, _ in RUNS.get(wf.id, [])]
    status = engine.statuses(wf)["wait"]
    return names == [None, "outside"] and status == "SUSPENDED", f"runs {names}, stage {status}"


def check_c(engine: Engine) -> tuple[bool, str]:
    wf = engine.start([stage("wait", "waiter", context={"plan": [None]})])
    engine.pump(idle=1.0, limit=3.0)
    status = engine.statuses(wf)["wait"]
    queued = engine.queue.has_pending_message_for_stage(wf.stages[0].id)
    runs = len(RUNS.get(wf.id, []))
    return status == "SUSPENDED" and not queued and runs == 1, f"stage {status}, message queued {queued}, runs {runs}"


CHECKS = [
    ("A a wake_after suspension is woken once under its own signal name", check_a),
    ("B a wake from an earlier suspension resumes nothing later", check_b),
    ("C CONTROL suspend with no wake_after queues nothing", check_c),
]

if __name__ == "__main__":
    main(CHECKS, {"waiter": Waiter})
