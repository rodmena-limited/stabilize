"""Pushes from a thread with no active delivery leave nothing on that thread's delivery state (#134).

A  50 bare pushes from Task.execute leave 0 entries on the thread that ran the task
B  50 transactional pushes from Task.execute leave 0 entries
C  200 Orchestrator.start calls on one application thread leave 0 entries
D  CONTROL: a bare push while a delivery is active is recorded and reported as a defect

  python audit/evaluations/probe_delivery_state_threads.py
"""

from __future__ import annotations

import logging
import sys
import threading
from datetime import timedelta
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from _file_engine import Engine, main, stage  # noqa: E402

from stabilize import StageExecution, TaskResult, Workflow  # noqa: E402
from stabilize.persistence import committed_marks  # noqa: E402
from stabilize.queue.messages import SignalStage  # noqa: E402
from stabilize.tasks.handles import current_engine  # noqa: E402
from stabilize.tasks.interface import Task  # noqa: E402

SEEN: dict[str, dict[str, Any]] = {}


def _held(state: Any) -> int:
    return len(state.bare_pushes) + len(state.pushes) + len(state.marked)


class Pusher(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        handles = current_engine()
        state = committed_marks._state()
        before = _held(state)
        for _ in range(50):
            message = SignalStage(
                execution_type=stage.execution.type.value,
                execution_id=stage.execution.id,
                stage_id=stage.id,
                signal_name="probe.wake",
            )
            if stage.context["how"] == "bare":
                handles.queue.push(message, delay=timedelta(hours=1))
            else:
                with handles.store.transaction(handles.queue) as txn:
                    txn.push_message(message, delay=3600)
        SEEN[stage.execution.id] = {"thread": threading.current_thread().name, "grown": _held(state) - before}
        return TaskResult.success()


def _from_task(engine: Engine, how: str) -> tuple[bool, str]:
    wf = engine.start([stage("s", "pusher", context={"how": how})])
    engine.pump(idle=1.0, limit=30.0)
    seen = SEEN.get(wf.id)
    if seen is None:
        return False, f"the task did not run; workflow {engine.final(wf)}"
    ok = seen["grown"] == 0 and seen["thread"] != threading.current_thread().name
    return ok, f"50 {how} pushes on {seen['thread']} left {seen['grown']} entries"


def check_a(engine: Engine) -> tuple[bool, str]:
    return _from_task(engine, "bare")


def check_b(engine: Engine) -> tuple[bool, str]:
    return _from_task(engine, "transaction")


def check_c(engine: Engine) -> tuple[bool, str]:
    seen: dict[str, int] = {}

    def application_thread() -> None:
        state = committed_marks._state()
        before = _held(state)
        for n in range(200):
            wf = Workflow.create(application="probe", name=f"app-{n}", stages=[stage("s", "pusher")])
            engine.store.store(wf)
            engine.orchestrator.start(wf)
        seen["grown"] = _held(state) - before

    thread = threading.Thread(target=application_thread, name="application-thread")
    thread.start()
    thread.join(timeout=120)
    if "grown" not in seen:
        return False, "the application thread did not finish"
    return seen["grown"] == 0, f"200 starts on one application thread left {seen['grown']} entries"


def check_d(engine: Engine) -> tuple[bool, str]:
    wf = engine.start([stage("s", "pusher", context={"how": "bare"})])
    message = SignalStage(
        execution_type=wf.type.value, execution_id=wf.id, stage_id=wf.stages[0].id, signal_name="probe.wake"
    )
    committed_marks.begin_delivery()
    try:
        engine.queue.push(message, delay=timedelta(hours=1))
    finally:
        committed_marks.end_delivery()
    reasons = committed_marks.delivery_defects(None)
    committed_marks.clear_committed()
    return reasons == ["SignalStage was pushed outside any store transaction"], f"reported {reasons}"


CHECKS = [
    ("A bare pushes from a task leave nothing on its thread", check_a),
    ("B transactional pushes from a task leave nothing on its thread", check_b),
    ("C starts from an application thread leave nothing on it", check_c),
    ("D CONTROL a bare push during a delivery is reported", check_d),
]

if __name__ == "__main__":
    main(CHECKS, {"pusher": Pusher})
