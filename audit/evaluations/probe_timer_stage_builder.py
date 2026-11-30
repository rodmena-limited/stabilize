"""A stage typed timer with no task waits for its time (#137), on a SQLite file.

A  a taskless timer stage with duration_seconds 1.5 holds the next stage until it is due
B  CONTROL: a stage that carries a timer task holds the next stage until it is due

  python audit/evaluations/probe_timer_stage_builder.py
"""

from __future__ import annotations

import logging
import sys
import time
from pathlib import Path

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from _file_engine import Engine, main, stage  # noqa: E402

from stabilize import StageExecution, TaskResult  # noqa: E402
from stabilize.tasks.interface import Task  # noqa: E402

RAN: dict[str, float] = {}


class Mark(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RAN[stage.execution.id] = time.monotonic()
        return TaskResult.success()


def _held(engine: Engine, first: StageExecution) -> tuple[bool, str]:
    began = time.monotonic()
    wf = engine.start([first, stage("then", "mark", needs={"wait"})])
    engine.pump(idle=0.6, limit=1.0)
    early = RAN.get(wf.id)
    engine.pump(idle=2.5, limit=10.0)
    ran_at = RAN.get(wf.id)
    final = engine.final(wf)
    waited = None if ran_at is None else round(ran_at - began, 2)
    ok = early is None and ran_at is not None and ran_at - began >= 1.5 and final == "SUCCEEDED"
    return ok, f"next stage ran {waited} s after start (timer 1.5 s), ran early: {early is not None}, workflow {final}"


def check_a(engine: Engine) -> tuple[bool, str]:
    timer = StageExecution(ref_id="wait", type="timer", name="wait", context={"duration_seconds": 1.5}, tasks=[])
    return _held(engine, timer)


def check_b(engine: Engine) -> tuple[bool, str]:
    return _held(engine, stage("wait", "timer", context={"duration_seconds": 1.5}))


CHECKS = [
    ("A a taskless timer stage holds the next stage until it is due", check_a),
    ("B CONTROL a stage with a timer task holds the next stage until it is due", check_b),
]

if __name__ == "__main__":
    main(CHECKS, {"mark": Mark})
