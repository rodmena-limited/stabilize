"""An OR-split whose conditions match nothing starts no conditioned branch (#135), on a SQLite file.

A  every condition false: no branch task runs, both branches SKIPPED, workflow SUCCEEDED
B  no condition can be evaluated: the same
C  CONTROL: one condition true: that branch runs and the other is SKIPPED

  python audit/evaluations/probe_or_split_no_match.py
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from _file_engine import Engine, main, stage  # noqa: E402

from stabilize import StageExecution, TaskResult  # noqa: E402
from stabilize.models.stage import SplitType  # noqa: E402
from stabilize.tasks.interface import Task  # noqa: E402

RAN: list[tuple[str, str]] = []


class Mark(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RAN.append((stage.execution.id, stage.ref_id))
        return TaskResult.success()


def _split(engine: Engine, conditions: dict[str, str], verdict: str) -> tuple[set[str], dict[str, str], str]:
    judge = stage("judge", "mark", context={"verdict": verdict})
    judge.split_type = SplitType.OR
    judge.split_conditions = dict(conditions)
    wf = engine.start([judge, stage("a1", "mark", needs={"judge"}), stage("n", "mark", needs={"judge"})])
    engine.pump(idle=1.2)
    ran = {ref for execution_id, ref in RAN if execution_id == wf.id}
    return ran, engine.statuses(wf), engine.final(wf)


def check_a(engine: Engine) -> tuple[bool, str]:
    ran, statuses, final = _split(engine, {"a1": "verdict == 'act'", "n": "verdict == 'never'"}, "answered")
    ok = ran == {"judge"} and statuses["a1"] == "SKIPPED" and statuses["n"] == "SKIPPED" and final == "SUCCEEDED"
    return ok, f"ran {sorted(ran)}, stages {statuses}, workflow {final}"


def check_b(engine: Engine) -> tuple[bool, str]:
    ran, statuses, final = _split(engine, {"a1": "len(verdict) > 0", "n": "str(verdict) == 'x'"}, "answered")
    ok = ran == {"judge"} and statuses["a1"] == "SKIPPED" and statuses["n"] == "SKIPPED" and final == "SUCCEEDED"
    return ok, f"ran {sorted(ran)}, stages {statuses}, workflow {final}"


def check_c(engine: Engine) -> tuple[bool, str]:
    ran, statuses, final = _split(engine, {"a1": "verdict == 'act'", "n": "verdict == 'never'"}, "act")
    ok = ran == {"judge", "a1"} and statuses["n"] == "SKIPPED" and final == "SUCCEEDED"
    return ok, f"ran {sorted(ran)}, stages {statuses}, workflow {final}"


CHECKS = [
    ("A no branch runs when every condition is false", check_a),
    ("B no branch runs when no condition can be evaluated", check_b),
    ("C CONTROL the branch whose condition is true runs", check_c),
]

if __name__ == "__main__":
    main(CHECKS, {"mark": Mark})
