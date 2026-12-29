"""The order in which the stages of a canceled region are canceled does not decide how the workflow ends (#183).

CancelRegion sends one CancelStage for each stage of the region. With several workers the workflow can come to its
end between two of them. The probe draws workflows in which nothing can start any more, cancels each selection of the
region's stages that have not started, and asks CompleteWorkflowHandler for the ending each time. It uses stages in
memory and no store.

CONTROL: a region of which no stage was canceled before the end is canceled after it, and that is another ending. The
same comparison has to report it.

    FLOWS=20000 FIRST=1 python audit/evaluations/probe_region_cancel_order.py
"""

from __future__ import annotations

import collections
import itertools
import logging
import os
import random
import sys
from types import SimpleNamespace
from typing import Any

from stabilize import StageExecution, Workflow
from stabilize.dag.startable import by_ref_id, start_would_act
from stabilize.handlers.complete_workflow import CompleteWorkflowHandler
from stabilize.models.stage import JoinType
from stabilize.models.status import WorkflowStatus as S

Shape = tuple[str, tuple[str, ...], JoinType, int, str | None]
States = dict[str, tuple[S, bool]]
JOINS = (JoinType.AND, JoinType.OR, JoinType.MULTI_MERGE, JoinType.DISCRIMINATOR, JoinType.N_OF_M, JoinType.N_OF_M)
ENDS = (S.SUCCEEDED, S.SUCCEEDED, S.STOPPED, S.STOPPED, S.SKIPPED, S.FAILED_CONTINUE)


def _handler() -> Any:
    handler: Any = object.__new__(CompleteWorkflowHandler)
    handler.set_stage_status = lambda stage, status: setattr(stage, "status", status)
    handler.current_time_millis = lambda: 1
    handler._fire_again = lambda due, message: None
    handler.push_marked = lambda *messages: None
    handler.handler_config = SimpleNamespace(max_stage_wait_retries=1)
    return handler


HANDLER = _handler()
MESSAGE: Any = SimpleNamespace(retry_count=0, execution_type="PIPELINE", execution_id="one")


def _stages(shape: list[Shape], states: States) -> list[StageExecution]:
    found = []
    for ref, needs, join, threshold, region in shape:
        stage = StageExecution(ref_id=ref, type="t", name=ref, requisite_stage_ref_ids=set(needs), join_type=join)
        stage.join_threshold, stage.cancel_region = threshold, region
        stage.status, started = states.get(ref, (S.NOT_STARTED, False))
        stage.start_time = 1 if started else None
        found.append(stage)
    return found


def ending(shape: list[Shape], states: States) -> str | None:
    """How the workflow ends, or None when it does not end yet."""
    workflow = Workflow.create(application="probe", name="w", stages=_stages(shape, states))
    workflow.status = S.RUNNING
    HANDLER._end_missed_joins(workflow)
    status = HANDLER._determine_final_status(workflow, MESSAGE)
    return status.name if status else None


def drawn(rng: random.Random) -> tuple[list[Shape], States]:
    shape: list[Shape] = []
    for i in range(rng.randint(3, 7)):
        needs = tuple(rng.sample([f"s{k}" for k in range(i)], min(i, rng.choice((0, 1, 1, 2, 2, 3)))))
        join = rng.choice(JOINS) if len(needs) > 1 else JoinType.AND
        threshold = rng.randint(1, len(needs)) if join == JoinType.N_OF_M else 0
        shape.append((f"s{i}", needs, join, threshold, "r" if rng.random() < 0.4 else None))
    stages = _stages(shape, {})
    known = by_ref_id(stages)
    states: States = {}
    for stage in stages:
        if start_would_act(stage, known):
            stage.status = rng.choice(ENDS + (S.CANCELED,) * (3 if stage.cancel_region else 0))
            never_ran = stage.status == S.SKIPPED or (stage.status == S.CANCELED and rng.random() < 0.5)
            states[stage.ref_id] = (stage.status, not never_ran)
    return shape, states


def endings(shape: list[Shape], states: States) -> dict[str, tuple[str, ...]]:
    """Each ending, with a selection of late stages whose cancel had been handled when the workflow came to it."""
    late = [ref for ref, _needs, _join, _threshold, region in shape if region and ref not in states]
    found: dict[str, tuple[str, ...]] = {}
    for amount in range(len(late) + 1 if late else 0):
        for handled in itertools.combinations(late, amount):
            status = ending(shape, states | dict.fromkeys(handled, (S.CANCELED, False)))
            if status:
                found.setdefault(status, handled)
    return found


def main() -> int:
    logging.disable(logging.CRITICAL)
    first, flows = int(os.environ.get("FIRST", "1")), int(os.environ.get("FLOWS", "20000"))
    seen: collections.Counter[bool] = collections.Counter()
    differ: dict[bool, list[int]] = {True: [], False: []}
    for seed in range(first, first + flows):
        shape, states = drawn(random.Random(seed))
        found = endings(shape, states)
        if found:
            begun = any(status == S.CANCELED for status, _started in states.values())
            seen[begun] += 1
            if len(found) > 1:
                differ[begun].append(seed)
    control = bool(differ[False])
    print(
        f"[{'PASS' if control else 'FAIL'}] CONTROL {len(differ[False])} of {seen[False]} endings change with a region"
    )
    print("       that is canceled after the end")
    good = not differ[True] and seen[True] > 0
    print(
        f"[{'PASS' if good else 'FAIL'}] order of the cancels: {len(differ[True])} of {seen[True]} endings depend on it"
    )
    for seed in differ[True][:5]:
        shape, states = drawn(random.Random(seed))
        print(f"    seed {seed}: {endings(shape, states)}")
        for ref, needs, join, threshold, region in shape:
            status = states.get(ref, (S.NOT_STARTED, False))[0].name
            print(f"        {ref} {status} needs={list(needs)} {join.name} {threshold} region={region}")
    return 0 if control and good else 1


if __name__ == "__main__":
    sys.exit(main())
