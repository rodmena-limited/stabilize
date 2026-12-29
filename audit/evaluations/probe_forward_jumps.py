"""A jump forward does not run a stage a second time (#185).

The probe draws workflows in which one to three stages jump to a stage behind them, and lets the messages of each be
handled in a random order, with the result of a task delayed at random. A third of the jumps come from a before-stage,
an after-stage or an on-failure stage of the jumping stage. In half of the workflows a recovery sweep comes by now and
then. A jump can arrive before its target has started, while it runs and after it has ended.

  ONCE     each stage runs at most once. A multi-merge and its child run at most once for each upstream and jump
  ENDS     each workflow ends SUCCEEDED, no stage is left open, and each stage that is not SKIPPED has run
  CONTROL  a jump to a stage on another path runs it again, and the check for ONCE reports that

    JOBS=4 FLOWS=300 FIRST=1 python audit/evaluations/probe_forward_jumps.py
"""

from __future__ import annotations

import collections
import logging
import multiprocessing
import os
import random
import sys
import tempfile
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))
logging.disable(logging.CRITICAL)

from _random_engine import ShuffledQueue, put_away  # noqa: E402

from stabilize import (  # noqa: E402
    Orchestrator,
    QueueProcessor,
    SqliteWorkflowStore,
    StageExecution,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.models.stage import JoinType  # noqa: E402
from stabilize.recovery import recover_on_startup  # noqa: E402
from stabilize.resilience.config import HandlerConfig  # noqa: E402
from stabilize.stages.builder import StageDefinitionBuilder, register_builder  # noqa: E402
from stabilize.tasks.interface import RetryableTask  # noqa: E402

LIMIT_S = 40.0
JOINS = (JoinType.AND, JoinType.AND, JoinType.OR, JoinType.MULTI_MERGE, JoinType.DISCRIMINATOR, JoinType.N_OF_M)
PLACES = ("task", "task", "task", "task", "before", "after", "on_failure")
RUNS: collections.Counter[str] = collections.Counter()
DELAYS = random.Random(0)
Shape = dict[str, dict[str, Any]]


class Works(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=1)

    def execute(self, stage: StageExecution) -> TaskResult:
        left = int(stage.context.get("left", DELAYS.choice((0, 0, 1, 3, 8))))
        if left:
            return TaskResult.running(context={"left": left - 1})
        RUNS[stage.ref_id] += 1
        if stage.context.get("jumps"):
            return TaskResult.jump_to(stage.context["jumps"])
        return TaskResult.terminal("meant to fail") if stage.context.get("fails") else TaskResult.success()


class Parent(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "jumping_parent"

    def _child(self, stage: StageExecution, graph: Any, place: str) -> None:
        if stage.context.get("place") == place:
            context = {"jumps": stage.context["child_jumps"]}
            graph.append(StageExecution(ref_id=f"{stage.ref_id}.c", name="c", type="c", tasks=_work(), context=context))

    def before_stages(self, stage: StageExecution, graph: Any) -> None:
        self._child(stage, graph, "before")

    def after_stages(self, stage: StageExecution, graph: Any) -> None:
        self._child(stage, graph, "after")

    def on_failure_stages(self, stage: StageExecution, graph: Any) -> None:
        self._child(stage, graph, "on_failure")


def _work() -> list[TaskExecution]:
    return [TaskExecution.create("works", "works", stage_start=True, stage_end=True)]


def _behind(shape: Shape, ref: str) -> list[str]:
    found = {ref}
    for one, node in shape.items():
        if found & set(node["needs"]):
            found.add(one)
    return [one for one in shape if one in found and one != ref]


def drawn(rng: random.Random) -> Shape:
    while True:
        shape: Shape = {}
        for i in range(rng.randint(4, 9)):
            needs = rng.sample([f"s{k}" for k in range(i)], min(i, rng.choice((0, 1, 1, 2, 2, 3))))
            join = rng.choice(JOINS) if len(needs) > 1 else JoinType.AND
            shape[f"s{i}"] = {"needs": needs, "join": join, "threshold": rng.randint(1, max(1, len(needs)))}
        able = [ref for ref in shape if _behind(shape, ref)]
        if able:
            for ref in rng.sample(able, min(len(able), rng.randint(1, 3))):
                shape[ref] |= {"to": rng.choice(_behind(shape, ref)), "place": rng.choice(PLACES)}
            return shape


def built(shape: Shape) -> list[StageExecution]:
    stages = []
    for ref, node in shape.items():
        place, context = node.get("place"), {}
        if place == "task":
            context = {"jumps": node["to"]}
        elif place:
            context = {"child_jumps": node["to"], "place": place, "fails": place == "on_failure"}
        stage = StageExecution(ref_id=ref, name=ref, type="jumping_parent", tasks=_work(), context=context)
        stage.requisite_stage_ref_ids, stage.join_type = set(node["needs"]), node["join"]
        stage.join_threshold = node["threshold"] if node["join"] == JoinType.N_OF_M else 0
        stages.append(stage)
    return stages


def play(shape: Shape, rng: random.Random, sweeps: bool) -> tuple[Workflow, dict[str, int]]:
    """Run the workflow of *shape* and return it with the number of runs of each stage."""
    RUNS.clear()
    DELAYS.seed(rng.random())
    register_builder(Parent())
    with tempfile.TemporaryDirectory(dir="/dev/shm" if Path("/dev/shm").is_dir() else None) as folder:
        url = f"sqlite:///{folder}/one.db"
        store, queue = SqliteWorkflowStore(url, create_tables=True), ShuffledQueue(url, table_name="queue_messages")
        queue._create_table()
        queue.rng, queue.width, queue.lost = rng, rng.choice((1, 3, 6)), []
        registry = TaskRegistry()
        registry.register("works", Works)
        config = HandlerConfig(handler_retry_delay_seconds=0.01, max_stage_wait_retries=400)
        engine = QueueProcessor(queue, store=store, task_registry=registry, handler_config=config)
        engine.config.retry_delay = timedelta(milliseconds=5)
        workflow = Workflow.create(application="probe", name="jumps", stages=built(shape))
        store.store(workflow)
        Orchestrator(queue, store=store).start(workflow)
        deadline, handled = time.monotonic() + LIMIT_S, 0
        while time.monotonic() < deadline:
            if engine.process_one():
                handled += 1
                if sweeps and rng.random() < 0.05:
                    recover_on_startup(store, queue)
            elif store.retrieve(workflow.id).status.is_complete:
                break
            else:
                time.sleep(0.001)
        ended = store.retrieve(workflow.id)
        put_away(engine, queue, store)
    return ended, dict(RUNS)


def twice(shape: Shape, runs: dict[str, int]) -> list[str]:
    """The stages that ran more often than the workflow gives a reason for."""
    most: dict[str, int] = {}
    for ref, node in shape.items():
        jumps = sum(most[one] for one, other in shape.items() if other.get("to") == ref and one in most)
        most[ref] = len(node["needs"]) + jumps if node["join"] == JoinType.MULTI_MERGE else 1
    allowed = {ref: most[ref.removesuffix(".c")] for ref in runs}
    return [f"{ref} ran {runs[ref]} times, at most {allowed[ref]} expected" for ref in runs if runs[ref] > allowed[ref]]


def wrong_end(shape: Shape, wf: Workflow, runs: dict[str, int]) -> list[str]:
    found = [] if wf.status.name == "SUCCEEDED" else [f"the workflow is {wf.status.name}"]
    for stage in wf.stages:
        left = shape.get(stage.ref_id, {}).get("place") == "before"
        if stage.status.name not in ("SUCCEEDED", "SKIPPED", "FAILED_CONTINUE"):
            found.append(f"{stage.ref_id} is {stage.status.name}")
        elif (stage.status.name == "SKIPPED") == bool(runs.get(stage.ref_id)) and not left:
            found.append(f"{stage.ref_id} is {stage.status.name} and ran {runs.get(stage.ref_id, 0)} times")
    return found


def one(seed: int) -> tuple[int, list[str], list[str], str]:
    rng = random.Random(seed)
    shape = drawn(rng)
    wf, runs = play(shape, rng, sweeps=seed % 2 == 0)
    states = {stage.ref_id: stage.status.name for stage in wf.stages}
    return seed, twice(shape, runs), wrong_end(shape, wf, runs), f"{shape}\n        {states}\n        ran {runs}"


def control() -> bool:
    plain = {"join": JoinType.AND, "threshold": 0}
    shape: Shape = {
        "s0": {"needs": [], **plain},
        "s1": {"needs": ["s0"], **plain},
        "s2": {"needs": [], **plain},
        "s3": {"needs": ["s2"], **plain},
        "s4": {"needs": ["s3"], **plain, "to": "s0", "place": "task"},
    }
    seen = 0
    for seed in range(12):
        _wf, runs = play(shape, random.Random(seed), sweeps=False)
        seen += any(line.startswith("s0 ran 2 times") for line in twice(shape, runs))
    print(f"[{'PASS' if seen else 'FAIL'}] CONTROL {seen} of 12 jumps to a finished stage on another path ran it again")
    return bool(seen)


def main() -> int:
    first, flows = int(os.environ.get("FIRST", "1")), int(os.environ.get("FLOWS", "300"))
    good = control()
    with multiprocessing.get_context("spawn").Pool(int(os.environ.get("JOBS", "2"))) as pool:
        results = pool.map(one, range(first, first + flows), chunksize=5)
    for name, place in (("ONCE", 1), ("ENDS", 2)):
        bad = [result for result in results if result[place]]
        good = good and not bad and bool(results)
        print(f"[{'FAIL' if bad or not results else 'PASS'}] {name} {len(bad)} of {len(results)} workflows differ")
        for seed, *told, text in bad[:4]:
            print(f"    seed {seed}: {'; '.join(told[place - 1])}\n        {text}")
    return 0 if good else 1


if __name__ == "__main__":
    sys.exit(main())
