"""The examples of the guide that 0.41.0 corrected run as they are printed (#154).

Each example is read from docs/guide/*.rst, dedented and executed. The probe only supplies the names that the
reader is told to have: a store, a queue, a workflow that has run, a list of items.

  snapshot  the SnapshotPolicy example rebuilds the state of a workflow that has run
  breaker   the processor of the circuit factory example runs a workflow and does not ask MG_DATABASE_URL
  loop      the loop over a list hands over each item once
  launcher  the launcher definition gives a stage with an N-of-M join and a mutex
  programs  the complete programs of the text that `stabilize prompt` prints run in a new process and succeed
  imports   each name that a guide, the README or the prompt imports from stabilize exists
  paths     each path under src/stabilize that the guide or the README names exists
  CONTROL   the snapshot example with the argument the guide named before 0.41.0 fails, a program without one of
            its imports fails, and a path and a name that do not exist are reported

    PYTHON=.venv/bin/python python audit/evaluations/probe_guide_examples.py
"""

from __future__ import annotations

import ast
import dataclasses
import importlib.util
import logging
import os
import re
import subprocess
import sys
import tempfile
import textwrap
from collections.abc import Callable
from pathlib import Path
from typing import Any

logging.disable(logging.CRITICAL)

from stabilize import (  # noqa: E402
    Orchestrator,
    QueueProcessor,
    SqliteQueue,
    SqliteWorkflowStore,
    StageExecution,
    Task,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.cli.prompt_text import PROMPT_TEXT  # noqa: E402
from stabilize.events import configure_event_sourcing, reset_event_recorder  # noqa: E402
from stabilize.events.store.sqlite import SqliteEventStore  # noqa: E402
from stabilize.launcher import WorkflowLauncher  # noqa: E402
from stabilize.models.stage import JoinType  # noqa: E402
from stabilize.resilience.circuits import WorkflowCircuitFactory  # noqa: E402
from stabilize.resilience.config import ResilienceConfig  # noqa: E402
from stabilize.stages.loop_builder import LoopBuilder  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
GUIDE = ROOT / "docs" / "guide"
NAMED_PATH = re.compile(r"``(src/stabilize/[^`\s]*)``")


class Works(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success()


def printed(page: str, needle: str) -> str:
    """The code block of *page* that contains *needle*."""
    blocks = re.split(r"(?m)^\.\. code-block:: python\n\n", (GUIDE / page).read_text())[1:]
    found = [re.match(r"(?:[ \t]+.*\n|\n)+", block) for block in blocks if needle in block]
    texts = [textwrap.dedent(match.group(0)) for match in found if match and needle in match.group(0)]
    if len(texts) != 1:
        raise LookupError(f"{len(texts)} code blocks of {page} contain {needle!r}")
    return texts[0]


def one_stage(implementation: str) -> StageExecution:
    task = TaskExecution.create(implementation, implementation, stage_start=True, stage_end=True)
    return StageExecution(ref_id=implementation, type="example", name=implementation, tasks=[task])


def engine(folder: str) -> tuple[Any, Any]:
    url = f"sqlite:///{folder}/example.db"
    return SqliteWorkflowStore(url, create_tables=True), SqliteQueue(url, table_name="queue_messages")


def ran(store: Any, queue: Any, processor: QueueProcessor, stages: list[StageExecution]) -> Workflow:
    queue._create_table()
    workflow = Workflow.create(application="guide", name="example", stages=stages)
    store.store(workflow)
    Orchestrator(queue, store=store).start(workflow)
    processor.process_all(timeout=30)
    return store.retrieve(workflow.id)


def registry_with(**tasks: Task) -> TaskRegistry:
    registry = TaskRegistry()
    for name, task in tasks.items():
        registry.register(name, task)
    return registry


def snapshot(folder: str, change: Callable[[str], str] = str) -> str:
    code = change(printed("event_sourcing.rst", "SnapshotPolicy("))
    store, queue = engine(folder)
    event_store = SqliteEventStore(f"sqlite:///{folder}/example.db", create_tables=True)
    configure_event_sourcing(event_store)
    try:
        processor = QueueProcessor(queue, store=store, task_registry=registry_with(works=Works()))
        workflow = ran(store, queue, processor, [one_stage("works")])
        names: dict[str, Any] = {"event_store": event_store, "workflow": workflow}
        exec(code, names)
    finally:
        reset_event_recorder()
    status = names["state"]["status"]
    return "" if status == workflow.status.name == "SUCCEEDED" else f"state {status!r}, workflow {workflow.status}"


def breaker(folder: str) -> str:
    os.environ["MG_DATABASE_URL"] = "postgresql://nobody@127.0.0.1:1/none?connect_timeout=2"
    store, queue = engine(folder)
    names: dict[str, Any] = {
        "dataclasses": dataclasses,
        "ResilienceConfig": ResilienceConfig,
        "WorkflowCircuitFactory": WorkflowCircuitFactory,
        "QueueProcessor": QueueProcessor,
        "queue": queue,
        "store": store,
        "registry": registry_with(works=Works()),
    }
    try:
        read = ResilienceConfig.from_env().database_url
        exec(printed("resilience.rst", "database_url=None"), names)
        workflow = ran(store, queue, names["processor"], [one_stage("works")])
    finally:
        del os.environ["MG_DATABASE_URL"]
    if not read:
        return "from_env() did not read MG_DATABASE_URL, and the example has nothing to switch off"
    if names["config"].database_url is not None:
        return f"the factory still has {names['config'].database_url!r}"
    return "" if workflow.status.name == "SUCCEEDED" else f"workflow {workflow.status}"


def loop(folder: str) -> str:
    handled: list[str] = []
    names: dict[str, Any] = {
        "Task": Task,
        "TaskResult": TaskResult,
        "LoopBuilder": LoopBuilder,
        "handle": handled.append,
        "items": ["a", "b", "c"],
        "process_item": one_stage("item"),
    }
    exec(printed("flow_control.rst", "class ProcessItem(Task)"), names)
    store, queue = engine(folder)
    processor = QueueProcessor(queue, store=store, task_registry=registry_with(item=names["ProcessItem"]()))
    workflow = ran(store, queue, processor, names["stages"])
    right = handled == names["items"] and workflow.status.name == "SUCCEEDED"
    return "" if right else f"handled {handled}, workflow {workflow.status}"


def launcher(folder: str) -> str:
    merge = ast.literal_eval(printed("flow_control.rst", '"joinThreshold": 2'))
    upstreams = [{"refId": ref, "type": "deploy"} for ref in merge["requisiteStageRefIds"]]
    store, queue = engine(folder)
    reader = WorkflowLauncher(store, Orchestrator(queue, store=store))
    stage = reader.parse_execution({"stages": [*upstreams, merge]}).stages[-1]
    read = (stage.join_type, stage.join_threshold, stage.mutex_key)
    return "" if read == (JoinType.N_OF_M, 2, "production") else f"read as {read}"


def fails(program: str, folder: str) -> str:
    """Why *program* did not run to a workflow that succeeded, or an empty text."""
    ran = subprocess.run([sys.executable, "-c", program], cwd=folder, capture_output=True, text=True, timeout=50)
    said = (ran.stderr.strip().splitlines() or ["no error"])[-1]
    return "" if ran.returncode == 0 and "SUCCEEDED" in ran.stdout else f"exit {ran.returncode}: {said}"


def complete_programs() -> list[str]:
    """The programs of the prompt that end by themselves and call no model."""
    ends = r"(?:\n    main\(\)\n)"
    found = re.findall(rf"(?ms)^#!/usr/bin/env python3\n.*?{ends}", PROMPT_TEXT)
    return [text for text in found if "http.server" not in text and "LLMClient" not in text]


def programs(folder: str) -> str:
    texts = complete_programs()
    if len(texts) != 3:
        return f"{len(texts)} programs found, not 3"
    wrong = []
    for number, text in enumerate(texts):
        own = Path(folder) / str(number)
        own.mkdir()
        if why := fails(text, str(own)):
            wrong.append(f"program {number + 1}: {why}")
    return "; ".join(wrong)


def unknown_names(text: str) -> list[str]:
    missing = set()
    for module, inside, line in re.findall(r"from (stabilize[\w.]*) import (?:\(([^)]*)\)|([^\n(]+))", text):
        names = re.sub(r"#.*", "", inside or line)
        try:
            source: Any = importlib.import_module(module)
        except ImportError:
            missing.add(module)
            continue
        for name in re.findall(r"(\w+)(?: as \w+)?", names):
            if not hasattr(source, name) and importlib.util.find_spec(f"{module}.{name}") is None:
                missing.add(f"{module}.{name}")
    return sorted(missing)


def imports(_folder: str) -> str:
    texts = {page.name: page.read_text() for page in [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.rst"))]}
    texts["prompt"] = PROMPT_TEXT
    missing = {name: gone for name, text in texts.items() if (gone := unknown_names(text))}
    return f"these do not exist: {missing}" if missing else ""


def absent(text: str) -> list[str]:
    return sorted({path for path in NAMED_PATH.findall(text) if not (ROOT / path).exists()})


def paths(_folder: str) -> str:
    pages = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.rst"))]
    named = sum(len(NAMED_PATH.findall(page.read_text())) for page in pages)
    missing = {page.name: gone for page in pages if (gone := absent(page.read_text()))}
    if not named:
        return "the pages name no path, and the check sees nothing"
    return f"these do not exist: {missing}" if missing else ""


def control(folder: str) -> str:
    try:
        snapshot(folder, lambda code: code.replace("event_interval=", "every_n_events="))
    except TypeError:
        pass
    else:
        return "an argument that SnapshotPolicy does not have was accepted"
    if not fails(complete_programs()[0].replace("SqliteWorkflowStore,", "", 1), folder):
        return "a program without one of its imports was reported as good"
    if unknown_names("from stabilize import Workflow, NoSuchName") != ["stabilize.NoSuchName"]:
        return "a name that does not exist was not reported"
    return "" if absent("``src/stabilize/no_such_file.py``") else "a path that does not exist was not reported"


def main() -> int:
    bad = 0
    for check in (snapshot, breaker, loop, launcher, programs, imports, paths, control):
        with tempfile.TemporaryDirectory() as folder:
            try:
                wrong = check(folder)
            except Exception as error:
                wrong = f"{type(error).__name__}: {error}"
        bad += bool(wrong)
        print(f"[{'FAIL' if wrong else 'PASS'}] {check.__name__}{': ' + wrong if wrong else ''}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
