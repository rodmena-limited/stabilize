"""A processor on one SQLite file, stepped on the calling thread, and a runner that prints one line per check."""

from __future__ import annotations

import sys
import tempfile
import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from stabilize import (
    Orchestrator,
    QueueProcessor,
    SqliteQueue,
    SqliteWorkflowStore,
    StageExecution,
    TaskExecution,
    TaskRegistry,
    Workflow,
)
from stabilize.resilience.config import HandlerConfig


def stage(ref: str, impl: str, context: dict[str, Any] | None = None, needs: set[str] | None = None) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="probe",
        name=ref,
        context=dict(context or {}),
        requisite_stage_ref_ids=set(needs or set()),
        tasks=[TaskExecution.create(ref, impl, stage_start=True, stage_end=True)],
    )


class Engine:
    def __init__(self, directory: str, tasks: dict[str, Any]) -> None:
        url = f"sqlite:///{directory}/probe.db"
        self.store = SqliteWorkflowStore(url, create_tables=True)
        self.queue = SqliteQueue(url, table_name="queue_messages")
        self.queue._create_table()
        registry = TaskRegistry()
        for name, impl in tasks.items():
            registry.register(name, impl)
        config = HandlerConfig(task_backoff_min_delay_ms=100, task_backoff_max_delay_ms=100)
        self.processor = QueueProcessor(self.queue, store=self.store, task_registry=registry, handler_config=config)
        self.processor.config.retry_delay = timedelta(milliseconds=50)
        self.orchestrator = Orchestrator(self.queue, store=self.store)

    def start(self, stages: list[StageExecution]) -> Workflow:
        wf = Workflow.create(application="probe", name="probe", stages=stages)
        self.store.store(wf)
        self.orchestrator.start(wf)
        return wf

    def pump(self, idle: float = 0.6, limit: float = 10.0) -> None:
        deadline = time.monotonic() + limit
        last = time.monotonic()
        while time.monotonic() < deadline and time.monotonic() - last < idle:
            if self.processor.process_one():
                last = time.monotonic()
            else:
                time.sleep(0.02)

    def statuses(self, wf: Workflow) -> dict[str, str]:
        return {s.ref_id: s.status.name for s in self.store.retrieve(wf.id).stages}

    def final(self, wf: Workflow) -> str:
        return str(self.store.retrieve(wf.id).status.name)

    def close(self) -> None:
        self.queue.close()
        self.store.close()


def run(checks: list[tuple[str, Callable[[Engine], tuple[bool, str]]]], tasks: dict[str, Any]) -> int:
    failures = 0
    for name, check in checks:
        with tempfile.TemporaryDirectory() as directory:
            engine = Engine(directory, tasks)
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
        print(f"VERDICT: FAIL - {failures} of {len(checks)} checks failed")
        return 1
    print(f"VERDICT: PASS - {len(checks)} checks")
    return 0


def main(checks: list[tuple[str, Callable[[Engine], tuple[bool, str]]]], tasks: dict[str, Any]) -> None:
    sys.exit(run(checks, tasks))
