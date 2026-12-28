"""A stage waiting for a concurrency slot starts at its re-check when no wake reaches it (#142).

Two stages share one key with limit 1: one holds the slot, the other is parked with a queued
StartStage that is re-checked every R seconds. Workers are subprocesses on one database; a stage's
task completes once the parent writes its release file. Each block runs on SQLite and PostgreSQL.

  D CONTROL    R = 30 s, the worker that completes the holder stays up: the waiting stage starts
               in less than 5 s
  C lost wake  R = 4 s, the worker is killed (SIGKILL) after the holder's completion commits and
               before it wakes the waiting stage: the holder is SUCCEEDED and the waiting stage
               NOT_STARTED with no worker running; a second worker starts it within 12 s
  E old worker R = 30 s, a published release (OLD_PYTHON) completes the holder: the waiting stage is
               still NOT_STARTED 2 s later, and starts between 28 s and 42 s after it was parked

  I unkeyed    a workflow of three stages with no key, run to the end by process_all under the
               published release and under this checkout: the same SQL statements other than SELECT,
               each the same number of times, and no more statements in all. SELECT texts are left
               out because 0.40.0 loads a stage and a workflow with other SELECTs (#117). Its
               control: with a key on two of the stages this checkout issues more statements than
               without

A block whose precondition was not met is reported as PROBE INVALID, not as a pass.

    AUDIT_ALLOW_DESTRUCTIVE=1 OLD_PYTHON=.old/bin/python python audit/evaluations/probe_stage_slots_fleet.py
"""

from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

KEY = "_concurrency_key"
LIMIT = "_concurrency_limit"
WAITING = "_concurrency_waiting_since"
LEASE = timedelta(seconds=2)
WRITES = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE)\b")


def _open(kind: str, url: str, create: bool) -> tuple[Any, Any]:
    if kind == "sqlite":
        from stabilize import SqliteQueue, SqliteWorkflowStore

        store = SqliteWorkflowStore(url, create_tables=create)
        queue = SqliteQueue(url, table_name="queue_messages", lock_duration=LEASE)
        if create:
            queue._create_table()
        return store, queue
    from stabilize import PostgresQueue, PostgresWorkflowStore

    return PostgresWorkflowStore(url), PostgresQueue(url, table_name="queue_messages", lock_duration=LEASE)


def worker(kind: str, url: str, directory: str, name: str, mode: str, recheck: float) -> int:
    import stabilize
    from stabilize import QueueProcessor, StageExecution, TaskRegistry, TaskResult
    from stabilize.queue.processor.config import QueueProcessorConfig
    from stabilize.resilience.config import HandlerConfig
    from stabilize.tasks.interface import RetryableTask

    class Gate(RetryableTask):
        def get_timeout(self) -> timedelta:
            return timedelta(minutes=5)

        def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
            return timedelta(milliseconds=100)

        def execute(self, stage: StageExecution) -> TaskResult:
            if not os.path.exists(f"{directory}/release-{stage.ref_id}"):
                return TaskResult.running()
            with open(f"{directory}/completed", "a") as fh:
                fh.write(f"{stage.ref_id} {name}\n")
                fh.flush()
                os.fsync(fh.fileno())
            return TaskResult.success()

    if mode == "kill":
        from stabilize.persistence.store import slot_wake

        def die(store: Any, queue: Any, freed: Any) -> None:
            if freed and any(Path(directory).glob("release-*")):
                os.kill(os.getpid(), signal.SIGKILL)

        slot_wake.wake_freed = die

    store, queue = _open(kind, url, create=False)
    registry = TaskRegistry()
    registry.register("gate", Gate)
    wanted: dict[str, Any] = {
        "task_backoff_min_delay_ms": 100,
        "task_backoff_max_delay_ms": 100,
        "handler_retry_delay_seconds": recheck,
        "stage_slot_recheck_max_seconds": recheck,
    }
    settings = {name: value for name, value in wanted.items() if name in HandlerConfig.__dataclass_fields__}
    processor = QueueProcessor(
        queue,
        config=QueueProcessorConfig(poll_frequency_ms=20, max_workers=2),
        store=store,
        task_registry=registry,
        handler_config=HandlerConfig(**settings),
    )
    processor.config.retry_delay = timedelta(milliseconds=50)
    Path(f"{directory}/{name}.version").write_text(f"{stabilize.__version__} from {Path(stabilize.__file__).parent}")
    processor.start()
    while not os.path.exists(f"{directory}/{name}.stop"):
        time.sleep(0.05)
    processor.stop()
    queue.close()
    store.close()
    return 0


def _normal(statement: Any) -> str:
    text = statement if isinstance(statement, str) else repr(statement)
    text = re.sub(r"'[^']*'", "?", text)
    return re.sub(r"\b\d+(\.\d+)?\b", "N", " ".join(text.split()))


def count(kind: str, url: str, out: str, keyed: bool) -> int:
    import sqlite3

    import stabilize
    from stabilize import (
        Orchestrator,
        QueueProcessor,
        StageExecution,
        TaskExecution,
        TaskRegistry,
        TaskResult,
        Workflow,
    )
    from stabilize.tasks.interface import Task

    seen: list[str] = []
    if kind == "sqlite":
        connect = sqlite3.connect

        def traced(*args: Any, **kwargs: Any) -> Any:
            connection = connect(*args, **kwargs)
            connection.set_trace_callback(lambda statement: seen.append(_normal(statement)))
            return connection

        sqlite3.connect = traced  # type: ignore[assignment]
    else:
        import psycopg

        execute = psycopg.Cursor.execute

        def counted(self: Any, query: Any, *args: Any, **kwargs: Any) -> Any:
            seen.append(_normal(query))
            return execute(self, query, *args, **kwargs)

        psycopg.Cursor.execute = counted  # type: ignore[method-assign]

    class Done(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            return TaskResult.success()

    store, queue = _open(kind, url, create=False)
    registry = TaskRegistry()
    registry.register("done", Done)
    processor = QueueProcessor(queue, store=store, task_registry=registry)
    group = {KEY: "pool", LIMIT: 1} if keyed else {}
    stages = [
        StageExecution(
            ref_id=ref,
            type="probe",
            name=ref,
            context=dict(context),
            requisite_stage_ref_ids=set(needs),
            tasks=[TaskExecution.create(ref, "done", stage_start=True, stage_end=True)],
        )
        for ref, needs, context in (("first", (), {}), ("left", ("first",), group), ("right", ("first",), group))
    ]
    workflow = Workflow.create(application="probe", name="count", stages=stages)
    seen.clear()
    store.store(workflow)
    Orchestrator(queue, store=store).start(workflow)
    processor.process_all(timeout=60.0)
    statements = list(seen)
    status = store.retrieve(workflow.id).status.name
    tally: dict[str, int] = {}
    for statement in statements:
        tally[statement] = tally.get(statement, 0) + 1
    home = str(Path(stabilize.__file__).parent)
    Path(out).write_text(
        json.dumps({"version": stabilize.__version__, "home": home, "status": status, "statements": tally})
    )
    queue.close()
    store.close()
    return 0


def _env_of(python: str) -> dict[str, str]:
    """The environment for *python*, without PYTHONPATH when it is the interpreter of the published release."""
    return {name: value for name, value in os.environ.items() if python == sys.executable or name != "PYTHONPATH"}


def _counted(kind: str, url: str, directory: str, name: str, python: str, keyed: bool) -> dict[str, Any]:
    store, queue = _open(kind, url, create=True)
    queue.clear()
    queue.close()
    store.close()
    out = f"{directory}/{name}.json"
    command = [python, __file__, "--count", kind, url, out, "1" if keyed else "0"]
    subprocess.run(command, timeout=180, check=False, env=_env_of(python))
    return dict(json.loads(Path(out).read_text())) if os.path.exists(out) else {}


def _reads(text: str) -> bool:
    """Whether a statement is a SELECT, also one behind a WITH clause that changes no row."""
    upper = text.upper()
    return upper.startswith("SELECT ") or (upper.startswith("WITH ") and not WRITES.search(upper))


def same_statements(kind: str, url: str, directory: str, old_python: str) -> tuple[bool, str]:
    old = _counted(kind, url, directory, "old", old_python, keyed=False)
    new = _counted(kind, url, directory, "new", sys.executable, keyed=False)
    keyed = _counted(kind, url, directory, "keyed", sys.executable, keyed=True)
    if any(run.get("status") != "SUCCEEDED" or not run.get("statements") for run in (old, new, keyed)):
        return False, f"PROBE INVALID: a run did not end SUCCEEDED with statements counted: {old!r:.200}"
    if "site-packages" not in old["home"] or "site-packages" in new["home"]:
        return False, f"PROBE INVALID: the runs used {old['home']} and {new['home']}"
    totals = [sum(run["statements"].values()) for run in (old, new, keyed)]
    differing = sorted(
        f"{old['statements'].get(text, 0)} -> {new['statements'].get(text, 0)}: {text[:160]}"
        for text in set(old["statements"]) | set(new["statements"])
        if not _reads(text)
        and old["statements"].get(text, 0) != new["statements"].get(text, 0)
    )
    ok = not differing and totals[1] <= totals[0] and totals[2] > totals[1]
    detail = (
        f"{old['version']} issued {totals[0]} statements and this checkout {totals[1]}, "
        f"{len(differing)} statement text(s) other than SELECT differ in count; "
        f"with a key this checkout issued {totals[2]}"
    )
    return ok, detail + "".join(f"\n      {line}" for line in differing[:12])


class Case:
    def __init__(self, kind: str, url: str, directory: str) -> None:
        from stabilize import Orchestrator, StageExecution, TaskExecution, Workflow

        self.kind, self.url, self.directory = kind, url, directory
        self.store, self.queue = _open(kind, url, create=True)
        self.queue.clear()
        self.workers: dict[str, subprocess.Popen[bytes]] = {}
        stages = [
            StageExecution(
                ref_id=ref,
                type="probe",
                name=ref,
                context={KEY: "pool", LIMIT: 1},
                tasks=[TaskExecution.create(ref, "gate", stage_start=True, stage_end=True)],
            )
            for ref in ("a", "b")
        ]
        self.workflow = Workflow.create(application="probe", name="fleet", stages=stages)
        self.store.store(self.workflow)
        Orchestrator(self.queue, store=self.store).start(self.workflow)

    def spawn(self, name: str, mode: str, recheck: float, python: str = sys.executable) -> subprocess.Popen[bytes]:
        command = [python, __file__, "--worker", self.kind, self.url, self.directory, name, mode, str(recheck)]
        self.workers[name] = subprocess.Popen(command, env=_env_of(python))
        return self.workers[name]

    def stop(self, name: str) -> None:
        Path(f"{self.directory}/{name}.stop").touch()
        process = self.workers.pop(name)
        try:
            process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)

    def statuses(self) -> dict[str, str]:
        return {s.ref_id: s.status.name for s in self.store.retrieve(self.workflow.id).stages}

    def parked(self, seconds: float = 60.0) -> tuple[str, str] | None:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            stages = {s.ref_id: s for s in self.store.retrieve(self.workflow.id).stages}
            running = [ref for ref, s in stages.items() if s.status.name == "RUNNING"]
            waiting = [ref for ref, s in stages.items() if s.status.name == "NOT_STARTED" and WAITING in s.context]
            if len(running) == 1 and len(waiting) == 1:
                return running[0], waiting[0]
            time.sleep(0.05)
        return None

    def release(self, ref: str) -> None:
        Path(f"{self.directory}/release-{ref}").touch()

    def until(self, ref: str, wanted: Any, seconds: float) -> bool:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if wanted(self.statuses()[ref]):
                return True
            time.sleep(0.05)
        return False

    def finish(self, waiter: str) -> str:
        self.release(waiter)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline and not self.store.retrieve(self.workflow.id).status.is_complete:
            time.sleep(0.05)
        return str(self.store.retrieve(self.workflow.id).status.name)

    def completed_by(self) -> dict[str, str]:
        path = Path(f"{self.directory}/completed")
        lines = path.read_text().splitlines() if path.exists() else []
        return dict(line.split(" ", 1) for line in lines if line)

    def version(self, name: str) -> str:
        path = Path(f"{self.directory}/{name}.version")
        return path.read_text() if path.exists() else "?"

    def close(self) -> None:
        for name in list(self.workers):
            self.stop(name)
        self.queue.clear()
        self.queue.close()
        self.store.close()


def wake_delivered(case: Case) -> tuple[bool, str]:
    case.spawn("w1", "plain", 30.0)
    pair = case.parked()
    if pair is None:
        return False, f"PROBE INVALID: no stage was parked behind a holder: {case.statuses()}"
    holder, waiter = pair
    case.release(holder)
    released = time.monotonic()
    started = case.until(waiter, lambda status: status != "NOT_STARTED", 20.0)
    seconds = time.monotonic() - released
    ended = case.finish(waiter)
    ok = started and seconds < 5.0 and ended == "SUCCEEDED"
    return ok, f"the waiting stage started {seconds:.1f} s after the release (want < 5), workflow {ended}"


def wake_lost(case: Case) -> tuple[bool, str]:
    first = case.spawn("w1", "kill", 4.0)
    pair = case.parked()
    if pair is None:
        return False, f"PROBE INVALID: no stage was parked behind a holder: {case.statuses()}"
    holder, waiter = pair
    case.release(holder)
    try:
        code = first.wait(timeout=30)
    except subprocess.TimeoutExpired:
        return False, "PROBE INVALID: the first worker was not killed within 30 s of the release"
    case.workers.pop("w1")
    killed = time.monotonic()
    after_kill = case.statuses()
    if code != -signal.SIGKILL or after_kill != {holder: "SUCCEEDED", waiter: "NOT_STARTED"}:
        return False, f"PROBE INVALID: the first worker exited {code} leaving {after_kill}"
    case.spawn("w2", "plain", 4.0)
    started = case.until(waiter, lambda status: status != "NOT_STARTED", 40.0)
    seconds = time.monotonic() - killed
    ended = case.finish(waiter)
    ok = started and seconds <= 12.0 and ended == "SUCCEEDED"
    return ok, (
        f"killed with the holder SUCCEEDED and the waiting stage NOT_STARTED; "
        f"it started {seconds:.1f} s later (want <= 12), workflow {ended}"
    )


def old_worker(case: Case, old_python: str) -> tuple[bool, str]:
    case.spawn("n1", "plain", 30.0)
    pair = case.parked()
    if pair is None:
        return False, f"PROBE INVALID: no stage was parked behind a holder: {case.statuses()}"
    holder, waiter = pair
    parked = time.monotonic()
    case.stop("n1")
    case.release(holder)
    case.spawn("old", "plain", 30.0, python=old_python)
    if not case.until(holder, lambda status: status == "SUCCEEDED", 12.0):
        return False, f"PROBE INVALID: the published release did not complete the holder in 12 s: {case.statuses()}"
    by, version, mine = case.completed_by().get(holder), case.version("old"), case.version("n1")
    if by != "old" or "site-packages" not in version or version == mine:
        return False, f"PROBE INVALID: the holder was completed by {by!r} running {version}"
    time.sleep(2.0)
    still = case.statuses()[waiter]
    case.spawn("n2", "plain", 30.0)
    started = case.until(waiter, lambda status: status != "NOT_STARTED", 50.0)
    seconds = time.monotonic() - parked
    ended = case.finish(waiter)
    ok = still == "NOT_STARTED" and started and 28.0 <= seconds <= 42.0 and ended == "SUCCEEDED"
    return ok, (
        f"{version.split(' ')[0]} completed the holder; 2 s later the waiting stage was {still}; "
        f"it started {seconds:.1f} s after it was parked (want 28 to 42), workflow {ended}"
    )


def _backend_urls() -> Any:
    with tempfile.TemporaryDirectory() as directory:
        yield "sqlite", lambda: f"sqlite:///{directory}/probe-{time.time_ns()}.db"
    from _backends import postgres_dsn

    with postgres_dsn() as dsn:
        yield "postgres", lambda: dsn


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        return worker(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6], float(sys.argv[7]))
    if len(sys.argv) > 1 and sys.argv[1] == "--count":
        return count(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5] == "1")
    if os.environ.get("AUDIT_ALLOW_DESTRUCTIVE") != "1":
        print("[SKIP] kills its own worker processes; set AUDIT_ALLOW_DESTRUCTIVE=1")
        return 0
    os.environ.setdefault("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    old_python = os.environ.get("OLD_PYTHON")
    blocks: list[tuple[str, Any]] = [
        ("D CONTROL the wake is delivered", wake_delivered),
        ("C the wake is lost to a SIGKILL", wake_lost),
    ]
    if old_python:
        blocks.append(("E a published release completes the holder", lambda case: old_worker(case, str(old_python))))
    failures: list[str] = []
    for kind, url in _backend_urls():
        for label, block in blocks:
            with tempfile.TemporaryDirectory() as directory:
                case = Case(kind, url(), directory)
                try:
                    ok, detail = block(case)
                except Exception as error:
                    ok, detail = False, f"{type(error).__name__}: {error}"
                finally:
                    case.close()
            print(f"[{'PASS' if ok else 'FAIL'}] {kind} {label}: {detail}", flush=True)
            if not ok:
                failures.append(f"{kind} {label}")
        if old_python:
            label = "I a workflow without a key issues the writes of the published release and no more statements"
            with tempfile.TemporaryDirectory() as directory:
                try:
                    ok, detail = same_statements(kind, url(), directory, str(old_python))
                except Exception as error:
                    ok, detail = False, f"{type(error).__name__}: {error}"
            print(f"[{'PASS' if ok else 'FAIL'}] {kind} {label}: {detail}", flush=True)
            if not ok:
                failures.append(f"{kind} {label}")
    if failures:
        print(f"VERDICT: FAIL — {', '.join(failures)}")
        return 1
    if not old_python:
        from _backends import skip

        skip("blocks E and I need OLD_PYTHON, an interpreter with a published release installed; C and D passed")
    print("VERDICT: PASS — a waiting stage that no wake reaches starts at its re-check")
    return 0


if __name__ == "__main__":
    sys.exit(main())
