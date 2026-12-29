"""The engine against a real standby, a server without room, and a real PgBouncer in transaction mode (#170).

  standby      is_healthy() is False on a standby and True once it is promoted, and a workflow then runs on it
  full disk    is_healthy() is False while the server has no room, writes are refused, and True once there is room
  refused      a pooler that refuses the engine's startup options: the error names the pooler setting to change
  astray       a pooler that drops search_path: the store and the queue refuse, and no row is written to public
  role         with ALTER ROLE ... SET search_path the same pooler works, and the rows are in the schema
  workflows    CONTROL: 40 workflows run through the pooler, each task once
  silent       a pooler that stops answering: is_healthy(timeout=1) is False in time, and True once it answers

It starts its own servers in new folders under /var/tmp and /dev/shm and removes them. EXPECT_RED names the
cases that must fail, for a run on an older release; the probe then exits 0 only if exactly those fail.

    AUDIT_ALLOW_DESTRUCTIVE=1 python audit/evaluations/probe_postgres_operations.py
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from _backends import skip  # noqa: E402
from _servers import Cluster, PgBouncer, owned_folder, remove_folders, run  # noqa: E402

STARTED: list[Any] = []
IGNORED = "options,extra_float_digits,application_name,search_path"


def _tables(url: str) -> None:
    cli = os.environ.get("STABILIZE_CLI") or str(Path(sys.executable).parent / "stabilize")
    done = subprocess.run([cli, "mg-up", "--db-url", url], capture_output=True, text=True)
    if done.returncode != 0:
        raise RuntimeError(f"mg-up exited {done.returncode}: {done.stdout[-400:]}{done.stderr[-400:]}")


def _store(url: str, schema: str | None = None, **options: Any) -> Any:
    from stabilize import PostgresWorkflowStore
    from stabilize.persistence.pool_options import PoolOptions

    return PostgresWorkflowStore(url, schema=schema, options=PoolOptions(min_size=1, max_size=4, **options))


def _queue(url: str, schema: str | None = None, **options: Any) -> Any:
    from stabilize import PostgresQueue
    from stabilize.persistence.pool_options import PoolOptions

    return PostgresQueue(url, schema=schema, options=PoolOptions(min_size=1, max_size=4, **options))


def _workflow(name: str, context: dict[str, Any] | None = None) -> Any:
    from stabilize import StageExecution, TaskExecution, Workflow

    stages = [
        StageExecution(
            ref_id=ref,
            type="probe",
            name=ref,
            context=dict(context or {}),
            requisite_stage_ref_ids=needs,
            tasks=[TaskExecution.create("count", "count", stage_start=True, stage_end=True)],
        )
        for ref, needs in (("a", set()), ("b", {"a"}))
    ]
    return Workflow.create(application="operations", name=name, stages=stages)


def _run_workflows(url: str, count: int, schema: str | None = None) -> tuple[Counter[str], Counter[str], list[str]]:
    """How *count* workflows ended, how often each task ran, and the ids of the workflows."""
    from stabilize import Orchestrator, QueueProcessor, StageExecution, TaskRegistry, TaskResult
    from stabilize.tasks.interface import Task

    ran: Counter[str] = Counter()

    class Count(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            ran[stage.id] += 1
            return TaskResult.success()

    registry = TaskRegistry()
    registry.register("count", Count)
    store, queue = _store(url, schema), _queue(url, schema)
    processor = QueueProcessor(queue, store=store, task_registry=registry)
    try:
        ids = []
        for number in range(count):
            workflow = _workflow(f"w{number}")
            store.store(workflow)
            Orchestrator(queue, store=store).start(workflow)
            ids.append(workflow.id)
        processor.start()
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            ended = Counter(store.retrieve(one).status.name for one in ids)
            if ended["RUNNING"] + ended["NOT_STARTED"] == 0:
                break
            time.sleep(0.1)
        return ended, Counter(str(times) for times in ran.values()), ids
    finally:
        processor.stop()
        queue.close()
        store.close()


def _until(answer: Callable[[], bool], seconds: float = 15.0) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if answer():
            return True
        time.sleep(0.1)
    return False


def _attempt(act: Callable[[], Any]) -> str:
    """The text of the error that *act* raises, or an empty text."""
    try:
        act()
    except Exception as error:
        return f"{type(error).__name__}: {error}"
    return ""


def standby(primary: Cluster) -> tuple[bool, str]:
    replica = Cluster(owned_folder("/var/tmp"))
    STARTED.append(replica)
    replica.copy_of(primary).start()
    store = _store(replica.url("engine"))
    try:
        while_standby = store.is_healthy(timeout=5.0)
        refused = _attempt(lambda: store.store(_workflow("on-standby")))
        replica.promote()
        promoted = _until(lambda: store.is_healthy(timeout=5.0))
    finally:
        store.close()
    ended, _, _ = _run_workflows(replica.url("engine"), 1)
    ok = not while_standby and "ReadOnly" in refused and promoted and ended == {"SUCCEEDED": 1}
    return ok, f"healthy={while_standby} on a standby, where a write raises {refused[:60]!r}; promoted: {promoted}, {dict(ended)}"


def full_disk(_primary: Cluster) -> tuple[bool, str]:
    folder = owned_folder("/dev/shm")
    small = Cluster(folder)
    STARTED.append(small)
    small.init(wal_folder=owned_folder("/var/tmp")).start()
    small.sql("CREATE DATABASE engine")
    _tables(small.url("engine"))
    store = _store(small.url("engine"))
    filler = str(folder / "filler")
    try:
        before = store.is_healthy(timeout=5.0)
        fill = 'dd if=/dev/zero of="$1" bs=64k 2>/dev/null; dd if=/dev/zero bs=1k >> "$1" 2>/dev/null; true'
        run("sh", "-c", fill, "sh", filler)
        full = store.is_healthy(timeout=5.0)
        big = {"payload": os.urandom(300_000).hex()}
        refused = _attempt(lambda: [store.store(_workflow("too-big", big)) for _ in range(5)])
        still = store.is_healthy(timeout=5.0)
        run("rm", filler)
        again = _until(lambda: store.is_healthy(timeout=5.0))
        store.store(_workflow("fits", big))
    finally:
        store.close()
    ok = before and not full and not still and "DiskFull" in refused and again
    return ok, f"healthy={before} with room, {full} without (a write raises {refused[:40]!r}), {again} with room again"


def refused(primary: Cluster) -> tuple[bool, str]:
    pooler = PgBouncer(owned_folder("/var/tmp"), primary)
    STARTED.append(pooler)
    store = _store(pooler.url("engine"), acquire_timeout=3.0)
    try:
        error = _attempt(lambda: store.retrieve("none"))
    finally:
        store.close()
    return "ignore_startup_parameters" in error, f"the error says {error[:300]!r}"


def astray(primary: Cluster) -> tuple[bool, str]:
    pooler = PgBouncer(owned_folder("/var/tmp"), primary, IGNORED)
    STARTED.append(pooler)
    before = primary.sql("SELECT count(*) FROM public.pipeline_executions", "engine")
    store, queue = _store(pooler.url("engine"), "app_b"), _queue(pooler.url("engine"), "app_b")
    try:
        errors = [_attempt(lambda: store.store(_workflow("astray"))), _attempt(queue.size)]
    finally:
        store.close()
        queue.close()
    after = primary.sql("SELECT count(*) FROM public.pipeline_executions", "engine")
    named = all("ignore_startup_parameters" in e and "ALTER ROLE" in e and "app_b" in e for e in errors)
    return named and before == after, f"rows in public {before[0][0]} -> {after[0][0]}, errors {[e[:90] for e in errors]}"


def role(primary: Cluster) -> tuple[bool, str]:
    primary.sql("ALTER ROLE postgres SET search_path = app_b")
    pooler = PgBouncer(owned_folder("/var/tmp"), primary, IGNORED)
    STARTED.append(pooler)
    try:
        ended, ran, ids = _run_workflows(pooler.url("engine"), 5, "app_b")
    finally:
        primary.sql("ALTER ROLE postgres RESET search_path")
    found = primary.sql("SELECT id FROM app_b.pipeline_executions", "engine")
    ok = ended == {"SUCCEEDED": 5} and ran == {"1": 10} and {row[0] for row in found} >= set(ids)
    return ok, f"{dict(ended)}, runs per task {dict(ran)}, {len(found)} rows in app_b"


def workflows(primary: Cluster) -> tuple[bool, str]:
    pooler = PgBouncer(owned_folder("/var/tmp"), primary, IGNORED)
    STARTED.append(pooler)
    ended, ran, _ = _run_workflows(pooler.url("engine"), 40)
    return ended == {"SUCCEEDED": 40} and ran == {"1": 80}, f"{dict(ended)}, runs per task {dict(ran)}"


def silent(primary: Cluster) -> tuple[bool, str]:
    pooler = PgBouncer(owned_folder("/var/tmp"), primary, IGNORED)
    STARTED.append(pooler)
    from threading import Thread

    store = _store(pooler.url("engine"))
    answers: list[tuple[bool, float]] = []

    def ask() -> None:
        begun = time.monotonic()
        answers.append((store.is_healthy(timeout=1.0), time.monotonic() - begun))

    try:
        before = store.is_healthy(timeout=5.0)
        pooler.signal(signal.SIGSTOP)
        thread = Thread(target=ask, daemon=True)
        thread.start()
        thread.join(6.0)
        silent_answer, seconds = answers[0] if answers else (None, 6.0)
        pooler.signal(signal.SIGCONT)
        thread.join(10.0)
        again = _until(lambda: store.is_healthy(timeout=2.0))
    finally:
        store.close()
    ok = before and silent_answer is False and seconds < 1.5 and again
    return ok, f"healthy={before}, then {silent_answer} after {seconds:.2f} s in silence, then {again}"


CASES: dict[str, Callable[[Cluster], tuple[bool, str]]] = {
    "standby": standby,
    "full disk": full_disk,
    "refused": refused,
    "astray": astray,
    "role": role,
    "workflows": workflows,
    "silent": silent,
}


def main() -> int:
    if os.environ.get("AUDIT_ALLOW_DESTRUCTIVE") != "1":
        skip("set AUDIT_ALLOW_DESTRUCTIVE=1; this probe starts its own servers and fills /dev/shm for a moment")
    import stabilize

    print(f"stabilize {stabilize.__version__} from {stabilize.__file__}", flush=True)
    expected = {name.strip() for name in os.environ.get("EXPECT_RED", "").split(",") if name.strip()}
    primary = Cluster(owned_folder("/var/tmp"))
    STARTED.append(primary)
    failed = set()
    try:
        primary.init().start()
        primary.sql("CREATE DATABASE engine")
        _tables(primary.url("engine"))
        primary.sql("CREATE SCHEMA app_b", "engine")
        _tables(primary.url("engine") + "?schema=app_b")
        for name, case in CASES.items():
            begun = time.monotonic()
            try:
                ok, seen = case(primary)
            except Exception as error:
                ok, seen = False, f"BROKEN {type(error).__name__}: {error}"
            print(f"[{'PASS' if ok else 'FAIL'}] {name}: {seen} ({time.monotonic() - begun:.1f} s)", flush=True)
            if not ok:
                failed.add(f"{name} (broken)" if seen.startswith("BROKEN") else name)
    finally:
        for one in reversed(STARTED):
            one.stop()
        remove_folders()
    print(f"VERDICT: {'PASS' if failed == expected else 'FAIL'}: failed {sorted(failed)}, expected {sorted(expected)}")
    return 0 if failed == expected else 1


if __name__ == "__main__":
    sys.exit(main())
