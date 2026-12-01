"""A timer and an OR-split with the worker killed (SIGKILL) around them, on each backend (#141).

The scenarios are PenPost's, from the probes it ran on its own runtime on 2026-11-30. Workers are processes
running QueueProcessor.start(). Every task execution appends its stage and the time to a file.

  T0 CONTROL  no kill: the stage after a timer runs once, not before the time
  T1          the worker is killed while the timer waits and another starts before the time
  T2          the workflow is started with no worker and a worker starts before the time
  T3          no worker runs at the due second: the stage after runs once within 10 s of the next worker's start
  T4          recovery age 3.6 s: a pass does not call a waiting timer stale, calls one whose time passed
              6 s ago stale, and that one still runs once
  S0 CONTROL  no kill, verdict act: the conditioned branch and the branch with no condition run once each
  S1          the worker is killed after the judge's task completed and before the split: the same
  S2          the same kill with another verdict: the conditioned branch is SKIPPED, the other runs once

A case whose worker was not killed, or whose timer was not armed at the kill, is PROBE INVALID.

    AUDIT_ALLOW_DESTRUCTIVE=1 python audit/evaluations/probe_timer_and_split_survive_kill.py
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

LOCK = timedelta(seconds=2)
AGE_HOURS = 0.001
EARLY = 0.05
WITHIN = 10.0
Lines = list[tuple[bool, str]]


def _open(kind: str, url: str, create: bool) -> tuple[Any, Any]:
    if kind == "sqlite":
        from stabilize import SqliteQueue, SqliteWorkflowStore

        store = SqliteWorkflowStore(url, create_tables=create)
        queue = SqliteQueue(url, table_name="queue_messages", lock_duration=LOCK)
        if create:
            queue._create_table()
        return store, queue
    from stabilize import PostgresQueue, PostgresWorkflowStore

    return PostgresWorkflowStore(url), PostgresQueue(url, table_name="queue_messages", lock_duration=LOCK)


def _processor(store: Any, queue: Any, marker: str | None, age_hours: float | None = None) -> Any:
    from stabilize import QueueProcessor, StageExecution, TaskRegistry, TaskResult
    from stabilize.queue.processor.config import QueueProcessorConfig
    from stabilize.tasks.interface import Task

    class Mark(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            with open(str(marker), "a") as fh:
                fh.write(f"{stage.ref_id} {time.time():.3f}\n")
                fh.flush()
                os.fsync(fh.fileno())
            say = stage.context.get("say")
            return TaskResult.success(outputs={"verdict": say}) if say else TaskResult.success()

    registry = TaskRegistry()
    registry.register("mark", Mark)
    config = QueueProcessorConfig(poll_frequency_ms=20, max_workers=2, retry_delay=timedelta(milliseconds=50))
    if age_hours is not None:
        config.recovery_max_age_hours = age_hours
    return QueueProcessor(queue, config=config, store=store, task_registry=registry)


def worker(kind: str, url: str, marker: str, wf_id: str, kill_on: str, seconds: float) -> int:
    from stabilize.queue.messages import get_message_type_name

    store, queue = _open(kind, url, create=False)
    proc = _processor(store, queue, marker)
    if kill_on != "-":
        handle = proc._handle_message

        def handle_then_die(message: Any) -> None:
            handle(message)
            if get_message_type_name(message) == kill_on:
                os.kill(os.getpid(), signal.SIGKILL)

        proc._handle_message = handle_then_die
    proc.start()
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if store.retrieve(wf_id).status.is_complete:
            break
        time.sleep(0.05)
    proc.stop()
    queue.close()
    store.close()
    return 0


def _stage(ref: str, impl: str, context: dict[str, Any] | None = None, needs: set[str] | None = None) -> Any:
    from stabilize import StageExecution, TaskExecution

    return StageExecution(
        ref_id=ref,
        type="probe",
        name=ref,
        context=dict(context or {}),
        requisite_stage_ref_ids=set(needs or set()),
        tasks=[TaskExecution.create(ref, impl, stage_start=True, stage_end=True)],
    )


class Case:
    def __init__(self, kind: str, url: str) -> None:
        self.kind, self.url = kind, url
        self.store, self.queue = _open(kind, url, create=True)
        self.queue.clear()
        self.marker = ""
        self.workers: list[subprocess.Popen[bytes]] = []

    def begin(self, stages: list[Any]) -> str:
        from stabilize import Orchestrator, Workflow

        self.marker = tempfile.NamedTemporaryFile(delete=False, suffix=".marks").name
        wf = Workflow.create(application="probe", name="kill", stages=stages)
        self.store.store(wf)
        Orchestrator(self.queue, store=self.store).start(wf)
        return str(wf.id)

    def timer(self, seconds: float) -> tuple[str, float]:
        due = datetime.now(UTC) + timedelta(seconds=seconds)
        flow = self.begin(
            [_stage("wait", "timer", {"until": due.isoformat()}), _stage("after", "mark", needs={"wait"})]
        )
        return flow, due.timestamp()

    def split(self, verdict: str) -> str:
        from stabilize.models.stage import SplitType

        judge = _stage("judge", "mark", {"say": verdict})
        judge.split_type = SplitType.OR
        judge.split_conditions = {"act": "verdict == 'act'"}
        return self.begin([judge, _stage("act", "mark", needs={"judge"}), _stage("nothing", "mark", needs={"judge"})])

    def worker(self, wf_id: str, kill_on: str = "-") -> subprocess.Popen[bytes]:
        command = [sys.executable, __file__, "--worker", self.kind, self.url, self.marker, wf_id, kill_on, "60"]
        started = subprocess.Popen(command)
        self.workers.append(started)
        return started

    def marks(self, ref: str) -> list[float]:
        lines = [line.split() for line in Path(self.marker).read_text().splitlines() if line.strip()]
        return [float(at) for name, at in lines if name == ref]

    def statuses(self, wf_id: str) -> dict[str, str]:
        return {s.ref_id: s.status.name for s in self.store.retrieve(wf_id).stages}

    def armed(self, wf_id: str, limit: float) -> float | None:
        deadline = time.monotonic() + limit
        while time.monotonic() < deadline:
            wait = next(s for s in self.store.retrieve(wf_id).stages if s.ref_id == "wait")
            if "_timer_due_at" in wait.context:
                return None if self.marks("after") else time.time()
            time.sleep(0.1)
        return None

    def ended(self, wf_id: str, limit: float = 40.0) -> str:
        deadline = time.monotonic() + limit
        while time.monotonic() < deadline and not self.store.retrieve(wf_id).status.is_complete:
            time.sleep(0.1)
        for started in self.workers:
            if started.poll() is None:
                try:
                    started.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    started.kill()
                    started.wait()
        return str(self.store.retrieve(wf_id).status.name)

    def recovery_status(self, wf_id: str) -> str:
        results = _processor(self.store, self.queue, None, AGE_HOURS).run_recovery()
        found = [f"{r.status} ({r.message})" for r in results if r.workflow_id == wf_id]
        return found[0] if found else f"not reported among {len(results)} results"

    def close(self) -> None:
        for started in self.workers:
            if started.poll() is None:
                started.kill()
                started.wait()
        self.queue.close()
        self.store.close()


def _killed(started: subprocess.Popen[bytes]) -> bool:
    started.kill()
    return started.wait() == -signal.SIGKILL


def _fired(case: Case, flow: str, due: float, label: str, not_after: float) -> tuple[bool, str]:
    status = case.ended(flow)
    marks = case.marks("after")
    ok = status == "SUCCEEDED" and len(marks) == 1 and due - EARLY <= marks[0] <= not_after
    at = f"{marks[0] - due:+.2f} s from its time" if marks else "never"
    return ok, f"{label}: workflow {status}, the stage after ran {len(marks)} times, {at}"


def _invalid(label: str, why: str) -> Lines:
    return [(False, f"{label}: PROBE INVALID, {why}")]


def timer_cases(case: Case) -> Lines:
    out: Lines = []
    flow, due = case.timer(3)
    case.worker(flow)
    out.append(_fired(case, flow, due, "T0 CONTROL no kill", due + WITHIN))

    flow, due = case.timer(12)
    first = case.worker(flow)
    armed = case.armed(flow, 8)
    if not (_killed(first) and armed):
        return [*out, *_invalid("T1", f"timer armed {armed is not None}, worker exit {first.returncode}")]
    time.sleep(1)
    case.worker(flow)
    out.append(_fired(case, flow, due, "T1 killed while the timer waited, restarted before the time", due + WITHIN))

    flow, due = case.timer(6)
    time.sleep(2)
    case.worker(flow)
    out.append(_fired(case, flow, due, "T2 started with no worker, a worker up before the time", due + WITHIN))

    flow, due = case.timer(8)
    first = case.worker(flow)
    armed = case.armed(flow, 6)
    if not (_killed(first) and armed):
        return [*out, *_invalid("T3", f"timer armed {armed is not None}, worker exit {first.returncode}")]
    time.sleep(max(0.0, due + 3 - time.time()))
    quiet = case.marks("after") == []
    up = time.time()
    case.worker(flow)
    ok, text = _fired(case, flow, due, "T3 no worker at the due second", up + WITHIN)
    out.append((ok and quiet, f"{text}; ran while no worker was up: {not quiet}"))
    return out


def stale_case(case: Case) -> Lines:
    flow, due = case.timer(12)
    first = case.worker(flow)
    armed = case.armed(flow, 6)
    if not (_killed(first) and armed):
        return _invalid("T4", f"timer armed {armed is not None}, worker exit {first.returncode}")
    time.sleep(max(0.0, due - 3 - time.time()))
    idle = time.time() - armed
    waiting = case.recovery_status(flow)
    time.sleep(max(0.0, due + 6 - time.time()))
    passed = case.recovery_status(flow)
    up = time.time()
    case.worker(flow)
    ok, text = _fired(case, flow, due, "T4c a timer recovery called stale still runs", up + WITHIN)
    return [
        (not waiting.startswith("stale"), f"T4a a timer 3 s before its time, idle for {idle:.1f} s: {waiting}"),
        (passed.startswith("stale"), f"T4b CONTROL a timer whose time passed 6 s ago with no worker: {passed}"),
        (ok, text),
    ]


def split_cases(case: Case) -> Lines:
    out: Lines = []
    for label, verdict, kill_on in (
        ("S0 CONTROL no kill, verdict act", "act", "-"),
        ("S1 killed after the judge's task, verdict act", "act", "CompleteTask"),
        ("S2 killed after the judge's task, another verdict", "other", "CompleteTask"),
    ):
        flow = case.split(verdict)
        first = case.worker(flow, kill_on)
        if kill_on != "-":
            code = first.wait(timeout=60)
            if code != -signal.SIGKILL:
                out.extend(_invalid(label, f"worker 1 exited {code}, not killed by SIGKILL"))
                continue
            time.sleep(LOCK.total_seconds() + 0.5)
            case.worker(flow)
        status = case.ended(flow)
        ran = {ref: len(case.marks(ref)) for ref in ("judge", "act", "nothing")}
        statuses = case.statuses(flow)
        want_ran = {"judge": 1, "act": 1 if verdict == "act" else 0, "nothing": 1}
        want_act = "SUCCEEDED" if verdict == "act" else "SKIPPED"
        ok = status == "SUCCEEDED" and ran == want_ran and statuses.get("act") == want_act
        out.append((ok, f"{label}: workflow {status}, executions {ran} (want {want_ran}), act {statuses.get('act')}"))
    return out


def _backend_urls() -> Any:
    with tempfile.TemporaryDirectory() as d:
        yield "sqlite", f"sqlite:///{d}/probe.db"
    from _backends import postgres_dsn

    with postgres_dsn() as dsn:
        yield "postgres", dsn


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        return worker(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6], float(sys.argv[7]))
    if os.environ.get("AUDIT_ALLOW_DESTRUCTIVE") != "1":
        print("[SKIP] kills its own worker processes; set AUDIT_ALLOW_DESTRUCTIVE=1")
        return 0
    os.environ.setdefault("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    failures = 0
    for kind, url in _backend_urls():
        case = Case(kind, url)
        try:
            for check in (timer_cases, stale_case, split_cases):
                for ok, text in check(case):
                    print(f"[{'PASS' if ok else 'FAIL'}] {kind} {text}", flush=True)
                    failures += 0 if ok else 1
        finally:
            case.close()
    if failures:
        print(f"VERDICT: FAIL - {failures} checks failed")
        return 1
    print("VERDICT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
