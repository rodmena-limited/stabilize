#!/usr/bin/env python3
"""Audit-01 Probe 01: Flow Control & WCP Patterns (published stabilize==0.41.0).

Checks every confirmed Flow Control finding through Stabilize's public Python API.
Exits 0 if all checked invariants PASS (after fixes), exits 1 if any FAIL reproduces.

Environment:
  STABILIZE_AUDIT_PG_ADMIN_DSN  Optional PostgreSQL admin DSN (e.g.
                                postgresql://postgres:auditpass@127.0.0.1:55491/postgres)
                                for PG concurrency probes FC-12 and FC-17.
  STABILIZE_CLI                 Optional path to `stabilize` CLI binary (for mg-up).
"""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

import stabilize
from stabilize import (
    JoinType,
    Orchestrator,
    QueueProcessor,
    SplitType,
    SqliteQueue,
    SqliteWorkflowStore,
    StageExecution,
    SubWorkflowTask,
    Task,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
    WorkflowStatus,
)
from stabilize.launcher import WorkflowLauncher
from stabilize.models.stage.definition import stage_to_definition
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from stabilize.persistence.connection import get_connection_manager
from stabilize.queue.messages import CancelRegion, SignalStage
from stabilize.queue.processor.config import QueueProcessorConfig

logging.basicConfig(level=logging.CRITICAL)

RESULTS: list[tuple[str, str, str]] = []


def record(fid: str, passed: bool, detail: str) -> None:
    tag = "PASS" if passed else "FAIL"
    RESULTS.append((fid, tag, detail))
    print(f"[{tag}] {fid}: {detail}", flush=True)


def make_sqlite_env() -> tuple[str, SqliteWorkflowStore, SqliteQueue]:
    tmpdir = tempfile.mkdtemp(prefix="audit01-fc-")
    dsn = f"sqlite:///{tmpdir}/fc.db"
    store = SqliteWorkflowStore(dsn, create_tables=True)
    queue = SqliteQueue(dsn)
    queue._create_table()
    return tmpdir, store, queue


def run_until_done(
    store: Any,
    queue: Any,
    reg: TaskRegistry,
    wfs: list[Workflow],
    timeout: float = 10.0,
    max_workers: int = 4,
    start_all: bool = True,
) -> list[Workflow]:
    proc = QueueProcessor(
        queue,
        store=store,
        task_registry=reg,
        config=QueueProcessorConfig(poll_frequency_ms=10, max_workers=max_workers),
    )
    orch = Orchestrator(queue)
    for wf in wfs:
        store.store(wf)
        if start_all:
            orch.start(wf)
    proc.start()
    try:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            cur = [store.retrieve(w.id) for w in wfs]
            if all(c.status.is_complete for c in cur):
                return cur
            time.sleep(0.02)
        return [store.retrieve(w.id) for w in wfs]
    finally:
        proc.stop(wait=True)


class EmitTask(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        delay = float(stage.context.get("sleep", 0.0))
        if delay:
            time.sleep(delay)
        if stage.context.get("stop"):
            return TaskResult.stopped(outputs=dict(stage.context.get("out", {})))
        return TaskResult.success(outputs=dict(stage.context.get("out", {"ran": stage.ref_id})))


def check_control_concurrency_limit() -> None:
    """CONTROL: Stage concurrency_limit blocks at cap AND wakes parked waiters cleanly."""
    tmpdir, store, queue = make_sqlite_env()
    active = 0
    max_active = 0
    lock = threading.Lock()

    class CapTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
            try:
                time.sleep(0.15)
                return TaskResult.success(outputs={"ok": stage.ref_id})
            finally:
                with lock:
                    active -= 1

    try:
        reg = TaskRegistry()
        reg.register("cap", CapTask)
        stages = [
            StageExecution(
                ref_id=f"s{i}",
                type="cap",
                name=f"s{i}",
                concurrency_key="gpu",
                concurrency_limit=2,
                tasks=[TaskExecution.create("t", "cap", True, True)],
            )
            for i in range(4)
        ]
        wf = Workflow.create("ctrl", "cap2", stages)
        (final,) = run_until_done(store, queue, reg, [wf], max_workers=6)
        ok = final.status == WorkflowStatus.SUCCEEDED and max_active == 2
        record("CTRL-FC19", ok, f"concurrency_limit=2 across 4 stages: status={final.status.name}, max_active={max_active}")
    finally:
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)


def check_fc06_limit_concurrent_pause_bypass() -> None:
    """FC-06: limitConcurrent=True (max=1) must NOT admit wf2 while wf1 is PAUSED."""
    tmpdir, store, queue = make_sqlite_env()
    in_step2 = 0
    max_in_step2 = 0
    lock = threading.Lock()
    s1_started = threading.Event()
    release_step2 = threading.Event()

    class GateTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            nonlocal in_step2, max_in_step2
            if stage.ref_id == "step1":
                s1_started.set()
                time.sleep(0.25)
                return TaskResult.success()
            with lock:
                in_step2 += 1
                max_in_step2 = max(max_in_step2, in_step2)
            try:
                release_step2.wait(timeout=1.0)
                return TaskResult.success()
            finally:
                with lock:
                    in_step2 -= 1

    try:
        reg = TaskRegistry()
        reg.register("gate", GateTask)
        proc = QueueProcessor(queue, store=store, task_registry=reg, config=QueueProcessorConfig(poll_frequency_ms=10, max_workers=4))
        orch = Orchestrator(queue)

        def mk(name: str) -> Workflow:
            w = Workflow.create(
                application="fc06",
                name=name,
                pipeline_config_id="cfg-single",
                stages=[
                    StageExecution(ref_id="step1", type="gate", name="step1", tasks=[TaskExecution.create("t1", "gate", True, True)]),
                    StageExecution(ref_id="step2", type="gate", name="step2", requisite_stage_ref_ids={"step1"}, tasks=[TaskExecution.create("t2", "gate", True, True)]),
                ],
            )
            w.limit_concurrent = True
            w.max_concurrent_executions = 1
            return w

        wf1, wf2 = mk("wf1"), mk("wf2")
        store.store(wf1)
        store.store(wf2)
        proc.start()
        try:
            orch.start(wf1)
            s1_started.wait(timeout=3.0)
            # Pause wf1 via public WorkflowStore.pause()
            store.pause(wf1.id, "auditor")
            orch.start(wf2)
            time.sleep(0.45)
            wf2_status_while_wf1_paused = store.retrieve(wf2.id).status.name
            # Resume wf1 and let both finish
            store.resume(wf1.id)
            time.sleep(0.4)
            release_step2.set()
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                if store.retrieve(wf1.id).status.is_complete and store.retrieve(wf2.id).status.is_complete:
                    break
                time.sleep(0.02)
        finally:
            proc.stop(wait=True)

        ok = wf2_status_while_wf1_paused == "BUFFERED" and max_in_step2 <= 1
        record(
            "FC-06",
            ok,
            f"limitConcurrent(max=1) with wf1 PAUSED: wf2_during_pause={wf2_status_while_wf1_paused} (expected BUFFERED), max_concurrent_in_step2={max_in_step2} (expected <=1)",
        )
    finally:
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)


def check_fc04_nofm_unreachable_behind_stopped() -> None:
    """FC-04: WCP-30 N-of-M join whose threshold becomes unreachable behind STOPPED must end TERMINAL."""
    tmpdir, store, queue = make_sqlite_env()
    try:
        reg = TaskRegistry()
        reg.register("emit", EmitTask)
        wf = Workflow.create(
            application="fc04",
            name="nofm-stopped",
            stages=[
                StageExecution(ref_id="a", type="emit", name="a", tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="b", type="emit", name="b", context={"stop": True}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="x", type="emit", name="x", context={"stop": True}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="c", type="emit", name="c", requisite_stage_ref_ids={"x"}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(
                    ref_id="join",
                    type="emit",
                    name="join",
                    join_type=JoinType.N_OF_M,
                    join_threshold=2,
                    requisite_stage_ref_ids={"a", "b", "c"},
                    tasks=[TaskExecution.create("t", "emit", True, True)],
                ),
            ],
        )
        (final,) = run_until_done(store, queue, reg, [wf])
        j = next(s for s in final.stages if s.ref_id == "join")
        ok = final.status == WorkflowStatus.TERMINAL and j.status == WorkflowStatus.TERMINAL
        record("FC-04", ok, f"N-of-M(2/3) with b=STOPPED & c behind x=STOPPED: wf={final.status.name}, join={j.status.name} (expected TERMINAL/TERMINAL)")
    finally:
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)


def check_fc07_reducers_with_merge_strict() -> None:
    """FC-07: output_reducers should resolve parallel key collisions even under STABILIZE_MERGE_STRICT=1."""
    tmpdir, store, queue = make_sqlite_env()
    old = os.environ.get("STABILIZE_MERGE_STRICT")
    os.environ["STABILIZE_MERGE_STRICT"] = "1"
    try:
        reg = TaskRegistry()
        reg.register("emit", EmitTask)
        wf = Workflow.create(
            application="fc07",
            name="strict-reducer",
            stages=[
                StageExecution(ref_id="a", type="emit", name="a", context={"out": {"score": 10}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="b", type="emit", name="b", context={"out": {"score": 20}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(
                    ref_id="join",
                    type="emit",
                    name="join",
                    join_type=JoinType.AND,
                    requisite_stage_ref_ids={"a", "b"},
                    output_reducers={"score": "sum"},
                    tasks=[TaskExecution.create("t", "emit", True, True)],
                ),
            ],
        )
        (final,) = run_until_done(store, queue, reg, [wf])
        j = next(s for s in final.stages if s.ref_id == "join")
        ok = final.status == WorkflowStatus.SUCCEEDED and j.context.get("score") == 30
        record("FC-07", ok, f"STABILIZE_MERGE_STRICT=1 + output_reducers={{'score':'sum'}}: wf={final.status.name}, join={j.status.name}, score={j.context.get('score')}")
    finally:
        if old is None:
            os.environ.pop("STABILIZE_MERGE_STRICT", None)
        else:
            os.environ["STABILIZE_MERGE_STRICT"] = old
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)


def check_fc08_reducers_multihop() -> None:
    """FC-08: output_reducers should combine outputs from multi-hop parallel branches, not only direct parents."""
    tmpdir, store, queue = make_sqlite_env()
    try:
        reg = TaskRegistry()
        reg.register("emit", EmitTask)
        wf = Workflow.create(
            application="fc08",
            name="multihop-reducer",
            stages=[
                StageExecution(ref_id="a1", type="emit", name="a1", context={"out": {"score": 10}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="a2", type="emit", name="a2", requisite_stage_ref_ids={"a1"}, context={"out": {"a_done": True}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="b1", type="emit", name="b1", context={"out": {"score": 20}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="b2", type="emit", name="b2", requisite_stage_ref_ids={"b1"}, context={"out": {"b_done": True}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(
                    ref_id="gather",
                    type="emit",
                    name="gather",
                    join_type=JoinType.AND,
                    requisite_stage_ref_ids={"a2", "b2"},
                    output_reducers={"score": "sum"},
                    tasks=[TaskExecution.create("t", "emit", True, True)],
                ),
            ],
        )
        (final,) = run_until_done(store, queue, reg, [wf])
        g = next(s for s in final.stages if s.ref_id == "gather")
        ok = final.status == WorkflowStatus.SUCCEEDED and g.context.get("score") == 30
        record("FC-08", ok, f"Multi-hop parallel output_reducers={{'score':'sum'}}: gather.context['score']={g.context.get('score')} (expected 30)")
    finally:
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)


def check_fc02_multimerge_skipped_first() -> None:
    """FC-02: WCP-8 Multi-Merge skipped on firing #1 must still fire for upstream #2 when enabled."""
    tmpdir, store, queue = make_sqlite_env()
    runs: list[str] = []

    class RecTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            runs.append(str(stage.context.get("allow")))
            return TaskResult.success(outputs={"ran": True})

    try:
        reg = TaskRegistry()
        reg.register("emit", EmitTask)
        reg.register("rec", RecTask)
        wf = Workflow.create(
            application="fc02",
            name="mm-skip",
            stages=[
                StageExecution(ref_id="a", type="emit", name="a", context={"out": {"allow": False}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="b", type="emit", name="b", context={"sleep": 0.2, "out": {"allow": True}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(
                    ref_id="m",
                    type="rec",
                    name="m",
                    join_type=JoinType.MULTI_MERGE,
                    requisite_stage_ref_ids={"a", "b"},
                    context={"stageEnabled": {"type": "expression", "expression": "allow == True"}},
                    tasks=[TaskExecution.create("t", "rec", True, True)],
                ),
            ],
        )
        (final,) = run_until_done(store, queue, reg, [wf])
        m = next(s for s in final.stages if s.ref_id == "m")
        ok = len(runs) == 1 and m.status == WorkflowStatus.SUCCEEDED
        record("FC-02", ok, f"WCP-8 Multi-Merge skipped on fast upstream A, enabled on slow upstream B: runs={runs}, m.status={m.status.name}")
    finally:
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)


def check_fc03_multimerge_premature_downstream() -> None:
    """FC-03: Downstream of WCP-8 Multi-Merge should not run before slow upstream's firing (or should run per firing)."""
    tmpdir, store, queue = make_sqlite_env()
    events: list[str] = []

    class TraceTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            if stage.ref_id == "m":
                events.append(f"m:{stage.context.get('branch')}")
                return TaskResult.success(outputs={"last_branch": stage.context.get("branch")})
            events.append(f"d:{stage.context.get('last_branch')}")
            return TaskResult.success()

    try:
        reg = TaskRegistry()
        reg.register("emit", EmitTask)
        reg.register("tr", TraceTask)
        wf = Workflow.create(
            application="fc03",
            name="mm-down",
            stages=[
                StageExecution(ref_id="a", type="emit", name="a", context={"out": {"branch": "A"}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="b", type="emit", name="b", context={"sleep": 0.25, "out": {"branch": "B"}}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="m", type="tr", name="m", join_type=JoinType.MULTI_MERGE, requisite_stage_ref_ids={"a", "b"}, tasks=[TaskExecution.create("t", "tr", True, True)]),
                StageExecution(ref_id="d", type="tr", name="d", requisite_stage_ref_ids={"m"}, tasks=[TaskExecution.create("t", "tr", True, True)]),
            ],
        )
        (final,) = run_until_done(store, queue, reg, [wf])
        d_events = [e for e in events if e.startswith("d:")]
        # Either d waits for both firings (seeing B) or runs twice (seeing both A and B); seeing only A before m:B is premature!
        ok = any(e == "d:B" for e in d_events)
        record("FC-03", ok, f"WCP-8 Multi-Merge downstream trace={events} (d never saw firing m:B -> {d_events})")
    finally:
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)


def check_fc01_fc09_fc10_fc16_fc20() -> None:
    """FC-01 (WCP-14), FC-09 (milestone typo), FC-10 (WCP-28/29), FC-16 (launcher context), FC-20 (subwf recursion)."""
    # FC-01: MultiInstanceBuilder.create_from_context reads static parent.context at build time
    parent = StageExecution(ref_id="p", type="emit", name="p", context={}, tasks=[])
    built = MultiInstanceBuilder.create_from_context(parent_stage=parent, count_key="num_items", instance_type="emit")
    record("FC-01", len(built) > 0, f"MultiInstanceBuilder.create_from_context with runtime-populated key built {len(built)} stages at construction (WCP-13 build-time only, not WCP-14 runtime)")

    # FC-09: Workflow.create accepts nonexistent milestone_ref_id without ValueError
    raised = False
    try:
        Workflow.create(
            application="fc09",
            name="bad-milestone",
            stages=[
                StageExecution(ref_id="a", type="emit", name="a", tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(
                    ref_id="b",
                    type="emit",
                    name="b",
                    milestone_ref_id="typo_nonexistent_stage",
                    milestone_status="SUCCEEDED",
                    tasks=[TaskExecution.create("t", "emit", True, True)],
                ),
            ],
        )
    except ValueError:
        raised = True
    record("FC-09", raised, f"Workflow.create(milestone_ref_id='typo_nonexistent_stage') raised ValueError={raised} (expected True)")

    # FC-10: WCP-29 Cancelling Discriminator (_join_cancelling=True) does not cancel slower branch
    tmpdir, store, queue = make_sqlite_env()
    try:
        reg = TaskRegistry()
        reg.register("emit", EmitTask)
        wf = Workflow.create(
            application="fc10",
            name="cancel-disc",
            stages=[
                StageExecution(ref_id="fast", type="emit", name="fast", tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(ref_id="slow", type="emit", name="slow", context={"sleep": 0.35}, tasks=[TaskExecution.create("t", "emit", True, True)]),
                StageExecution(
                    ref_id="disc",
                    type="emit",
                    name="disc",
                    join_type=JoinType.DISCRIMINATOR,
                    requisite_stage_ref_ids={"fast", "slow"},
                    context={"_join_cancelling": True},
                    tasks=[TaskExecution.create("t", "emit", True, True)],
                ),
            ],
        )
        (final,) = run_until_done(store, queue, reg, [wf])
        slow_st = next(s for s in final.stages if s.ref_id == "slow").status.name
        record("FC-10", slow_st == "CANCELED", f"Discriminator with _join_cancelling=True: slow.status={slow_st} (expected CANCELED per WCP-29)")
    finally:
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)

    # FC-16: WorkflowLauncher.parse_execution drops top-level config["context"]
    tmpdir, store, queue = make_sqlite_env()
    try:
        launcher = WorkflowLauncher(store, queue)
        parsed = launcher.parse_execution(
            {
                "application": "fc16",
                "name": "ctx-drop",
                "context": {"_max_jumps": 3, "env": "prod"},
                "stages": [{"ref_id": "s1", "type": "emit", "name": "s1", "tasks": [{"name": "t", "implementing_class": "emit"}]}],
            }
        )
        ok = parsed.context.get("_max_jumps") == 3 and parsed.context.get("env") == "prod"
        record("FC-16", ok, f"WorkflowLauncher.parse_execution() preserved top-level context: {parsed.context} (expected {{'_max_jumps': 3, 'env': 'prod'}})")
    finally:
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)

    # FC-20: SubWorkflowTask lets child stage override parent _max_recursion_depth upward
    tmpdir, store, queue = make_sqlite_env()
    try:
        reg = TaskRegistry()
        reg.register("emit", EmitTask)
        reg.register("sub_workflow", SubWorkflowTask)
        child_stage_def = stage_to_definition(
            StageExecution(ref_id="c1", type="emit", name="c1", tasks=[TaskExecution.create("t", "emit", True, True)])
        )
        wf = Workflow.create(
            application="fc20",
            name="subwf-depth",
            context={"_recursion_depth": 2, "_max_recursion_depth": 1},
            stages=[
                StageExecution(
                    ref_id="s1",
                    type="sub_workflow",
                    name="s1",
                    context={
                        "_max_recursion_depth": 99,  # child tries to raise parent's cap!
                        "_sub_workflow_config": {
                            "application": "fc20",
                            "name": "child",
                            "stages": [child_stage_def],
                        },
                    },
                    tasks=[TaskExecution.create("t", "sub_workflow", True, True)],
                )
            ],
        )
        (final,) = run_until_done(store, queue, reg, [wf])
        ok = final.status == WorkflowStatus.TERMINAL
        record("FC-20", ok, f"SubWorkflowTask depth=2 vs workflow cap=1, stage cap=99: wf={final.status.name} (expected TERMINAL)")
    finally:
        get_connection_manager().close_all()
        shutil.rmtree(tmpdir, ignore_errors=True)


def check_pg_signal_races() -> None:
    """FC-17 (STABILIZE_SIGNAL_BUFFER_MAX concurrent bypass) & FC-12 (signal racing stage completion)."""
    admin_dsn = os.environ.get("STABILIZE_AUDIT_PG_ADMIN_DSN")
    if not admin_dsn:
        print("[SKIP] FC-17/FC-12: set STABILIZE_AUDIT_PG_ADMIN_DSN to run PostgreSQL signal-race probes")
        return
    import psycopg
    from stabilize import PostgresQueue, PostgresWorkflowStore

    cli = os.environ.get("STABILIZE_CLI", shutil.which("stabilize") or "stabilize")
    base = admin_dsn.rsplit("/", 1)[0]
    with psycopg.connect(admin_dsn, autocommit=True) as c, c.cursor() as cur:
        cur.execute("DROP DATABASE IF EXISTS audit01_fc_pg WITH (FORCE)")
        cur.execute("CREATE DATABASE audit01_fc_pg")
    dsn = f"{base}/audit01_fc_pg"
    subprocess.run([cli, "mg-up", "--db-url", dsn], check=True, capture_output=True)

    old_max = os.environ.get("STABILIZE_SIGNAL_BUFFER_MAX")
    os.environ["STABILIZE_SIGNAL_BUFFER_MAX"] = "2"
    try:
        # FC-17: 8 concurrent SignalStage deliveries against signal_buffer_max=2
        reg = TaskRegistry()
        reg.register("emit", EmitTask)
        store = PostgresWorkflowStore(dsn)
        queue = PostgresQueue(dsn)
        proc = QueueProcessor(queue, store=store, task_registry=reg, config=QueueProcessorConfig(poll_frequency_ms=5, max_workers=8))
        wf = Workflow.create(
            application="fc17",
            name="sig-cap",
            stages=[StageExecution(ref_id="s1", type="emit", name="s1", tasks=[TaskExecution.create("t", "emit", True, True)])],
        )
        store.store(wf)
        for i in range(8):
            queue.push(SignalStage(execution_type="PIPELINE", execution_id=wf.id, stage_id=wf.stages[0].id, signal_name=f"sig-{i}", signal_data={"i": i}, persistent=True))
        proc.start()
        time.sleep(0.8)
        proc.stop(wait=True)
        buffered = store.pending_signal_count(wf.id, "s1")
        record("FC-17", buffered <= 2, f"STABILIZE_SIGNAL_BUFFER_MAX=2 under 8 concurrent workers: buffered={buffered} rows (expected <=2)")

        # FC-12: Persistent SignalStage racing with stage completion leaves unconsumed row on SUCCEEDED stage
        os.environ["STABILIZE_SIGNAL_BUFFER_MAX"] = "100"
        proc2 = QueueProcessor(queue, store=store, task_registry=reg, config=QueueProcessorConfig(poll_frequency_ms=5, max_workers=8))
        orch = Orchestrator(queue)
        proc2.start()
        leaked = 0
        try:
            stage_ids: list[tuple[str, str]] = []
            for i in range(40):
                w = Workflow.create(
                    application="fc12",
                    name=f"race-{i}",
                    stages=[StageExecution(ref_id="s1", type="emit", name="s1", context={"sleep": 0.01}, tasks=[TaskExecution.create("t", "emit", True, True)])],
                )
                store.store(w)
                orch.start(w)
                time.sleep(0.012)
                queue.push(SignalStage(execution_type="PIPELINE", execution_id=w.id, stage_id=w.stages[0].id, signal_name="late", signal_data={}, persistent=True))
                stage_ids.append((w.id, w.stages[0].id))
            deadline = time.monotonic() + 12.0
            while time.monotonic() < deadline:
                if all(store.retrieve_execution_summary(wid).status.is_complete for wid, _ in stage_ids):
                    break
                time.sleep(0.05)
            time.sleep(0.3)
        finally:
            proc2.stop(wait=True)
        for wid, sid in stage_ids:
            if store.retrieve_execution_summary(wid).status == WorkflowStatus.SUCCEEDED:
                leaked += store.pending_signal_count(wid, "s1")
        record("FC-12", leaked == 0, f"Persistent signals racing stage completion across 40 trials: {leaked} unconsumed row(s) left on SUCCEEDED stages")
        get_connection_manager().close_all()
    finally:
        if old_max is None:
            os.environ.pop("STABILIZE_SIGNAL_BUFFER_MAX", None)
        else:
            os.environ["STABILIZE_SIGNAL_BUFFER_MAX"] = old_max
        with psycopg.connect(admin_dsn, autocommit=True) as c, c.cursor() as cur:
            cur.execute("DROP DATABASE IF EXISTS audit01_fc_pg WITH (FORCE)")


def main() -> int:
    print(f"=== Audit-01 Probe 01: Flow Control (stabilize=={stabilize.__version__}) ===")
    check_control_concurrency_limit()
    check_fc06_limit_concurrent_pause_bypass()
    check_fc04_nofm_unreachable_behind_stopped()
    check_fc07_reducers_with_merge_strict()
    check_fc08_reducers_multihop()
    check_fc02_multimerge_skipped_first()
    check_fc03_multimerge_premature_downstream()
    check_fc01_fc09_fc10_fc16_fc20()
    check_pg_signal_races()
    failed = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"Summary: {len(RESULTS) - len(failed)} PASS, {len(failed)} FAIL")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
