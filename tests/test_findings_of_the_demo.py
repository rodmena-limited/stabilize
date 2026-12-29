"""A resume without a store, the table of the circuit breakers, lease owners and reducer names (#179)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from stabilize import JoinType, Orchestrator, StageExecution, TaskResult, Workflow
from stabilize.models.status import WorkflowStatus
from stabilize.models.task import TaskExecution
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import ResumeStage
from stabilize.reducers import register_reducer
from stabilize.tasks.interface import Task
from stabilize.tasks.registry import TaskRegistry
from tests.audit_support import make_processor, stage, start
from tests.log_capture import captured
from tests.mg_support import clean_env, output, scratch_database, stabilize

TABLE = "rc_circuit_breakers"


class Ok(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success()


@pytest.mark.parametrize("held", ["fresh", "stale"])
def test_a_resume_that_can_do_nothing_is_refused(file_repository: WorkflowStore, file_queue: Queue, held: str) -> None:
    created = start(file_repository, file_queue, [stage("a", ["ok"])])
    file_repository.pause(created.id, "ops")
    given = file_repository.retrieve(created.id) if held == "fresh" else created

    with pytest.raises(RuntimeError, match="store"):
        Orchestrator(file_queue).unpause(given)

    assert file_repository.retrieve(created.id).status == WorkflowStatus.PAUSED
    Orchestrator(file_queue, store=file_repository).unpause(given)
    make_processor(file_repository, file_queue, {"ok": Ok}).process_all(timeout=20.0)
    assert file_repository.retrieve(created.id).status == WorkflowStatus.SUCCEEDED


def test_a_resume_without_a_store_still_sends_a_message_for_each_paused_stage(file_queue: Queue) -> None:
    workflow = Workflow.create(application="demo", name="paused", stages=[stage("a", ["ok"]), stage("b", ["ok"])])
    workflow.status = WorkflowStatus.PAUSED
    workflow.stages[0].status = WorkflowStatus.PAUSED

    Orchestrator(file_queue).unpause(workflow)

    message = file_queue.poll_one()
    assert isinstance(message, ResumeStage)
    assert message.stage_id == workflow.stages[0].id
    file_queue.ack(message)
    assert file_queue.poll_one() is None


def test_a_running_workflow_with_a_store_is_left_alone(file_repository: WorkflowStore, file_queue: Queue) -> None:
    created = start(file_repository, file_queue, [stage("a", ["ok"])])
    before = file_queue.size()

    Orchestrator(file_queue, store=file_repository).unpause(created)

    assert file_queue.size() == before


def test_the_command_that_mg_up_prints_creates_the_table(postgres_container: Any) -> None:
    psycopg = pytest.importorskip("psycopg")
    with scratch_database(postgres_container, "mgrc") as url:
        first = stabilize("mg-up", "--db-url", url)
        assert first.returncode == 0, output(first)
        assert TABLE in first.stdout
        lines = [line.strip() for line in first.stdout.splitlines() if "resilient-circuit-cli" in line]
        assert len(lines) == 1, first.stdout
        with psycopg.connect(url) as conn:
            role = conn.execute("SELECT current_user").fetchone()[0]
        command = lines[0].replace("<database URL>", url).replace("<role of the workers>", role)
        assert "<" not in command
        path = f"{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}"
        created = subprocess.run(
            ["bash", "-c", command],
            capture_output=True,
            text=True,
            env=clean_env({"PATH": path}),
            timeout=120,
            stdin=subprocess.DEVNULL,
        )
        assert created.returncode == 0, created.stdout + created.stderr

        second = stabilize("mg-up", "--db-url", url)

        assert second.returncode == 0, output(second)
        assert TABLE not in second.stdout
        _no_fallback(url)


def _no_fallback(url: str) -> None:
    from stabilize.resilience.circuits import _create_storage

    with captured() as records:
        storage = _create_storage(url)
    assert type(storage).__name__ == "PostgresStorage", [record.getMessage() for record in records]


def test_the_owner_of_a_lease_starts_with_the_worker_id(
    postgres_container: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("psycopg")
    from stabilize.handlers import RunTaskHandler
    from stabilize.persistence.pool_options import PoolOptions
    from stabilize.persistence.postgres import PostgresWorkflowStore
    from stabilize.queue.postgres import PostgresQueue

    monkeypatch.setenv("STABILIZE_TASK_LEASE", "1")
    with scratch_database(postgres_container, "mglease") as url:
        assert stabilize("mg-up", "--db-url", url).returncode == 0
        options = PoolOptions(worker_id="acme-w00")
        store = PostgresWorkflowStore(url, options=options)
        named = PostgresQueue(url, options=options)
        plain = PostgresQueue(url)
        try:
            handlers = [RunTaskHandler(queue, store, TaskRegistry()) for queue in (named, named, plain)]
            owners = [handler.task_lease.owner for handler in handlers if handler.task_lease is not None]
            for handler in handlers:
                if handler.task_lease is not None:
                    handler.task_lease.close()
        finally:
            for part in (named, plain, store):
                part.close()
    assert len(set(owners)) == 3, owners
    assert owners[0].startswith("acme-w00-")
    assert owners[1].startswith("acme-w00-")
    assert owners[2].startswith("worker-")


def _gathering(reducer: str) -> list[StageExecution]:
    gather = StageExecution(
        ref_id="gather",
        type="gather",
        name="gather",
        join_type=JoinType.AND,
        requisite_stage_ref_ids={"a", "b"},
        output_reducers={"reports": reducer},
        tasks=[TaskExecution.create("gather", "ok", stage_start=True, stage_end=True)],
    )
    return [stage("a", ["ok"]), stage("b", ["ok"]), gather]


@pytest.mark.parametrize("make", [Workflow.create, Workflow.create_orchestration])
def test_an_unknown_reducer_is_named_when_the_workflow_is_created(make: Any) -> None:
    with captured() as records:
        made = make(application="demo", name="typo", stages=_gathering("colect"))

    told = [record.getMessage() for record in records]
    assert len(told) == 1, told
    for part in ("gather", "'colect'", "'reports'", "Did you mean 'collect'", "register_reducer"):
        assert part in told[0]
    assert len(made.stages) == 3


@pytest.mark.parametrize("reducer", ["collect", "extend", "sum", "last", "of_the_project"])
def test_a_known_reducer_is_not_mentioned(reducer: str) -> None:
    from stabilize import reducers

    register_reducer("of_the_project", lambda values: values[0])
    try:
        with captured() as records:
            Workflow.create(application="demo", name="known", stages=_gathering(reducer))
    finally:
        reducers._CUSTOM_REDUCERS.pop("of_the_project")

    assert records == []
