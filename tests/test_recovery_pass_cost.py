from __future__ import annotations

import threading
import time
from typing import Any

import pytest

from stabilize import StageExecution, TaskResult, Workflow
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.recovery import WorkflowRecovery
from stabilize.tasks.interface import Task
from tests.audit_support import make_processor, stage, start

WORKFLOWS = 40
PAGE = 15
PAGES = 3
STATEMENTS_PER_PAGE = 8


class Suspend(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.suspend()


class Done(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success()


TASKS = {"suspend": Suspend, "done": Done}


def _settle(processor: Any, quiet: float = 0.6, limit: float = 90.0) -> None:
    deadline = time.monotonic() + limit
    last = time.monotonic()
    while time.monotonic() < deadline and time.monotonic() - last < quiet:
        message = processor.queue.poll_one()
        if message is None:
            time.sleep(0.02)
            continue
        last = time.monotonic()
        processor._handle_message(message)
        processor.queue.ack(message)


def _waiting(repository: WorkflowStore, queue: Queue, kind: str, count: int = WORKFLOWS) -> tuple[Any, list[Workflow]]:
    processor = make_processor(repository, queue, TASKS)
    workflows = []
    for _ in range(count):
        if kind == "timer":
            first = stage("wait", ["timer"], context={"duration_seconds": 21600})
        else:
            first = stage("wait", ["suspend"])
        workflows.append(start(repository, queue, [first, stage("then", ["done"], needs={"wait"})]))
    _settle(processor)
    return processor, workflows


def _count_loads(monkeypatch: pytest.MonkeyPatch, repository: WorkflowStore) -> list[str]:
    loads: list[str] = []
    real = repository.retrieve

    def retrieve(execution_id: str) -> Workflow:
        loads.append(execution_id)
        return real(execution_id)

    monkeypatch.setattr(repository, "retrieve", retrieve)
    return loads


def _sweep(repository: WorkflowStore, queue: Queue, ids: set[str], **kwargs: Any) -> dict[str, str]:
    recovery = WorkflowRecovery(repository, queue, **kwargs)
    recovery.page_size = PAGE
    return {r.workflow_id: r.status for r in recovery.recover_pending_workflows() if r.workflow_id in ids}


@pytest.mark.parametrize("kind", ["timer", "suspended"])
def test_a_pass_over_waiting_workflows_loads_none_of_them_one_by_one(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    _, workflows = _waiting(repository, queue, kind)
    ids = {wf.id for wf in workflows}
    waiting = WorkflowStatus.RUNNING if kind == "timer" else WorkflowStatus.SUSPENDED
    assert {repository.retrieve(i).stages[0].status for i in ids} == {waiting}
    loads = _count_loads(monkeypatch, repository)
    statuses = _sweep(repository, queue, ids)
    assert set(statuses) == ids
    assert set(statuses.values()) == {"skipped"}
    assert len(loads) == 0, f"a pass over {len(ids)} waiting workflows loaded {len(loads)} one by one"


def test_a_pass_loads_only_the_workflows_it_has_to_recover(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    processor, workflows = _waiting(repository, queue, "timer")
    ids = {wf.id for wf in workflows}
    lost = {wf.id for wf in workflows[::17]}
    assert len(lost) == 3
    for workflow_id in lost:
        assert queue.purge_workflow(workflow_id) >= 1
    loads = _count_loads(monkeypatch, repository)
    statuses = _sweep(repository, queue, ids)
    assert {i for i, status in statuses.items() if status == "recovered"} == lost
    assert {status for i, status in statuses.items() if i not in lost} == {"skipped"}
    assert sorted(loads) == sorted(lost), f"a pass with 3 workflows to recover loaded {len(loads)} one by one"
    for workflow_id in lost:
        assert queue.has_pending_message_for_execution(workflow_id)


def test_a_pass_reports_idle_workflows_stale_without_loading_them(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, workflows = _waiting(repository, queue, "suspended")
    ids = {wf.id for wf in workflows}
    time.sleep(0.05)
    loads = _count_loads(monkeypatch, repository)
    statuses = _sweep(repository, queue, ids, max_recovery_age_hours=0.01 / 3600)
    assert set(statuses.values()) == {"stale"}
    assert len(loads) == 0, f"a pass over {len(ids)} idle workflows loaded {len(loads)} one by one"


def test_a_pass_on_postgres_issues_a_bounded_number_of_statements(
    backend: str, repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    if backend != "postgres":
        pytest.skip("statements are counted at psycopg")
    import psycopg

    _, workflows = _waiting(repository, queue, "timer")
    ids = {wf.id for wf in workflows}
    counted: list[int] = []
    real = psycopg.Cursor.execute

    def execute(self: Any, query: Any, *args: Any, **kwargs: Any) -> Any:
        counted.append(1)
        return real(self, query, *args, **kwargs)

    monkeypatch.setattr(psycopg.Cursor, "execute", execute)
    try:
        statuses = _sweep(repository, queue, ids)
    finally:
        monkeypatch.setattr(psycopg.Cursor, "execute", real)
    assert set(statuses.values()) == {"skipped"}
    budget = STATEMENTS_PER_PAGE * PAGES + 2
    assert len(counted) > 0
    assert len(counted) <= budget, (
        f"a pass over {len(ids)} waiting workflows in {PAGES} pages issued {len(counted)} statements, "
        f"over the budget of {budget}"
    )


def test_start_polls_while_the_first_recovery_pass_is_still_running(
    file_repository: WorkflowStore, file_queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = threading.Event()
    release = threading.Event()
    passes: list[int] = []
    real = WorkflowRecovery.recover_pending_workflows

    def slow_pass(self: WorkflowRecovery, *args: Any, **kwargs: Any) -> Any:
        passes.append(1)
        entered.set()
        release.wait(timeout=30)
        return real(self, *args, **kwargs)

    monkeypatch.setattr(WorkflowRecovery, "recover_pending_workflows", slow_pass)
    processor = make_processor(file_repository, file_queue, TASKS)
    processor.config.recover_on_start = True
    starter = threading.Thread(target=processor.start, name="starter")
    starter.start()
    try:
        assert entered.wait(timeout=10), "the first recovery pass did not begin at start"
        starter.join(timeout=3)
        returned = not starter.is_alive()
        wf = start(file_repository, file_queue, [stage("only", ["done"])])
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline and not file_repository.retrieve(wf.id).status.is_complete:
            time.sleep(0.05)
        finished = file_repository.retrieve(wf.id).status
        assert returned, "start() waited for the first recovery pass to finish"
        assert finished == WorkflowStatus.SUCCEEDED, (
            f"a workflow started during the first recovery pass was {finished.name} after 8 s"
        )
        assert passes == [1]
    finally:
        release.set()
        starter.join(timeout=10)
        processor.stop(wait=True)
    assert passes == [1]
