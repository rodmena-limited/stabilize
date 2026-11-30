from __future__ import annotations

import threading
import time
from typing import Any

import pytest

from stabilize import StageExecution, TaskResult
from stabilize.handlers.run_task.lease import build_task_lease
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.persistence.task_lease import TaskLeaseManager
from stabilize.queue import Queue
from stabilize.tasks.interface import Task
from tests.audit_support import drive, make_processor, stage, start

STARTED = threading.Event()
RELEASE = threading.Event()
NO_CLOSE = "TaskLeaseManager has no close"


class Long(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        STARTED.set()
        RELEASE.wait(timeout=30)
        return TaskResult.success()


def _closed(manager: Any) -> None:
    close = getattr(manager, "close", None)
    if callable(close):
        close()


def test_a_held_lease_stays_held_past_its_ttl_until_it_is_released(file_repository: WorkflowStore) -> None:
    holder = TaskLeaseManager(file_repository, owner="holder", ttl_seconds=1.0)
    other = TaskLeaseManager(file_repository, owner="other", ttl_seconds=1.0)
    task_id = f"lease-{time.monotonic_ns()}"
    try:
        assert holder.acquire(task_id) is True
        assert other.acquire(task_id) is False
        time.sleep(2.6)
        taken = other.acquire(task_id)
        assert taken is False, "another owner acquired a lease 2.6 s after it was taken with a 1 s TTL and not released"
        holder.release(task_id)
        assert other.acquire(task_id) is True
    finally:
        other.release(task_id)
        holder.release(task_id)
        _closed(holder)
        _closed(other)


def test_a_lease_whose_holder_stopped_can_be_taken_after_the_ttl(file_repository: WorkflowStore) -> None:
    holder = TaskLeaseManager(file_repository, owner="holder", ttl_seconds=1.0)
    other = TaskLeaseManager(file_repository, owner="other", ttl_seconds=1.0)
    task_id = f"lease-{time.monotonic_ns()}"
    try:
        assert hasattr(holder, "close"), NO_CLOSE
        assert holder.acquire(task_id) is True
        holder.close()
        assert other.acquire(task_id) is False
        time.sleep(1.4)
        assert other.acquire(task_id) is True
    finally:
        other.release(task_id)
        _closed(other)


def test_the_lease_of_a_task_that_runs_longer_than_the_ttl_is_not_taken_while_it_runs(
    file_repository: WorkflowStore, file_queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STABILIZE_TASK_LEASE", "1")
    monkeypatch.setenv("STABILIZE_TASK_LEASE_TTL_SECONDS", "1")
    STARTED.clear()
    RELEASE.clear()
    wf = start(file_repository, file_queue, [stage("long", ["long"])])
    processor = make_processor(file_repository, file_queue, {"long": Long})
    other = TaskLeaseManager(file_repository, owner="other", ttl_seconds=1.0)
    task_id = wf.stages[0].tasks[0].id
    finished: list[Any] = []
    driver = threading.Thread(
        target=lambda: finished.append(drive(processor, file_repository, wf.id, timeout=30.0, idle=3.0))
    )
    driver.start()
    try:
        assert STARTED.wait(timeout=15), "the task did not start"
        assert other.acquire(task_id) is False
        time.sleep(2.6)
        taken = other.acquire(task_id)
    finally:
        RELEASE.set()
        driver.join(timeout=30)
    try:
        assert taken is False, "another worker took the lease of a task that had run 2.6 s under a 1 s TTL"
        assert finished and finished[0].status == WorkflowStatus.SUCCEEDED
        assert other.acquire(task_id) is True
    finally:
        other.release(task_id)
        _closed(other)


def test_the_default_lease_ttl_is_300_seconds(file_repository: WorkflowStore, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_TASK_LEASE", "1")
    monkeypatch.delenv("STABILIZE_TASK_LEASE_TTL_SECONDS", raising=False)
    lease = build_task_lease(file_repository)
    assert lease is not None
    try:
        assert lease.ttl_ms == 300_000, f"the default lease TTL is {lease.ttl_ms // 1000} s"
    finally:
        _closed(lease)
