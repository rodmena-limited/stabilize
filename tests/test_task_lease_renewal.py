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
TTL = 3.0
HELD = 4.0


class Long(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        STARTED.set()
        RELEASE.wait(timeout=30)
        return TaskResult.success()


def _closed(manager: Any) -> None:
    close = getattr(manager, "close", None)
    if callable(close):
        close()


def _recorded_renewals(monkeypatch: pytest.MonkeyPatch) -> list[tuple[float, float, Any]]:
    renewals: list[tuple[float, float, Any]] = []
    began = time.monotonic()
    real = getattr(TaskLeaseManager, "renew", None)

    def renew(self: Any, task_id: str) -> Any:
        started = time.monotonic()
        kept: Any = "raised"
        try:
            kept = real(self, task_id)  # type: ignore[misc]
            return kept
        finally:
            renewals.append((round(started - began, 2), round(time.monotonic() - started, 2), kept))

    if real is not None:
        monkeypatch.setattr(TaskLeaseManager, "renew", renew)
    return renewals


def _told(renewals: list[tuple[float, float, Any]], waited: float) -> str:
    return (
        f"the wait took {waited:.2f} s and the holder made {len(renewals)} renewals "
        f"(started at, took, kept the lease): {renewals}"
    )


def test_a_held_lease_stays_held_past_its_ttl_until_it_is_released(
    file_repository: WorkflowStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    renewals = _recorded_renewals(monkeypatch)
    holder = TaskLeaseManager(file_repository, owner="holder", ttl_seconds=TTL)
    other = TaskLeaseManager(file_repository, owner="other", ttl_seconds=TTL)
    task_id = f"lease-{time.monotonic_ns()}"
    try:
        assert holder.acquire(task_id) is True
        assert other.acquire(task_id) is False
        began = time.monotonic()
        time.sleep(HELD)
        taken = other.acquire(task_id)
        waited = time.monotonic() - began
        assert taken is False, (
            f"another owner acquired a lease {HELD} s after it was taken with a {TTL} s TTL and not released; "
            + _told(renewals, waited)
        )
        holder.release(task_id)
        assert other.acquire(task_id) is True
    finally:
        other.release(task_id)
        holder.release(task_id)
        _closed(holder)
        _closed(other)


def test_a_lease_whose_holder_stopped_can_be_taken_after_the_ttl(file_repository: WorkflowStore) -> None:
    holder = TaskLeaseManager(file_repository, owner="holder", ttl_seconds=TTL)
    other = TaskLeaseManager(file_repository, owner="other", ttl_seconds=TTL)
    task_id = f"lease-{time.monotonic_ns()}"
    try:
        assert hasattr(holder, "close"), NO_CLOSE
        assert holder.acquire(task_id) is True
        holder.close()
        assert other.acquire(task_id) is False
        time.sleep(TTL + 0.4)
        assert other.acquire(task_id) is True
    finally:
        other.release(task_id)
        _closed(other)


def test_the_lease_of_a_task_that_runs_longer_than_the_ttl_is_not_taken_while_it_runs(
    file_repository: WorkflowStore, file_queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STABILIZE_TASK_LEASE", "1")
    monkeypatch.setenv("STABILIZE_TASK_LEASE_TTL_SECONDS", str(TTL))
    renewals = _recorded_renewals(monkeypatch)
    STARTED.clear()
    RELEASE.clear()
    wf = start(file_repository, file_queue, [stage("long", ["long"])])
    processor = make_processor(file_repository, file_queue, {"long": Long})
    other = TaskLeaseManager(file_repository, owner="other", ttl_seconds=TTL)
    task_id = wf.stages[0].tasks[0].id
    waited = 0.0
    finished: list[Any] = []
    driver = threading.Thread(
        target=lambda: finished.append(drive(processor, file_repository, wf.id, timeout=30.0, idle=3.0))
    )
    driver.start()
    try:
        assert STARTED.wait(timeout=15), "the task did not start"
        assert other.acquire(task_id) is False
        began = time.monotonic()
        time.sleep(HELD)
        taken = other.acquire(task_id)
        waited = time.monotonic() - began
    finally:
        RELEASE.set()
        driver.join(timeout=30)
    try:
        assert taken is False, (
            f"another worker took the lease of a task that had run {HELD} s under a {TTL} s TTL; "
            + _told(renewals, waited)
        )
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
