from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Callable
from typing import Any

from stabilize.persistence.store import WorkflowStore
from stabilize.persistence.task_lease import TaskLeaseManager

TTL = 2.0
WAIT = 2.5
NO_RENEW = "TaskLeaseManager has no renew"


def _stop_renewing(*managers: Any) -> None:
    for manager in managers:
        close = getattr(manager, "close", None)
        if callable(close):
            close()


def _hold_the_lease_row(manager: Any, task_id: str, holding: threading.Event, release: threading.Event) -> None:
    if manager._backend == "sqlite":
        path = manager._sqlite_connection().execute("PRAGMA database_list").fetchone()[2]
        holder = sqlite3.connect(path, isolation_level=None, timeout=30)
        holder.execute("BEGIN IMMEDIATE")
        holding.set()
        release.wait(timeout=30)
        holder.rollback()
        holder.close()
        return
    with manager._pool().connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 AS held FROM task_leases WHERE task_id = %(id)s FOR UPDATE", {"id": task_id})
            if cur.fetchone() is not None:
                holding.set()
            release.wait(timeout=30)
        conn.rollback()


def _after_waiting_for_the_lease_row(manager: Any, task_id: str, action: Callable[[], Any]) -> Any:
    holding = threading.Event()
    release = threading.Event()
    holder = threading.Thread(target=_hold_the_lease_row, args=(manager, task_id, holding, release))
    holder.start()
    result: list[Any] = []
    try:
        assert holding.wait(timeout=15), "the lease row was not locked"
        worker = threading.Thread(target=lambda: result.append(action()))
        worker.start()
        time.sleep(WAIT)
        still_waiting = worker.is_alive()
    finally:
        release.set()
        holder.join(timeout=30)
    worker.join(timeout=30)
    assert still_waiting, "the lease write did not wait for the lock"
    assert not worker.is_alive()
    return result[0]


def _an_expired_lease(store: WorkflowStore, task_id: str) -> None:
    earlier = TaskLeaseManager(store, owner="earlier", ttl_seconds=0.2)
    assert earlier.acquire(task_id) is True
    _stop_renewing(earlier)
    time.sleep(0.4)


def test_a_lease_acquired_after_waiting_for_its_row_runs_one_ttl_from_when_it_was_written(
    file_repository: WorkflowStore,
) -> None:
    task_id = f"lease-{time.monotonic_ns()}"
    _an_expired_lease(file_repository, task_id)
    taker = TaskLeaseManager(file_repository, owner="taker", ttl_seconds=TTL)
    other = TaskLeaseManager(file_repository, owner="other", ttl_seconds=TTL)
    try:
        acquired = _after_waiting_for_the_lease_row(taker, task_id, lambda: taker.acquire(task_id))
        _stop_renewing(taker)
        taken = other.acquire(task_id)
        assert acquired is True
        assert taken is False, (
            f"a lease acquired after a {WAIT} s wait for its row had already ended under a {TTL} s TTL"
        )
        time.sleep(TTL + 0.3)
        assert other.acquire(task_id) is True, "a lease nothing renewed never ended"
    finally:
        other.release(task_id)
        taker.release(task_id)
        _stop_renewing(taker, other)


def test_a_lease_renewed_after_waiting_for_its_row_runs_one_ttl_from_when_it_was_written(
    file_repository: WorkflowStore,
) -> None:
    task_id = f"lease-{time.monotonic_ns()}"
    holder = TaskLeaseManager(file_repository, owner="holder", ttl_seconds=TTL)
    other = TaskLeaseManager(file_repository, owner="other", ttl_seconds=TTL)
    try:
        assert hasattr(holder, "renew"), NO_RENEW
        assert holder.acquire(task_id) is True
        _stop_renewing(holder)
        renewed = _after_waiting_for_the_lease_row(holder, task_id, lambda: holder.renew(task_id))
        taken = other.acquire(task_id)
        assert renewed is True
        assert taken is False, (
            f"a lease renewed after a {WAIT} s wait for its row had already ended under a {TTL} s TTL"
        )
        time.sleep(TTL + 0.3)
        assert other.acquire(task_id) is True, "a renewed lease nothing renewed again never ended"
    finally:
        other.release(task_id)
        holder.release(task_id)
        _stop_renewing(holder, other)


def test_a_lease_in_force_is_refused_to_another_owner_and_an_ended_one_is_given(
    file_repository: WorkflowStore,
) -> None:
    task_id = f"lease-{time.monotonic_ns()}"
    first = TaskLeaseManager(file_repository, owner="first", ttl_seconds=TTL)
    second = TaskLeaseManager(file_repository, owner="second", ttl_seconds=TTL)
    try:
        assert first.acquire(task_id) is True
        _stop_renewing(first)
        assert second.acquire(task_id) is False, "a lease in force was given to another owner"
        time.sleep(TTL + 0.3)
        assert second.acquire(task_id) is True, "a lease that had ended was refused"
        assert first.acquire(task_id) is False
    finally:
        second.release(task_id)
        first.release(task_id)
        _stop_renewing(first, second)
