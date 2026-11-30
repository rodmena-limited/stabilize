"""A SQLite queue lock runs from when its write lands, and a claim queued behind an extension takes nothing (#138).

Each check uses its own SQLite file and a queue with a 1 s lock_duration. "Waited" means another connection held
the database write lock for 1.5 s while the call under test was waiting for it.

  A  a message claimed after it waited is not delivered to a poll made straight after
  B  a lock extended after it waited is still in force straight after
  C  a claim that read the message as unlocked, queued behind an extension of its lock, takes nothing
  D  CONTROL: a lock nothing extended ends, and the next poll gets the message with attempts 2
  E  a task lease acquired after it waited cannot be taken by another owner straight after (1 s TTL)
  F  CONTROL: a task lease nothing renewed can be taken by another owner once its TTL has passed

  python audit/evaluations/probe_sqlite_lock_at_write_time.py
"""

from __future__ import annotations

import logging
import sqlite3
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any

logging.basicConfig(level=logging.CRITICAL)

from stabilize import SqliteQueue, SqliteWorkflowStore  # noqa: E402
from stabilize.persistence.task_lease import TaskLeaseManager  # noqa: E402
from stabilize.queue.messages import StartWorkflow  # noqa: E402

LOCK = 1.0
WAIT = 1.5


def _queue(directory: str) -> tuple[Any, str]:
    path = f"{directory}/probe.db"
    queue = SqliteQueue(f"sqlite:///{path}", lock_duration=timedelta(seconds=LOCK))
    queue._create_table()
    queue.push(StartWorkflow(execution_type="PIPELINE", execution_id="probe"))
    return queue, path


def _after_waiting(path: str, action: Callable[[], Any]) -> tuple[Any, float]:
    holder = sqlite3.connect(path, isolation_level=None, timeout=30)
    holder.execute("BEGIN IMMEDIATE")
    result: list[Any] = []
    began = time.monotonic()
    worker = threading.Thread(target=lambda: result.append(action()))
    worker.start()
    time.sleep(WAIT)
    holder.rollback()
    holder.close()
    worker.join(timeout=30)
    return (result[0] if result else None), time.monotonic() - began


def check_a(queue: Any, path: str) -> tuple[bool, str]:
    first, waited = _after_waiting(path, queue.poll_one)
    again = queue.poll_one()
    return first is not None and again is None, (
        f"claimed after {waited:.2f} s: {first is not None}; delivered again straight after: {again is not None}"
    )


def check_b(queue: Any, path: str) -> tuple[bool, str]:
    first = queue.poll_one()
    extended, waited = _after_waiting(path, lambda: queue.extend_lock(first))
    again = queue.poll_one()
    return extended is True and again is None, (
        f"extended after {waited:.2f} s: {extended}; delivered again straight after: {again is not None}"
    )


def check_c(queue: Any, path: str) -> tuple[bool, str]:
    first = queue.poll_one()
    time.sleep(LOCK + 0.2)
    taken: list[Any] = []
    queue._get_connection().execute("BEGIN IMMEDIATE")
    claimer = threading.Thread(target=lambda: taken.append(queue.poll_one()))
    claimer.start()
    time.sleep(0.5)
    queued = claimer.is_alive()
    extended = queue.extend_lock(first)
    claimer.join(timeout=30)
    took = bool(taken) and taken[0] is not None
    return queued and extended is True and not took, (
        f"claim was queued: {queued}; extension written: {extended}; the claim took the message: {took}"
    )


def check_d(queue: Any, path: str) -> tuple[bool, str]:
    first = queue.poll_one()
    held = queue.poll_one()
    time.sleep(LOCK + 0.3)
    second = queue.poll_one()
    attempts = getattr(second, "attempts", None)
    return first is not None and held is None and attempts == 2, (
        f"delivered inside the lock: {held is not None}; delivered after it ended with attempts {attempts}"
    )


def _stopped(*managers: Any) -> None:
    for manager in managers:
        close = getattr(manager, "close", None)
        if callable(close):
            close()


def _leases(path: str) -> tuple[Any, Any, Any]:
    store = SqliteWorkflowStore(f"sqlite:///{path}", create_tables=True)
    earlier = TaskLeaseManager(store, owner="earlier", ttl_seconds=0.2)
    earlier.acquire("task")
    _stopped(earlier)
    time.sleep(0.4)
    return store, TaskLeaseManager(store, owner="taker", ttl_seconds=LOCK), TaskLeaseManager(store, owner="other")


def check_e(queue: Any, path: str) -> tuple[bool, str]:
    path = path.replace("probe.db", "leases.db")
    store, taker, other = _leases(path)
    try:
        acquired, waited = _after_waiting(path, lambda: taker.acquire("task"))
        _stopped(taker)
        taken = other.acquire("task")
    finally:
        _stopped(taker, other)
        store.close()
    return acquired is True and taken is False, (
        f"acquired after {waited:.2f} s: {acquired}; another owner took it straight after: {taken}"
    )


def check_f(queue: Any, path: str) -> tuple[bool, str]:
    store, taker, other = _leases(path.replace("probe.db", "leases.db"))
    try:
        acquired = taker.acquire("task")
        _stopped(taker)
        inside = other.acquire("task")
        time.sleep(LOCK + 0.3)
        after = other.acquire("task")
    finally:
        _stopped(taker, other)
        store.close()
    return acquired and not inside and after, (
        f"another owner took it inside the TTL: {inside}; after the TTL had passed: {after}"
    )


CHECKS = [
    ("A a message claimed after waiting for the write lock is held for the whole lock duration", check_a),
    ("B a lock extended after waiting for the write lock lasts the whole duration", check_b),
    ("C a claim queued behind a lock extension takes nothing", check_c),
    ("D CONTROL a lock nothing extended ends and the next poll gets the message", check_d),
    ("E a task lease acquired after waiting for the write lock runs one TTL from its write", check_e),
    ("F CONTROL a task lease nothing renewed can be taken once its TTL has passed", check_f),
]


def main() -> int:
    failures = 0
    for name, check in CHECKS:
        with tempfile.TemporaryDirectory() as directory:
            queue, path = _queue(directory)
            try:
                ok, detail = check(queue, path)
            finally:
                queue.close()
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}", flush=True)
        failures += 0 if ok else 1
    if failures:
        print(f"VERDICT: FAIL - {failures} checks failed")
        return 1
    print("VERDICT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
