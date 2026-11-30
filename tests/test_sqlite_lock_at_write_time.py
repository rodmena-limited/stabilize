from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from stabilize.persistence.connection import ConnectionManager, SingletonMeta
from stabilize.queue.messages import StartWorkflow
from stabilize.queue.sqlite import SqliteQueue

LOCK = 1.0
WAIT = 1.5


@pytest.fixture
def lock_queue(tmp_path: Path) -> Iterator[tuple[SqliteQueue, str]]:
    SingletonMeta.reset(ConnectionManager)
    path = f"{tmp_path}/lock.db"
    queue = SqliteQueue(f"sqlite:///{path}", lock_duration=timedelta(seconds=LOCK))
    queue._create_table()
    yield queue, path
    SingletonMeta.reset(ConnectionManager)


def _message(n: int = 1) -> StartWorkflow:
    return StartWorkflow(execution_type="PIPELINE", execution_id=f"e{n}")


def _after_waiting_for_the_write_lock(path: str, action: Callable[[], Any]) -> Any:
    holder = sqlite3.connect(path, isolation_level=None, timeout=30)
    holder.execute("BEGIN IMMEDIATE")
    result: list[Any] = []
    worker = threading.Thread(target=lambda: result.append(action()))
    began = time.monotonic()
    worker.start()
    time.sleep(WAIT)
    still_waiting = worker.is_alive()
    holder.rollback()
    holder.close()
    worker.join(timeout=30)
    assert still_waiting, "the write did not wait for the database write lock"
    assert not worker.is_alive()
    assert time.monotonic() - began >= WAIT
    return result[0]


def test_a_claim_that_waited_for_the_write_lock_holds_the_message_for_the_whole_lock_duration(
    lock_queue: tuple[SqliteQueue, str],
) -> None:
    queue, path = lock_queue
    queue.push(_message())
    first = _after_waiting_for_the_write_lock(path, queue.poll_one)
    assert first is not None
    again = queue.poll_one()
    assert again is None, (
        f"a message claimed after a {WAIT} s wait for the write lock was delivered again at once under a {LOCK} s lock"
    )
    time.sleep(LOCK + 0.3)
    later = queue.poll_one()
    assert later is not None, "a lock nothing extended never ended"
    assert later.message_id == first.message_id
    assert later.attempts == 2


def test_a_lock_extended_after_waiting_for_the_write_lock_lasts_the_whole_duration(
    lock_queue: tuple[SqliteQueue, str],
) -> None:
    queue, path = lock_queue
    queue.push(_message())
    first = queue.poll_one()
    assert first is not None
    extended = _after_waiting_for_the_write_lock(path, lambda: queue.extend_lock(first))
    assert extended is True
    again = queue.poll_one()
    assert again is None, (
        f"a lock extended after a {WAIT} s wait for the write lock had already ended under a {LOCK} s lock"
    )
    time.sleep(LOCK + 0.3)
    later = queue.poll_one()
    assert later is not None, "an extended lock nothing renewed never ended"
    assert later.attempts == 2


def test_a_message_pushed_as_claimed_after_waiting_for_the_write_lock_is_held_for_the_whole_duration(
    lock_queue: tuple[SqliteQueue, str],
) -> None:
    queue, path = lock_queue

    def push_claimed() -> Any:
        connection = queue._get_connection()
        delivered = queue.push_claimed(_message(), connection)
        connection.commit()
        return delivered

    delivered = _after_waiting_for_the_write_lock(path, push_claimed)
    assert delivered is not None
    again = queue.poll_one()
    assert again is None, (
        f"a message pushed as claimed after a {WAIT} s wait for the write lock was delivered to a poll at once "
        f"under a {LOCK} s lock"
    )
    time.sleep(LOCK + 0.3)
    later = queue.poll_one()
    assert later is not None, "the lock of a message pushed as claimed never ended"
    assert later.message_id == delivered.message_id


def test_a_claim_queued_behind_a_lock_extension_leaves_the_message_to_its_holder(
    lock_queue: tuple[SqliteQueue, str],
) -> None:
    queue, _ = lock_queue
    queue.push(_message())
    first = queue.poll_one()
    assert first is not None
    time.sleep(LOCK + 0.2)
    taken: list[Any] = []
    queue._get_connection().execute("BEGIN IMMEDIATE")
    claimer = threading.Thread(target=lambda: taken.append(queue.poll_one()))
    claimer.start()
    time.sleep(0.5)
    queued = claimer.is_alive()
    extended = queue.extend_lock(first)
    claimer.join(timeout=30)
    assert queued, "the claim did not wait behind the extension"
    assert extended is True
    assert not claimer.is_alive()
    assert taken == [None], (
        "a claim that read the message before its lock extension was written took the message after the extension"
    )
    assert queue.poll_one() is None
    time.sleep(LOCK + 0.3)
    later = queue.poll_one()
    assert later is not None
    assert later.attempts == 2


def test_a_lock_that_nothing_extended_ends_and_the_next_poll_gets_the_message(
    lock_queue: tuple[SqliteQueue, str],
) -> None:
    queue, _ = lock_queue
    queue.push(_message())
    first = queue.poll_one()
    assert first is not None
    assert first.attempts == 1
    assert queue.poll_one() is None, "a message was delivered again while its lock was in force"
    time.sleep(LOCK + 0.3)
    second = queue.poll_one()
    assert second is not None, "the message was not delivered after its lock ended"
    assert second.message_id == first.message_id
    assert second.attempts == 2
    assert queue.extend_lock(first) is False
    assert queue.extend_lock(second) is True
