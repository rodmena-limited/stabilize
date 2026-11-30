from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from stabilize.persistence.connection import ConnectionManager, SingletonMeta
from stabilize.queue.messages import StartWorkflow
from stabilize.queue.processor import QueueProcessor
from stabilize.queue.processor.config import QueueProcessorConfig
from stabilize.queue.sqlite import SqliteQueue


@pytest.fixture
def queue_with_lock(tmp_path: Path) -> Iterator[Any]:
    made: list[SqliteQueue] = []

    def make(lock_seconds: float) -> SqliteQueue:
        SingletonMeta.reset(ConnectionManager)
        queue = SqliteQueue(f"sqlite:///{tmp_path}/margin.db", lock_duration=timedelta(seconds=lock_seconds))
        queue._create_table()
        made.append(queue)
        return queue

    yield make
    SingletonMeta.reset(ConnectionManager)


def _run(queue: SqliteQueue, handler_seconds: float, renewals: list[float]) -> list[float]:
    starts: list[float] = []
    guard = threading.Lock()
    began = time.monotonic()
    real = queue.extend_lock

    def extend_lock(message: Any, duration: timedelta | None = None) -> bool:
        with guard:
            renewals.append(time.monotonic() - began)
        return real(message, duration)

    def handler(message: Any) -> None:
        with guard:
            starts.append(time.monotonic() - began)
        time.sleep(handler_seconds)

    queue.extend_lock = extend_lock  # type: ignore[method-assign]
    processor = QueueProcessor(queue, config=QueueProcessorConfig(poll_frequency_ms=20, max_workers=4))
    processor.register_handler_func(StartWorkflow, handler)
    queue.push(StartWorkflow(execution_type="PIPELINE", execution_id="e1"))
    processor.start()
    try:
        time.sleep(handler_seconds + 0.6)
    finally:
        processor.stop()
    return starts


def test_a_renewal_delayed_by_more_than_half_the_lock_duration_keeps_the_lock(queue_with_lock: Any) -> None:
    lock, delay = 4.0, 2.33
    queue = queue_with_lock(lock)
    real = queue.extend_lock
    delayed: list[int] = []

    def slow_once(message: Any, duration: timedelta | None = None) -> bool:
        if not delayed:
            delayed.append(1)
            time.sleep(delay)
        return bool(real(message, duration))

    queue.extend_lock = slow_once
    renewals: list[float] = []
    starts = _run(queue, handler_seconds=5.0, renewals=renewals)
    assert delayed == [1], "no renewal was attempted"
    assert len(starts) == 1, (
        f"a message whose renewal was delayed {delay} s under a {lock} s lock was delivered {len(starts)} times; "
        f"renewals were attempted at {[round(r, 2) for r in renewals]}"
    )


def test_the_first_renewal_is_due_after_a_third_of_the_lock_duration(queue_with_lock: Any) -> None:
    lock = 3.0
    queue = queue_with_lock(lock)
    renewals: list[float] = []
    starts = _run(queue, handler_seconds=2.6, renewals=renewals)
    assert len(starts) == 1
    assert renewals, "no renewal was attempted"
    first = renewals[0] - starts[0]
    assert first < lock * 0.42, (
        f"the first renewal came {first:.2f} s after the handler started under a {lock} s lock, later than a third"
    )
    assert first >= lock / 3 - 0.05
    assert len(renewals) >= 2


def test_a_lock_whose_renewals_never_land_ends_and_the_message_is_delivered_again(queue_with_lock: Any) -> None:
    queue = queue_with_lock(1.0)
    release = threading.Event()

    def never(message: Any, duration: timedelta | None = None) -> bool:
        release.wait(timeout=30)
        return False

    queue.extend_lock = never
    renewals: list[float] = []
    try:
        starts = _run(queue, handler_seconds=2.2, renewals=renewals)
    finally:
        release.set()
    assert len(starts) >= 2, "a message whose lock was never renewed was not delivered again after the lock ended"
    assert starts[1] - starts[0] >= 0.9, "the message was delivered again while its lock was in force"
