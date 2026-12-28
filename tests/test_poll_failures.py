"""The poll loop while polls fail, and while no worker is free."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from stabilize import Orchestrator, QueueProcessor, SqliteQueue, SqliteWorkflowStore, TaskRegistry, Workflow
from stabilize.queue.messages import StartWorkflow
from stabilize.queue.processor.config import QueueProcessorConfig
from tests.flow_engine import Mark, stage

POLL_SECONDS = 0.01


class UnreachableError(Exception):
    """The error of a server that is away. A driver raises one like it."""


class Polls:
    """Stands before the queue's own poll and counts the calls. While ``fails`` is set, each raises it."""

    def __init__(self, queue: Any, monkeypatch: pytest.MonkeyPatch) -> None:
        self.at: list[float] = []
        self.fails: Callable[[], Exception] | None = None
        original = queue.poll_many

        def poll_many(limit: int, **kw: Any) -> Any:
            self.at.append(time.monotonic())
            if self.fails is not None:
                raise self.fails()
            return original(limit, **kw)

        monkeypatch.setattr(queue, "poll_many", poll_many)

    def during(self, seconds: float) -> int:
        """The number of polls in the next *seconds*."""
        before = len(self.at)
        time.sleep(seconds)
        return len(self.at) - before


@pytest.fixture
def processor(tmp_path: Path) -> Iterator[QueueProcessor]:
    url = f"sqlite:///{tmp_path / 'polls.db'}"
    store, queue = SqliteWorkflowStore(url, create_tables=True), SqliteQueue(url)
    queue._create_table()
    registry = TaskRegistry()
    registry.register("mark", Mark())
    config = QueueProcessorConfig(poll_frequency_ms=int(POLL_SECONDS * 1000), max_workers=2)
    running = QueueProcessor(queue, config, store=store, task_registry=registry)
    yield running
    running.stop()
    store.close()
    queue.close()


def _wait_for(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 5
    while not condition():
        assert time.monotonic() < deadline, "nothing happened for five seconds"
        time.sleep(0.005)


def _tracebacks(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name.startswith("stabilize.queue.processor") and r.exc_info]


def _run_one(processor: Any, seconds: float) -> str:
    store = processor._store
    workflow = Workflow.create(application="polls", name="one", stages=[stage("a", "mark")])
    store.store(workflow)
    Orchestrator(processor.queue, store=store).start(workflow)
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and not store.retrieve(workflow.id).status.is_complete:
        time.sleep(0.02)
    return str(store.retrieve(workflow.id).status.name)


def test_failing_polls_come_less_often_and_log_one_traceback(
    processor: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    polls = Polls(processor.queue, monkeypatch)
    processor.start()
    healthy = polls.during(0.5)
    assert healthy >= 10, f"{healthy} polls in half a second while polling works"
    for outage in (1, 2):
        caplog.clear()
        polls.fails = lambda: UnreachableError("the server is away")
        failing = polls.during(2.0)
        assert failing <= 12, f"{failing} polls in two seconds against a server that is away (outage {outage})"
        assert failing >= 5, f"only {failing} polls in two seconds: the first waits are too long (outage {outage})"
        assert len(_tracebacks(caplog)) == 1, f"{len(_tracebacks(caplog))} tracebacks for one reason"
        assert len(caplog.records) >= failing - 1, "a failed poll left no line in the log"
        polls.fails = None
        assert _run_one(processor, 10.0) == "SUCCEEDED"
        again = polls.during(0.5)
        assert again >= 10, f"{again} polls in half a second after the server is back"


def test_each_new_reason_is_logged_with_its_traceback(
    processor: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    polls = Polls(processor.queue, monkeypatch)
    reasons = [
        UnreachableError("away"),
        UnreachableError("still away"),
        RuntimeError("another fault"),
        UnreachableError("away again"),
    ]
    polls.fails = lambda: reasons[min(len(polls.at), len(reasons)) - 1]
    processor.start()
    deadline = time.monotonic() + 5
    while len(polls.at) < 5 and time.monotonic() < deadline:
        time.sleep(0.01)
    processor.stop()
    logged = [str(r.exc_info[1]) for r in _tracebacks(caplog) if r.exc_info]
    assert logged == ["away", "another fault", "away again"], f"tracebacks for {logged}"


def test_a_long_poll_interval_is_not_made_shorter() -> None:
    from stabilize.queue.processor.poll_failures import LONGEST_WAIT_SECONDS, PollFailures

    slow = PollFailures(first_wait=20.0)
    assert [slow.failed(UnreachableError()) for _ in range(3)] == [20.0] * 3
    quick = PollFailures(first_wait=0.05)
    waits = [quick.failed(UnreachableError()) for _ in range(40)]
    assert waits[:4] == [0.05, 0.1, 0.2, 0.4]
    assert max(waits) == waits[-1] == LONGEST_WAIT_SECONDS


def test_the_poll_loop_rests_while_no_worker_is_free_and_a_delayed_message_is_due(
    processor: QueueProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    free, handled = threading.Event(), []
    original, looks = processor._reserve, []

    def handle(message: StartWorkflow) -> None:
        handled.append(message.execution_id)
        if message.execution_id != "late":
            free.wait(10)

    def reserve() -> int:
        looks.append(time.monotonic())
        return original()

    monkeypatch.setattr(processor, "_reserve", reserve)
    monkeypatch.setattr(processor._handlers[StartWorkflow], "handle", handle)
    for name in ("one", "two"):
        processor.queue.push(StartWorkflow(execution_type="PIPELINE", execution_id=name))
    processor.start()
    try:
        _wait_for(lambda: len(handled) == 2)
        processor.queue.push(StartWorkflow(execution_type="PIPELINE", execution_id="late"), timedelta(seconds=0.02))
        time.sleep(0.1)
        before = len(looks)
        time.sleep(0.5)
        during = len(looks) - before
        assert handled == ["one", "two"] or handled == ["two", "one"]
        assert 1 <= during <= 3 * 0.5 / POLL_SECONDS, f"the loop looked for a free worker {during} times in 0.5 s"
        free.set()
        _wait_for(lambda: "late" in handled)
    finally:
        free.set()
