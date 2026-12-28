"""A RunTask that is delivered while its task is busy, and a result that the store cannot take yet."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import Any

import pytest

from stabilize import (
    Orchestrator,
    PermanentError,
    QueueProcessor,
    StageExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
    WorkflowStatus,
)
from stabilize.events import EventType, configure_event_sourcing, get_event_bus
from stabilize.handlers.run_task import held_results
from stabilize.handlers.run_task.handler import RunTaskHandler
from stabilize.persistence.store import WorkflowStore
from stabilize.persistence.task_lease import TaskLeaseManager
from stabilize.queue import Queue
from stabilize.queue.messages import RunTask, StartWorkflow
from stabilize.queue.processor.config import QueueProcessorConfig
from stabilize.queue.processor.lease_guard import start_lock_heartbeat
from stabilize.tasks.interface import RetryableTask, Task
from tests.flow_engine import stage


class Runs(Task):
    """Counts its runs, waits *seconds* in each, then does what *ends* says."""

    def __init__(self, seconds: float = 0.0, ends: Callable[[], TaskResult] | None = None) -> None:
        self.runs = 0
        self.seconds = seconds
        self.ends = ends or TaskResult.success
        self.began = threading.Event()
        self.done = threading.Event()

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        self.began.set()
        time.sleep(self.seconds)
        self.done.set()
        return self.ends()


def _same_kind(queue: Any, **options: Any) -> Any:
    return type(queue)(queue.connection_string, table_name=queue.table_name, **options)


def _processor(store: Any, queue: Any, task: Any, retry_delay: float = 0.05, workers: int = 3) -> QueueProcessor:
    registry = TaskRegistry()
    registry.register("work", task)
    config = QueueProcessorConfig(
        poll_frequency_ms=10, max_workers=workers, retry_delay=timedelta(seconds=retry_delay)
    )
    return QueueProcessor(queue, store=store, task_registry=registry, config=config)


def _start(store: Any, queue: Any) -> Workflow:
    wf = Workflow.create(application="twice", name="twice", stages=[stage("a", "work"), stage("b", "work", {"a"})])
    store.store(wf)
    Orchestrator(queue, store=store).start(wf)
    return wf


def _until(condition: Callable[[], bool], seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


def _ends(store: Any, wf: Workflow, seconds: float) -> str:
    _until(lambda: store.retrieve(wf.id).status.is_complete, seconds)
    return str(store.retrieve(wf.id).status.name)


@contextmanager
def _started(processor: QueueProcessor) -> Iterator[None]:
    processor.start()
    try:
        yield
    finally:
        processor.stop(wait=True, timeout=20)


class Outage:
    """Every transaction that *store* opens fails while the outage is on."""

    def __init__(self, store: Any) -> None:
        self.on = False
        self.failed = 0
        original = store.transaction

        @contextmanager
        def transaction(queue: Any = None) -> Iterator[Any]:
            if self.on:
                self.failed += 1
                raise ConnectionError("the server closed the connection unexpectedly")
            with original(queue) as txn:
                yield txn

        store.transaction = transaction


class Polls(RetryableTask):
    def __init__(self) -> None:
        self.runs = 0

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=60)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=10)

    def execute(self, s: StageExecution) -> TaskResult:
        self.runs += 1
        if self.runs < 3:
            return TaskResult.running(context={"seen": self.runs})
        return TaskResult.success()


def test_a_poll_that_arrives_before_the_last_one_has_ended_is_not_lost(
    file_repository: WorkflowStore, file_queue: Queue, backend: str
) -> None:
    from stabilize.events import PostgresEventStore, SqliteEventStore

    kind: Any = SqliteEventStore if backend == "sqlite" else PostgresEventStore
    events = kind(file_repository.connection_string, create_tables=True)  # type: ignore[attr-defined]
    configure_event_sourcing(events)
    get_event_bus().subscribe(
        "slow", lambda _event: time.sleep(0.4), event_types={EventType.CONTEXT_UPDATED}
    )
    task = Polls()
    processor = _processor(file_repository, file_queue, task)
    try:
        wf = _start(file_repository, file_queue)
        with _started(processor):
            status = _ends(file_repository, wf, 15)
    finally:
        if backend == "postgres":
            events.close()
    assert status == "SUCCEEDED", f"a subscriber held the worker after its commit and the workflow stayed {status}"
    assert task.runs == 4


def _lease_left_behind(store: Any, wf: Workflow, ttl: float) -> None:
    dead = TaskLeaseManager(store, owner="killed", ttl_seconds=ttl)
    dead.close()
    assert dead.acquire(wf.stages[0].tasks[0].id) is True


def test_a_task_runs_once_the_lease_of_a_killed_worker_has_ended(
    file_repository: WorkflowStore, file_queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STABILIZE_TASK_LEASE", "1")
    queue = _same_kind(file_queue, max_attempts=2)
    task = Runs()
    processor = _processor(file_repository, queue, task, retry_delay=0.5)
    try:
        wf = _start(file_repository, queue)
        _lease_left_behind(file_repository, wf, 3.0)
        with _started(processor):
            early = _ends(file_repository, wf, 1.5)
            assert task.runs == 0, "the task ran while another worker held its lease"
            status = _ends(file_repository, wf, 10)
            left = queue.size()
    finally:
        queue.close()
    assert early == "RUNNING"
    assert status == "SUCCEEDED", f"the lease ended and the workflow stayed {status} with {left} message(s) queued"
    assert task.runs == 2


def test_a_drain_leaves_a_leased_task_in_the_queue(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STABILIZE_TASK_LEASE", "1")
    task = Runs()
    processor = _processor(repository, queue, task, retry_delay=0.5)
    wf = _start(repository, queue)
    _lease_left_behind(repository, wf, 1.5)
    processor.process_all(timeout=0.5)
    assert task.runs == 0
    waiting = queue.has_pending_message_for_task(wf.stages[0].tasks[0].id)
    assert waiting, "the drain removed the RunTask of a task that another worker held"
    processor.process_all(timeout=10.0)
    assert repository.retrieve(wf.id).status == WorkflowStatus.SUCCEEDED
    assert task.runs == 2


def _blind(queue: Any, lock: float, **options: Any) -> Any:
    """The same queue with a short lock whose renewals fail until ``seeing`` is set."""

    class Blind(type(queue)):  # type: ignore[misc]
        seeing = threading.Event()
        given: list[int] = []

        def extend_lock(self, message: Any, duration: Any = None) -> bool:
            if not self.seeing.is_set():
                raise ConnectionError("the server closed the connection unexpectedly")
            return bool(super().extend_lock(message, duration))

        def poll_many(self, limit: int, skip: Any = None) -> list[Any]:
            polled = super().poll_many(limit, skip)
            self.given.extend(m.attempts for m in polled if isinstance(m, RunTask))
            return list(polled)

    return Blind(
        queue.connection_string, table_name=queue.table_name, lock_duration=timedelta(seconds=lock), **options
    )


@pytest.mark.parametrize("minutes", [0, 61], ids=["a_short_run", "a_run_of_an_hour"])
def test_a_task_whose_message_comes_back_while_it_runs_keeps_its_result(
    file_repository: WorkflowStore, file_queue: Queue, minutes: int
) -> None:
    queue = _blind(file_queue, 0.5, max_attempts=4)
    task = Runs(seconds=2.5)
    processor = _processor(file_repository, queue, task)
    try:
        wf = _start(file_repository, queue)
        with _started(processor):
            assert task.began.wait(10)
            before = len(queue.given)
            for key in list(RunTaskHandler._executing_tasks):
                RunTaskHandler._executing_tasks[key] -= minutes * 60.0
            twice = _until(lambda: len(queue.given) > before, 2)
            assert twice and not task.done.is_set(), "the fault did not make the queue deliver twice during the run"
            queue.seeing.set()
            status = _ends(file_repository, wf, 15)
            left = queue.size()
    finally:
        queue.close()
    assert (status, task.runs) == ("SUCCEEDED", 2), (
        f"the task ran {task.runs} times for two stages and the workflow stayed {status} with {left} message(s) queued"
    )


def test_a_heartbeat_takes_the_message_up_again_after_another_delivery_handed_it_back(file_queue: Queue) -> None:
    queue = _same_kind(file_queue, lock_duration=timedelta(milliseconds=400))
    try:
        queue.push(StartWorkflow(execution_type="PIPELINE", execution_id="01HZZZZZZZZZZZZZZZZZZZZZZZ"))
        first = queue.poll_one()
        time.sleep(0.6)
        second = queue.poll_one()
        assert second is not None and second.message_id == first.message_id
        config = QueueProcessorConfig(lock_heartbeat_interval_seconds=0.05)
        beating = start_lock_heartbeat(queue, config, first)
        assert beating is not None
        time.sleep(0.2)
        assert queue.release(second) is True
        time.sleep(0.8)
        third = queue.poll_one()
        beating.set()
    finally:
        queue.clear()
        queue.close()
    assert third is None, "the message of a running handler was delivered again after it was handed back"


def _polls_until(queue: Any, ended: threading.Event) -> Any:
    """The same queue; it gives this processor no message while *ended* is set."""

    class Ends(type(queue)):  # type: ignore[misc]
        def poll_many(self, limit: int, skip: Any = None) -> list[Any]:
            return [] if ended.is_set() else list(super().poll_many(limit, skip))

    return Ends(queue.connection_string, table_name=queue.table_name)


@pytest.mark.parametrize("outcome", ["success", "failure"])
def test_a_finished_task_stays_with_its_worker_while_the_store_is_away(
    file_repository: WorkflowStore, file_queue: Queue, outcome: str
) -> None:
    def fails() -> TaskResult:
        raise PermanentError("refused by the bank")

    outage = Outage(file_repository)
    task = Runs(ends=TaskResult.success if outcome == "success" else fails)
    real = task.execute

    finished = threading.Event()

    def execute(s: StageExecution) -> TaskResult:
        outage.on = True
        finished.set()
        return real(s)

    task.execute = execute  # type: ignore[method-assign]
    another_worker = _same_kind(file_queue)
    its_queue = _polls_until(file_queue, finished)
    processor = _processor(file_repository, its_queue, task, workers=1)
    taken: list[Any] = []
    try:
        wf = Workflow.create(application="twice", name="twice", stages=[stage("a", "work")])
        file_repository.store(wf)
        Orchestrator(file_queue, store=file_repository).start(wf)
        with _started(processor):
            assert _until(lambda: outage.failed > 0, 10)
            end = time.monotonic() + 2.0
            while time.monotonic() < end and not taken:
                taken.extend(m for m in [another_worker.poll_one()] if m is not None)
                time.sleep(0.02)
            outage.on = False
            finished.clear()
            status = "taken" if taken else _ends(file_repository, wf, 10)
    finally:
        its_queue.close()
        another_worker.close()
    names = [type(m).__name__ for m in taken]
    assert not taken, f"another worker was given {names} of a finished task {outage.failed} failed save(s) in"
    assert status == ("SUCCEEDED" if outcome == "success" else "TERMINAL")
    assert task.runs == 1


def _breaks_when_done(store: Any, seconds: float = 0.0) -> tuple[Outage, Runs]:
    outage = Outage(store)
    task = Runs(seconds=seconds)
    real = task.execute

    def execute(s: StageExecution) -> TaskResult:
        result = real(s)
        outage.on = task.runs == 1
        return result

    task.execute = execute  # type: ignore[method-assign]
    return outage, task


def test_a_drain_ends_the_repeated_saves_with_its_budget_and_the_next_one_saves_the_result(
    repository: WorkflowStore, queue: Queue
) -> None:
    outage, task = _breaks_when_done(repository)
    processor = _processor(repository, queue, task)
    wf = _start(repository, queue)
    began = time.monotonic()
    with pytest.raises(ConnectionError):
        processor.process_all(timeout=1.0)
    waited = time.monotonic() - began
    assert waited < 5.0, f"a drain with a budget of 1 s kept its caller for {waited:.1f} s"
    outage.on = False
    processor.process_all(timeout=10.0)
    assert repository.retrieve(wf.id).status == WorkflowStatus.SUCCEEDED
    assert task.runs == 2, f"the task ran {task.runs} times for two stages"


def test_a_stopping_processor_ends_the_repeated_saves_within_its_timeout(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    outage, task = _breaks_when_done(file_repository)
    processor = _processor(file_repository, file_queue, task)
    _start(file_repository, file_queue)
    processor.start()
    assert _until(lambda: outage.failed > 0, 10)
    began = time.monotonic()
    processor.stop(wait=True, timeout=1.0)
    ended = _until(lambda: processor.active_count == 0, 4.0)
    took = time.monotonic() - began
    outage.on = False
    assert ended, f"a handler went on saving {took:.1f} s after a stop with a timeout of 1 s"


def test_a_stop_with_default_options_gives_up_a_refused_save_after_five_seconds(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    outage, task = _breaks_when_done(file_repository)
    processor = _processor(file_repository, file_queue, task)
    _start(file_repository, file_queue)
    processor.start()
    assert _until(lambda: outage.failed > 0, 10)
    began = time.monotonic()
    processor.stop()
    took = time.monotonic() - began
    outage.on = False
    assert outage.failed > 3, "the save was not repeated, so its end shows nothing"
    assert took < 9.0, f"a stop with default options took {took:.1f} s while the store was away"


def test_a_held_result_is_forgotten_once_no_task_waits_for_it(repository: WorkflowStore, queue: Queue) -> None:
    outage, task = _breaks_when_done(repository)
    processor = _processor(repository, queue, task)
    wf = _start(repository, queue)
    with pytest.raises(ConnectionError):
        processor.process_all(timeout=0.5)
    outage.on = False
    assert len(held_results._held) == 1
    queue.clear()
    _processor(repository, queue, task).process_all(timeout=1.0)
    assert len(held_results._held) == 1, "a result was forgotten while its task waited for it"
    repository.delete(wf.id)
    _processor(repository, queue, task).process_all(timeout=1.0)
    assert not held_results._held, "a result stayed in memory after its workflow was deleted"
