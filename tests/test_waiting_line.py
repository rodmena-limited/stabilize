from __future__ import annotations

import random
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, Workflow
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import StartWaitingWorkflows, StartWorkflow
from tests.audit_support import make_processor, stage


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")


def _limited(config: str, limit: int, *, keep: bool = True) -> Workflow:
    workflow = Workflow.create(application="line", name="w", stages=[stage("s", ["hold"], {})])
    workflow.pipeline_config_id = config
    workflow.is_limit_concurrent = True
    workflow.max_concurrent_executions = limit
    workflow.keep_waiting_pipelines = keep
    return workflow


def _statuses(repository: WorkflowStore, workflows: list[Workflow]) -> list[str]:
    return [repository.retrieve(one.id).status.name for one in workflows]


def _start(repository: WorkflowStore, queue: Queue, processor: Any, workflows: list[Workflow]) -> None:
    for one in workflows:
        repository.store(one)
        processor._handlers[StartWorkflow].handle(StartWorkflow(execution_type="PIPELINE", execution_id=one.id))


def _promote(processor: Any, config: str, purge: bool = False) -> None:
    processor._handlers[StartWaitingWorkflows].handle(
        StartWaitingWorkflows(pipeline_config_id=config, purge_queue=purge)
    )


def _finish(repository: WorkflowStore, workflow: Workflow) -> None:
    loaded = repository.retrieve(workflow.id)
    loaded.status = WorkflowStatus.SUCCEEDED
    repository.update_status(loaded)


def _processor(repository: WorkflowStore, queue: Queue) -> Any:
    from tests.test_audit_concurrency_limit import Hold

    return make_processor(repository, queue, {"hold": Hold})


def _count_loads(monkeypatch: pytest.MonkeyPatch, repository: WorkflowStore) -> list[str]:
    loads: list[str] = []
    retrieve = repository.retrieve

    def counted(execution_id: str) -> Workflow:
        loads.append(execution_id)
        return retrieve(execution_id)

    monkeypatch.setattr(repository, "retrieve", counted)
    return loads


def test_a_promotion_loads_only_the_workflow_it_starts(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = f"line-{uuid.uuid4().hex[:8]}"
    processor = _processor(repository, queue)
    line = [_limited(config, 1) for _ in range(13)]
    _start(repository, queue, processor, line)
    assert _statuses(repository, line) == ["RUNNING"] + ["BUFFERED"] * 12
    _finish(repository, line[0])
    with monkeypatch.context() as patched:
        loads = _count_loads(patched, repository)
        _promote(processor, config)
    assert loads == [line[1].id]
    assert _statuses(repository, line)[1:] == ["RUNNING"] + ["BUFFERED"] * 11


def test_a_canceled_or_expired_workflow_far_back_leaves_the_line(repository: WorkflowStore, queue: Queue) -> None:
    config = f"line-{uuid.uuid4().hex[:8]}"
    processor = _processor(repository, queue)
    line = [_limited(config, 1) for _ in range(6)]
    past = int((datetime.now(UTC) + timedelta(seconds=1)).timestamp() * 1000)
    line[4].start_time_expiry = past
    _start(repository, queue, processor, line)
    repository.cancel(line[5].id, canceled_by="someone", reason="not needed")
    handler = processor._handlers[StartWaitingWorkflows]
    handler.current_time_millis = lambda: past + 1
    _promote(processor, config)
    assert _statuses(repository, line) == ["RUNNING"] + ["BUFFERED"] * 3 + ["CANCELED"] * 2
    assert repository.retrieve(line[5].id).canceled_by == "someone"


def test_a_promotion_fills_more_free_slots_than_one_batch_holds(
    repository: WorkflowStore, queue: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    from stabilize.handlers import admission

    monkeypatch.setattr(admission, "PROMOTION_BATCH", 2, raising=False)
    config = f"line-{uuid.uuid4().hex[:8]}"
    processor = _processor(repository, queue)
    first = _limited(config, 1)
    line = [_limited(config, 1) for _ in range(6)]
    _start(repository, queue, processor, [first, *line])
    assert _statuses(repository, line) == ["BUFFERED"] * 6
    _finish(repository, first)
    monkeypatch.setattr(type(line[0]), "initial_stages", lambda self: [])
    _promote(processor, config)
    ended = _statuses(repository, line).count("TERMINAL")
    assert ended == 2, f"one promotion ended {ended} workflows with a batch of 2"
    assert queue.has_pending_message_for_config(config), "nothing goes on with the rest of the line"


def _expected(limits: list[int], running: int) -> list[str]:
    states = []
    for limit in limits:
        if limit <= 0 or running < limit:
            running += 1
            states.append("RUNNING")
        else:
            states.append("BUFFERED")
    return states


@pytest.mark.parametrize("seed", range(6))
def test_random_limits_start_in_the_order_of_the_line(repository: WorkflowStore, queue: Queue, seed: int) -> None:
    choice = random.Random(seed)
    config = f"line-{uuid.uuid4().hex[:8]}"
    processor = _processor(repository, queue)
    holder = _limited(config, 1)
    limits = [1, *(choice.choice([1, 2, 3, 5]) for _ in range(8))]
    line = [_limited(config, limit) for limit in limits]
    _start(repository, queue, processor, [holder, *line])
    assert _statuses(repository, line) == ["BUFFERED"] * len(line)
    _finish(repository, holder)
    _promote(processor, config)
    assert _statuses(repository, line) == _expected(limits, 0), f"limits {limits}"


def test_a_purge_still_cancels_what_does_not_fit(repository: WorkflowStore, queue: Queue) -> None:
    config = f"line-{uuid.uuid4().hex[:8]}"
    processor = _processor(repository, queue)
    line = [_limited(config, 1, keep=False) for _ in range(4)]
    _start(repository, queue, processor, line)
    _finish(repository, line[0])
    _promote(processor, config, purge=True)
    assert _statuses(repository, line) == ["SUCCEEDED", "RUNNING", "CANCELED", "CANCELED"]


@contextmanager
def _second_queue(repository: WorkflowStore, table: str, *, create: bool = True) -> Iterator[Any]:
    url: str = repository.connection_string  # type: ignore[attr-defined]
    if type(repository).__name__ != "PostgresWorkflowStore":
        from stabilize import SqliteQueue

        lite = SqliteQueue(url, table_name=table)
        if create:
            lite._create_table()
        yield lite
        return
    import psycopg

    from stabilize import PostgresQueue

    tables = (table, f"{table}_dlq")
    with psycopg.connect(url, autocommit=True) as conn:
        for name in tables:
            conn.execute(f"CREATE TABLE {name} (LIKE queue_messages{name.removeprefix(table)} INCLUDING ALL)")
        queue = PostgresQueue(url, table_name=table)
        try:
            if not create:
                queue.size()
                conn.execute(f"DROP TABLE {tables[0]}")
            yield queue
        finally:
            queue.close()
            for name in tables:
                conn.execute(f"DROP TABLE IF EXISTS {name}")


def test_a_free_slot_wakes_the_line_of_another_queue_table(file_repository: WorkflowStore, file_queue: Queue) -> None:
    repository, queue = file_repository, file_queue
    config = f"line-{uuid.uuid4().hex[:8]}"
    with _second_queue(repository, f"other_{uuid.uuid4().hex[:8]}") as other:
        here, there = _processor(repository, queue), _processor(repository, other)
        first, second = _limited(config, 1), _limited(config, 1)
        _start(repository, queue, here, [first])
        _start(repository, other, there, [second])
        assert _statuses(repository, [first, second]) == ["RUNNING", "BUFFERED"]
        _promote(here, config)
        assert not other.has_pending_message_for_config(config), "a taken slot woke the other queue table"
        _finish(repository, first)
        _promote(here, config)
        _promote(here, config)
        assert other.size() == 1, "each promotion adds a message to a queue table that nobody reads"
        there.process_all(timeout=10.0)
        assert _statuses(repository, [second]) == ["SUCCEEDED"]


def test_a_queue_table_that_is_gone_does_not_stop_a_promotion(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    repository, queue = file_repository, file_queue
    config = f"line-{uuid.uuid4().hex[:8]}"
    here = _processor(repository, queue)
    first, lost, third = (_limited(config, 1) for _ in range(3))
    _start(repository, queue, here, [first])
    with _second_queue(repository, f"gone_{uuid.uuid4().hex[:8]}", create=False) as gone:
        _start(repository, queue, _processor(repository, gone), [lost])
    _start(repository, queue, here, [third])
    assert _statuses(repository, [first, lost, third]) == ["RUNNING", "BUFFERED", "BUFFERED"]
    _finish(repository, first)
    _promote(here, config)
    assert _statuses(repository, [lost, third]) == ["BUFFERED", "RUNNING"]
    _finish(repository, third)
    _promote(here, config)
    assert _statuses(repository, [lost, third]) == ["BUFFERED", "SUCCEEDED"]


def test_the_line_runs_to_its_end(file_repository: WorkflowStore, file_queue: Queue) -> None:
    config = f"line-{uuid.uuid4().hex[:8]}"
    processor = _processor(file_repository, file_queue)
    orchestrator = Orchestrator(file_queue, store=file_repository)
    line = [_limited(config, 2) for _ in range(7)]
    for one in line:
        file_repository.store(one)
        orchestrator.start(one)
    processor.process_all(timeout=60.0)
    assert _statuses(file_repository, line) == ["SUCCEEDED"] * 7
