"""One process stores the events of several tenants, each through the event store of the tenant (#179)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from stabilize import StageExecution, TaskResult, emit_progress
from stabilize.events import (
    Event,
    configure_event_sourcing,
    get_event_bus,
    reset_event_bus,
    reset_event_recorder,
)
from stabilize.events.recorder.instance import recorder_for
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.tenancy import TenantError
from stabilize.tasks.interface import Task
from tests.audit_support import make_processor, stage, start
from tests.log_capture import captured
from tests.mg_support import output, scratch_database, stabilize

TENANTS = ("acme", "globex", "initech")


class Telling(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        emit_progress(stage, f"from {stage.execution.id}")
        return TaskResult.success(outputs={"done": True})


@dataclass
class Parts:
    store: Any
    queue: Any
    events: Any

    def close(self) -> None:
        for part in (self.queue, self.store, self.events):
            close = getattr(part, "close", None)
            if callable(close):
                close()


@pytest.fixture(autouse=True)
def _own_bus() -> Iterator[None]:
    reset_event_bus()
    reset_event_recorder()
    yield
    reset_event_bus()
    reset_event_recorder()


def _sqlite_parts(folder: Path, tenant: str) -> Parts:
    from stabilize.events.store.sqlite.store import SqliteEventStore
    from stabilize.persistence.sqlite import SqliteWorkflowStore
    from stabilize.queue.sqlite import SqliteQueue

    url = f"sqlite:///{folder / tenant}.db"
    enabled = stabilize("mg-tenancy", "enable", "--db-url", url)
    assert enabled.returncode == 0, output(enabled)
    store = SqliteWorkflowStore(url, create_tables=True, tenant=tenant)
    queue = SqliteQueue(url, tenant=tenant)
    queue._create_table()
    return Parts(store, queue, SqliteEventStore(url, create_tables=True, tenant=tenant))


def _postgres_parts(url: str, tenant: str) -> Parts:
    from stabilize.events.store.postgres.store import PostgresEventStore
    from stabilize.persistence.postgres import PostgresWorkflowStore
    from stabilize.queue.postgres import PostgresQueue

    return Parts(
        PostgresWorkflowStore(url, tenant=tenant),
        PostgresQueue(url, tenant=tenant),
        PostgresEventStore(url, tenant=tenant),
    )


@pytest.fixture(params=["sqlite", "postgres"])
def tenants(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[dict[str, Parts]]:
    if request.param == "sqlite":
        built = {name: _sqlite_parts(tmp_path, name) for name in TENANTS}
        yield built
        for parts in built.values():
            parts.close()
        return
    pytest.importorskip("psycopg")
    with scratch_database(request.getfixturevalue("postgres_container"), "mgproc") as url:
        assert stabilize("mg-up", "--db-url", url).returncode == 0
        enabled = stabilize("mg-tenancy", "enable", "--db-url", url)
        assert enabled.returncode == 0, output(enabled)
        built = {name: _postgres_parts(url, name) for name in TENANTS}
        try:
            yield built
        finally:
            for parts in built.values():
                parts.close()


def _kinds(parts: Parts, workflow_id: str) -> list[str]:
    return [event.event_type.value for event in parts.events.get_events_for_workflow(workflow_id)]


@pytest.mark.parametrize("built", ["one_after_the_other", "recorders_first"])
def test_the_events_of_each_tenant_are_in_its_own_store(tenants: dict[str, Parts], built: str) -> None:
    processors = {}
    if built == "recorders_first":
        for parts in tenants.values():
            configure_event_sourcing(parts.events)
    for name, parts in tenants.items():
        if built == "one_after_the_other":
            configure_event_sourcing(parts.events)
        processors[name] = make_processor(parts.store, parts.queue, {"telling": Telling})

    workflows = {
        name: start(parts.store, parts.queue, [stage("a", ["telling"]), stage("b", ["telling"], needs={"a"})])
        for name, parts in tenants.items()
    }
    for processor in processors.values():
        processor.process_all(timeout=30.0)

    for name, parts in tenants.items():
        own = workflows[name].id
        assert parts.store.retrieve(own).status == WorkflowStatus.SUCCEEDED
        kinds = _kinds(parts, own)
        assert kinds.count("workflow.started") == 1, (name, kinds)
        assert kinds.count("stage.completed") == 2, (name, kinds)
        assert kinds.count("custom.progress") == 2, (name, kinds)
        assert kinds.count("workflow.completed") == 1, (name, kinds)
        assert {event.tenant for event in parts.events.get_events_for_workflow(own)} == {name}
        for other, workflow in workflows.items():
            assert other == name or _kinds(parts, workflow.id) == []


def test_a_pause_is_recorded_for_the_tenant_of_the_store(tenants: dict[str, Parts]) -> None:
    for parts in tenants.values():
        configure_event_sourcing(parts.events)

    for parts in tenants.values():
        workflow = start(parts.store, parts.queue, [stage("a", ["telling"])])
        parts.store.pause(workflow.id, "ops")
        assert "workflow.paused" in _kinds(parts, workflow.id)


def test_subscriptions_stay_when_a_further_tenant_is_added(tmp_path: Path) -> None:
    built = {name: _sqlite_parts(tmp_path, name) for name in TENANTS}
    heard: dict[str, set[str]] = {"early": set(), "every": set(), **{name: set() for name in TENANTS}}
    configure_event_sourcing(built["acme"].events)
    bus = get_event_bus()
    bus.subscribe("every", lambda event: heard["every"].add(event.tenant), tenant="*")

    def hear(name: str) -> Any:
        def handler(event: Event) -> None:
            heard[name].add(event.tenant)

        return handler

    for name, parts in built.items():
        configure_event_sourcing(parts.events)
        get_event_bus().subscribe(name, hear(name))

    for parts in built.values():
        processor = make_processor(parts.store, parts.queue, {"telling": Telling})
        start(parts.store, parts.queue, [stage("a", ["telling"])])
        processor.process_all(timeout=30.0)

    assert get_event_bus() is bus
    assert heard["every"] == set(TENANTS)
    assert {name: heard[name] for name in TENANTS} == {name: {name} for name in TENANTS}


def test_a_subscription_made_before_any_recorder_is_for_the_first_tenant(tmp_path: Path) -> None:
    from stabilize.events.recorder import configure_event_recorder

    built = {name: _sqlite_parts(tmp_path, name) for name in ("acme", "globex")}
    heard: set[str] = set()
    get_event_bus().subscribe("early", lambda event: heard.add(event.tenant))
    for parts in built.values():
        configure_event_recorder(parts.events)

    for parts in built.values():
        processor = make_processor(parts.store, parts.queue, {"telling": Telling})
        start(parts.store, parts.queue, [stage("a", ["telling"])])
        processor.process_all(timeout=30.0)

    assert heard == {"acme"}


def test_a_new_event_store_of_a_tenant_replaces_its_recorder_only(tmp_path: Path) -> None:
    acme, globex = (_sqlite_parts(tmp_path, name) for name in ("acme", "globex"))
    first = configure_event_sourcing(acme.events)
    other = configure_event_sourcing(globex.events)

    second = configure_event_sourcing(acme.events)

    assert first is not second
    assert recorder_for("acme") is second
    assert recorder_for("globex") is other


def test_an_event_store_without_tenants_replaces_all_recorders(tmp_path: Path) -> None:
    class Plain:
        def append(self, event: Event, connection: Any = None) -> Event:
            return event

    for name in ("acme", "globex"):
        configure_event_sourcing(_sqlite_parts(tmp_path, name).events)

    plain = configure_event_sourcing(Plain())  # type: ignore[arg-type]

    assert recorder_for("acme") is plain
    assert recorder_for("globex") is plain


def test_a_tenant_without_a_recorder_is_reported_once_and_refused_by_a_processor(tmp_path: Path) -> None:
    acme, globex = (_sqlite_parts(tmp_path, name) for name in ("acme", "globex"))
    assert recorder_for("globex") is None
    with captured() as silent:
        assert recorder_for("globex") is None
    assert silent == []
    configure_event_sourcing(acme.events)

    with captured() as records:
        for _ in range(3):
            workflow = start(globex.store, globex.queue, [stage("a", ["telling"])])
            globex.store.pause(workflow.id, "ops")
    told = [record.getMessage() for record in records if "are not stored" in record.getMessage()]
    assert len(told) == 1, told
    assert "globex" in told[0]
    assert "acme" not in told[0]
    with pytest.raises(TenantError, match="globex"):
        make_processor(globex.store, globex.queue, {"telling": Telling})

    configure_event_sourcing(globex.events)
    make_processor(globex.store, globex.queue, {"telling": Telling})
    assert _kinds(globex, workflow.id) == []
    workflow = start(globex.store, globex.queue, [stage("a", ["telling"])])
    globex.store.pause(workflow.id, "ops")
    assert "workflow.paused" in _kinds(globex, workflow.id)
