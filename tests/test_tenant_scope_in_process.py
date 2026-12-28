"""Several tenants in one process: events, breakers and kept connections stay with the tenant they belong to."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from stabilize.events import get_event_bus, reset_event_bus, reset_event_recorder
from stabilize.events.base import EntityType, Event, EventType
from stabilize.events.recorder import configure_event_recorder
from stabilize.events.recorder.instance import recorder_for
from stabilize.persistence.tenancy import TenantMismatchError, bind_tenant, refuse_foreign_row, tenant_error_from
from stabilize.resilience.circuits import WorkflowCircuitFactory
from stabilize.resilience.config import ResilienceConfig
from stabilize.tasks.http.kept import kept_session
from tests.log_capture import captured
from tests.mg_support import output, stabilize
from tests.test_breaker_isolation import fail


@pytest.fixture(autouse=True)
def _own_bus() -> Iterator[None]:
    reset_event_bus()
    reset_event_recorder()
    yield
    reset_event_bus()
    reset_event_recorder()


def _event(tenant: str) -> Event:
    return Event(
        event_type=EventType.WORKFLOW_CREATED,
        entity_type=EntityType.WORKFLOW,
        entity_id="wf",
        workflow_id="wf",
        tenant=tenant,
    )


@pytest.fixture()
def acme_events(tmp_path: Path) -> Any:
    from stabilize.events.store.sqlite.store import SqliteEventStore

    url = f"sqlite:///{tmp_path / 'events.db'}"
    enabled = stabilize("mg-tenancy", "enable", "--db-url", url)
    assert enabled.returncode == 0, output(enabled)
    return SqliteEventStore(url, create_tables=True, tenant="acme")


def test_a_subscription_hears_the_tenant_it_names_and_all_of_them_on_request() -> None:
    bus = get_event_bus()
    heard: dict[str, list[str]] = {"acme": [], "*": [], "bound": [], "unnamed": []}
    bus.subscribe("named", lambda e: heard["acme"].append(e.tenant), tenant="acme")
    bus.subscribe("every", lambda e: heard["*"].append(e.tenant), tenant="*")
    bus.subscribe("unnamed", lambda e: heard["unnamed"].append(e.tenant))
    with bind_tenant("globex"):
        bus.subscribe("bound", lambda e: heard["bound"].append(e.tenant))

    with captured() as records:
        for tenant in ("acme", "globex", "", "globex", "acme"):
            bus.publish(_event(tenant))

    assert heard["acme"] == ["acme", "acme"]
    assert heard["*"] == ["acme", "globex", "", "globex", "acme"]
    assert heard["bound"] == ["globex", "globex"]
    assert heard["unnamed"] == [""]
    warnings = [r.getMessage() for r in records if "named no tenant" in r.getMessage()]
    assert len(warnings) == 2, warnings
    assert not any("acme" in text or "globex" in text for text in warnings)


def test_a_subscription_without_a_tenant_follows_the_recorder_of_the_process(acme_events: Any) -> None:
    heard: list[str] = []
    get_event_bus().subscribe("unnamed", lambda e: heard.append(e.tenant))
    configure_event_recorder(acme_events)

    for tenant in ("globex", "acme", ""):
        get_event_bus().publish(_event(tenant))

    assert heard == ["acme"]


def test_a_recorder_serves_its_own_tenant_only(acme_events: Any) -> None:
    recorder = configure_event_recorder(acme_events)

    assert recorder_for("acme") is recorder
    assert recorder_for("globex") is None
    assert recorder_for("") is None


def test_an_event_store_that_knows_no_tenants_records_for_all_of_them() -> None:
    class Plain:
        def append(self, event: Event, connection: Any = None) -> Event:
            return event

    recorder = configure_event_recorder(Plain())  # type: ignore[arg-type]

    assert recorder_for("acme") is recorder
    assert recorder_for("") is recorder


@pytest.mark.parametrize("owner", [None, "globex"])
def test_a_refused_write_does_not_say_whose_row_it_is(owner: str | None) -> None:
    with pytest.raises(TenantMismatchError) as refused:
        refuse_foreign_row("stage_executions", "01X", owner, "acme")
    assert "globex" not in str(refused.value)
    assert str(refused.value).startswith("stage_executions row '01X' is not one that tenant 'acme' may write")
    refuse_foreign_row("stage_executions", "01X", "acme", "acme")


def test_the_text_of_the_database_fence_is_not_passed_on() -> None:
    class Refusal(Exception):  # noqa: N818
        sqlstate = "ST002"

    mapped = tenant_error_from(Refusal("row tenant globex does not match stabilize.tenant acme"))

    assert isinstance(mapped, TenantMismatchError)
    assert "globex" not in str(mapped)


def test_a_breaker_belongs_to_a_tenant_and_goes_with_its_workflow() -> None:
    factory = WorkflowCircuitFactory(ResilienceConfig(database_url=None))
    fail(factory.get_circuit("wf", "http", "acme"))

    def is_open(tenant: str) -> bool:
        return factory.get_circuit("wf", "http", tenant).status.name == "OPEN"

    assert (is_open("acme"), is_open("globex"), is_open("")) == (True, False, False)
    factory.clear_workflow_circuits("wf", {"http"}, "globex")
    assert is_open("acme")
    factory.clear_workflow_circuits("wf", {"http"}, "acme")
    assert not is_open("acme")


def test_a_breaker_that_0_41_0_stored_goes_with_its_workflow() -> None:
    factory = WorkflowCircuitFactory(ResilienceConfig())
    factory._storage.set_state("wf:http", "OPEN", 5, 4102444800.0)

    factory.clear_workflow_circuits("wf", {"http"}, "acme")

    assert factory._storage.get_state("wf:http") is None


def test_a_kept_connection_is_reused_by_its_tenant_only() -> None:
    def scope(tenant: str) -> Any:
        with bind_tenant(tenant):
            session, _ = kept_session({}, allow_private=True, is_blocked=lambda _: False, ssl_context=None)
        return session._scope

    assert scope("acme") == scope("acme")
    assert scope("acme") != scope("globex")
